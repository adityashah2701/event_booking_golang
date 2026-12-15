package service

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/auth"
	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/domain"
	"github.com/adityashah2701/event-booking-system/internals/outbox"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

const refreshTTL = 7 * 24 * time.Hour

type AuthService struct {
	pool      *pgxpool.Pool
	queries   *sqlc.Queries
	redis     *redis.Client
	jwtSecret string
}

type TokenPair struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	ExpiresInSec int    `json:"expires_in_sec"`
}

type refreshSession struct {
	UserID    uuid.UUID `json:"user_id"`
	Role      string    `json:"role"`
	TokenHash string    `json:"token_hash"`
}

func NewAuthService(pool *pgxpool.Pool, q *sqlc.Queries, rdb *redis.Client, jwtSecret string) *AuthService {
	return &AuthService{
		pool:      pool,
		queries:   q,
		redis:     rdb,
		jwtSecret: jwtSecret,
	}
}

func (s *AuthService) Register(ctx context.Context, email, password, role string) (sqlc.User, error) {
	email = strings.ToLower(strings.TrimSpace(email))
	if role == "" {
		role = "buyer"
	}

	hash, err := auth.HashPassword(password)

	if err != nil {
		return sqlc.User{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return sqlc.User{}, err
	}

	defer tx.Rollback(ctx)

	qtx := s.queries.WithTx(tx)
	user, err := qtx.CreateUser(ctx, sqlc.CreateUserParams{
		Email:        email,
		PasswordHash: hash,
		Role:         role,
	})

	if err != nil {
		return sqlc.User{}, fmt.Errorf("create user: %w", err)
	}

	if err := outbox.Write(ctx, qtx, outbox.TopicAuthEvents, user.ID.String(), "user.registered", map[string]any{
		"user_id":    user.ID,
		"email":      user.Email,
		"role":       user.Role,
		"created_at": user.CreatedAt,
	}); err != nil {
		return sqlc.User{}, fmt.Errorf("write registration event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return sqlc.User{}, fmt.Errorf("commit registration: %w", err)
	}
	return user, nil
}

func (s *AuthService) Login(ctx context.Context, email, password, clientIP string) (*TokenPair, error) {
	email = strings.ToLower(strings.TrimSpace(email))

	user, err := s.queries.GetUserByEmail(ctx, email)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrUnauthorized
		}
		return nil, err
	}

	if !auth.VerifyPassword(password, user.PasswordHash) {
		return nil, domain.ErrUnauthorized
	}

	familyID := uuid.NewString()

	tokens, err := s.issueTokenPair(ctx, user.ID, user.Role, familyID)
	if err != nil {
		return nil, err
	}

	if err := outbox.Write(ctx, s.queries, outbox.TopicAuthEvents, user.ID.String(), "user.logged_in", map[string]any{
		"user_id":   user.ID,
		"email":     user.Email,
		"client_ip": clientIP,
		"logged_at": time.Now().UTC(),
	}); err != nil {
		if cleanupErr := s.redis.Del(ctx, "session:"+familyID).Err(); cleanupErr != nil {
			return nil, errors.Join(
				fmt.Errorf("write login event: %w", err),
				fmt.Errorf("delete refresh session after login event failure: %w", cleanupErr),
			)
		}
		return nil, fmt.Errorf("write login event: %w", err)
	}

	return tokens, nil
}

func (s *AuthService) Refresh(ctx context.Context, rawRefresh, clientIP string) (*TokenPair, error) {
	familyID, secret, ok := strings.Cut(rawRefresh, ".")

	if !ok || familyID == "" || secret == "" {
		return nil, domain.ErrUnauthorized
	}

	key := "session:" + familyID

	rawSession, err := s.redis.Get(ctx, key).Bytes()

	if errors.Is(err, redis.Nil) {
		return nil, domain.ErrUnauthorized
	}

	if err != nil {
		return nil, err
	}

	var sess refreshSession

	if err := json.Unmarshal(rawSession, &sess); err != nil {
		return nil, domain.ErrUnauthorized
	}

	incomingHash := auth.HashToken(secret)

	if subtle.ConstantTimeCompare([]byte(incomingHash), []byte(sess.TokenHash)) != 1 {
		if err := s.redis.Del(ctx, key).Err(); err != nil {
			return nil, fmt.Errorf("revoke reused refresh session: %w", err)
		}
		if err := outbox.Write(ctx, s.queries, outbox.TopicAuthEvents, sess.UserID.String(), "auth.token_reused", map[string]any{
			"user_id":     sess.UserID,
			"family_id":   familyID,
			"client_ip":   clientIP,
			"detected_at": time.Now().UTC(),
		}); err != nil {
			return nil, errors.Join(
				domain.ErrUnauthorized,
				fmt.Errorf("write token reuse event: %w", err),
			)
		}
		return nil, domain.ErrUnauthorized
	}
	return s.issueTokenPair(ctx, sess.UserID, sess.Role, familyID)
}

func (s *AuthService) Logout(ctx context.Context, rawRefresh string) error {
	familyID, _, ok := strings.Cut(rawRefresh, ".")
	if !ok || familyID == "" {
		return nil
	}

	return s.redis.Del(ctx, "session:"+familyID).Err()
}

func (s *AuthService) issueTokenPair(ctx context.Context, userID uuid.UUID, role, familyID string) (*TokenPair, error) {
	access, err := auth.GenerateAccessToken(s.jwtSecret, userID, role)
	if err != nil {
		return nil, err
	}

	secret, err := auth.GenerateOpaqueSecret()

	if err != nil {
		return nil, err
	}

	sess := refreshSession{
		UserID:    userID,
		Role:      role,
		TokenHash: auth.HashToken(secret),
	}

	raw, err := json.Marshal(sess)

	if err != nil {
		return nil, err
	}

	if err := s.redis.Set(ctx, "session:"+familyID, raw, refreshTTL).Err(); err != nil {
		return nil, fmt.Errorf("store refresh session: %w", err)
	}

	return &TokenPair{
		AccessToken:  access,
		RefreshToken: familyID + "." + secret,
		ExpiresInSec: 900,
	}, nil
}
