package service

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/mail"
	"strings"
	"time"

	"github.com/adityashah2701/event-booking-system/internals/auth"
	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/domain"
	"github.com/adityashah2701/event-booking-system/internals/outbox"
	"github.com/adityashah2701/event-booking-system/internals/repository"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

const refreshTTL = 7 * 24 * time.Hour

type AuthService struct {
	store     repository.Store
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

type UserProfile struct {
	ID uuid.UUID `json:"id"`
	Email string `json:"email"`
	Name string `json:"name"`
	Role string `json:"role"`
	CreatedAt time.Time `json:"created_at"`
}

type UpdateProfileInput struct { 
	Name *string `json:"name"`
	Email *string `json:"email" binding:"omitempty,email"` // same rule as Login, or the user can't log back in
	CurrentPassword string `json:"current_password"`
}

func checkEmailChange(u sqlc.User, newEmail, currentPassword string) error {
	if newEmail == u.Email {
		return nil
	}
	if currentPassword == "" {
		return domain.ErrInvalidInput
	}
	if !auth.VerifyPassword(currentPassword, u.PasswordHash) {
		return domain.ErrUnauthorized
	}
	return nil
}

func userSessionKey(userID uuid.UUID) string {
	return "user_sessions:" + userID.String()
}

func NewAuthService(store repository.Store, rdb *redis.Client, jwtSecret string) *AuthService {
	return &AuthService{
		store:     store,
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

	var user sqlc.User
	err = s.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		var err error
		user, err = q.CreateUser(ctx, sqlc.CreateUserParams{
			Email:        email,
			PasswordHash: hash,
			Role:         role,
		})
		if err != nil {
			return fmt.Errorf("create user: %w", err)
		}

		if err := outbox.Write(ctx, q, outbox.TopicAuthEvents, user.ID.String(), "user.registered", map[string]any{
			"user_id":    user.ID,
			"email":      user.Email,
			"role":       user.Role,
			"created_at": user.CreatedAt,
		}); err != nil {
			return fmt.Errorf("write registration event: %w", err)
		}
		return nil
	})
	if err != nil {
		return sqlc.User{}, err
	}
	return user, nil
}

func (s *AuthService) Login(ctx context.Context, email, password, clientIP string) (*TokenPair, error) {
	email = strings.ToLower(strings.TrimSpace(email))

	user, err := s.store.GetUserByEmail(ctx, email)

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

	tokens, err := s.issueTokenPair(ctx, user.ID, user.Role, familyID, false)
	if err != nil {
		return nil, err
	}

	if err := outbox.Write(ctx, s.store, outbox.TopicAuthEvents, user.ID.String(), "user.logged_in", map[string]any{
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
		if _, err := s.redis.TxPipelined(ctx, func(p redis.Pipeliner) error {
			p.Del(ctx, key)
			p.SRem(ctx, userSessionKey(sess.UserID), familyID)
			return nil
		}); err != nil {
			return nil, fmt.Errorf("revoke reused refresh session: %w", err)
		}
		if err := outbox.Write(ctx, s.store, outbox.TopicAuthEvents, sess.UserID.String(), "auth.token_reused", map[string]any{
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
	return s.issueTokenPair(ctx, sess.UserID, sess.Role, familyID, true)
}

func (s *AuthService) Logout(ctx context.Context, rawRefresh string) error {
	familyID, _, ok := strings.Cut(rawRefresh, ".")
	if !ok || familyID == "" {
		return nil
	}

	raw, err := s.redis.GetDel(ctx, "session:"+familyID).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil
	}

	if err != nil {
		return err
	}
	var sess refreshSession

	if json.Unmarshal(raw, &sess) == nil {
		_ = s.redis.SRem(ctx, userSessionKey(sess.UserID), familyID).Err()
	}

	return nil
}

func (s *AuthService) issueTokenPair(ctx context.Context, userID uuid.UUID, role, familyID string, rotate bool) (*TokenPair, error) {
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

	var rotated *redis.BoolCmd
	if _, err := s.redis.TxPipelined(ctx, func(p redis.Pipeliner) error {
		if rotate {
			// XX: a session revoked since Refresh read it must not be recreated
			rotated = p.SetXX(ctx, "session:"+familyID, raw, refreshTTL)
		} else {
			p.Set(ctx, "session:"+familyID, raw, refreshTTL)
		}
		p.SAdd(ctx, userSessionKey(userID), familyID)
		p.Expire(ctx, userSessionKey(userID), refreshTTL)
		return nil
	}); err != nil {
		return nil, fmt.Errorf("store refresh session: %w", err)
	}
	if rotate && !rotated.Val() {
		return nil, domain.ErrUnauthorized
	}

	return &TokenPair{
		AccessToken:  access,
		RefreshToken: familyID + "." + secret,
		ExpiresInSec: 900,
	}, nil
}

func (s *AuthService) GetProfile(ctx context.Context, userID uuid.UUID) (*UserProfile, error) {
	u, err := s.store.GetUserByID(ctx, userID)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows){
			return nil, domain.ErrNotFound
		}
		return nil, err
	}

	return &UserProfile{
		ID: u.ID,
		Email: u.Email,
		Name: u.Name,
		Role: u.Role,
		CreatedAt: u.CreatedAt,
	}, nil
}

func (s *AuthService) UpdateProfile(ctx context.Context, userID uuid.UUID, in UpdateProfileInput) (*UserProfile, error) {
	if in.Name == nil && in.Email == nil {
		return nil , domain.ErrInvalidInput
	}

	var updated sqlc.User

	err := s.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		u, err := q.GetUserByIDForUpdate(ctx, userID)

		if err != nil {
			if errors.Is(err, pgx.ErrNoRows){
				return domain.ErrNotFound
			}

			return err
		}

		name := u.Name
		if in.Name != nil {
			name = strings.TrimSpace(*in.Name)
			if len(name) > 100 {
				return domain.ErrInvalidInput
			}
		}

		email := u.Email

		if in.Email != nil {
			normalized := strings.ToLower(strings.TrimSpace(*in.Email))
			addr, err := mail.ParseAddress(normalized)
			if err != nil || addr.Address != normalized {
				return domain.ErrInvalidInput
			}
			if err := checkEmailChange(u, normalized, in.CurrentPassword); err != nil {
				return err
			}
			email = normalized
		}

		updated, err = q.UpdateUserProfile(ctx, sqlc.UpdateUserProfileParams{
			ID: userID,
			Name: name,
			Email: email,
		})

		if err != nil {
			return err
		}

		return outbox.Write(ctx, q, outbox.TopicAuthEvents, updated.ID.String(), "user.profile_updated", map[string]any {
			"user_id" : updated.ID,
			"email" : updated.Email,
			"name" : updated.Name,
			"updated_at" : time.Now().UTC(),
		})
	})

	if err != nil {
		return nil, err
	}

	return &UserProfile{
		ID: updated.ID,
		Email: updated.Email,
		Name: updated.Name,
		Role: updated.Role,
		CreatedAt: updated.CreatedAt,
	}, nil
}

func (s *AuthService) ChangePassword(ctx context.Context, userID uuid.UUID, currentPassword, newPassword, clientIP string) (*TokenPair, error) {
	if len(newPassword) < 8 || len(newPassword) > 72 || currentPassword == newPassword {
		return nil , domain.ErrInvalidInput
	}

	u, err := s.store.GetUserByID(ctx, userID)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrNotFound
		}

		return nil, err
	}

	if !auth.VerifyPassword(currentPassword, u.PasswordHash) {
		return nil, domain.ErrUnauthorized
	}

	newHash, err := auth.HashPassword(newPassword) 

	if err != nil {
		return nil, err
	}

	err = s.store.ExecTx(ctx, func(q *sqlc.Queries) error {
		if err := q.UpdateUserPassword(ctx, sqlc.UpdateUserPasswordParams{
			ID: userID,
			PasswordHash: newHash,
		}); err != nil {
			return err
		}

		if err := outbox.Write(ctx, q, outbox.TopicAuthEvents, userID.String(), "auth.password_changed", map[string]any {
			"user_id": userID,
			"client_ip" : clientIP,
			"changed_at": time.Now().UTC(),
		}); err != nil {
			return err
		}

		// before commit: if Redis fails, the password change rolls back
		return s.revokeAllSessions(ctx, userID)
	})
	if err != nil {
		return nil, err
	}

	return s.issueTokenPair(ctx, u.ID, u.Role, uuid.NewString(), false)
}

func (s *AuthService) revokeAllSessions(ctx context.Context, userID uuid.UUID) error {
	setKey := userSessionKey(userID)

	familyIDs, err := s.redis.SMembers(ctx, setKey).Result()

	if err != nil {
		return fmt.Errorf("fetch user session: %w", err)
	}

	keys := make([]string, 0, len(familyIDs) + 1)

	for _, fid := range familyIDs {
		keys = append(keys, "session:" + fid)
	}
	keys = append(keys, setKey)

	return s.redis.Del(ctx, keys...).Err()
}
