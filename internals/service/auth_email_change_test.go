package service

import (
	"errors"
	"testing"

	"github.com/adityashah2701/event-booking-system/internals/auth"
	"github.com/adityashah2701/event-booking-system/internals/database/sqlc"
	"github.com/adityashah2701/event-booking-system/internals/domain"
)

func TestCheckEmailChange(t *testing.T) {
	hash, err := auth.HashPassword("correct-password")
	if err != nil {
		t.Fatal(err)
	}
	u := sqlc.User{Email: "old@example.com", PasswordHash: hash}

	for _, tc := range []struct {
		name, email, password string
		want                  error
	}{
		{"same email", "old@example.com", "", nil},
		{"missing password", "new@example.com", "", domain.ErrInvalidInput},
		{"wrong password", "new@example.com", "wrong", domain.ErrUnauthorized},
		{"correct password", "new@example.com", "correct-password", nil},
	} {
		if got := checkEmailChange(u, tc.email, tc.password); !errors.Is(got, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}
