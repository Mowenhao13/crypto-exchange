package user

import (
	"context"
	"errors"
)

type Status uint8

const (
	StatusActive Status = 1
	StatusFrozen Status = 2
)

func (s Status) String() string {
	switch s {
	case StatusActive:
		return "ACTIVE"
	case StatusFrozen:
		return "FROZEN"
	default:
		return "UNKNOWN"
	}
}

type User struct {
	ID           int64
	Username     string
	Email        string
	PasswordHash string
	Status       Status
	CreatedAt    int64
}

type CreateInput struct {
	Username string
	Email    string
	Password string
}

var (
	ErrNotFound           = errors.New("user not found")
	ErrInvalidUserID      = errors.New("invalid user ID")
	ErrUserIDTaken        = errors.New("user id already exists")
	ErrUsernameTaken      = errors.New("username already exists")
	ErrEmailTaken         = errors.New("email already exists")
	ErrInvalidUsername    = errors.New("invalid username")
	ErrInvalidEmail       = errors.New("invalid email")
	ErrInvalidPassword    = errors.New("invalid password")
	ErrInvalidStatus      = errors.New("invalid user status")
	ErrInvalidCredentials = errors.New("invalid username or password")
	ErrUserFrozen         = errors.New("user account is frozen")
)

type Store interface {
	Create(ctx context.Context, u User) error
	ByID(ctx context.Context, id int64) (User, error)
	ByUsername(ctx context.Context, username string) (User, error)
	UpdateStatus(ctx context.Context, id int64, status Status) error
}
