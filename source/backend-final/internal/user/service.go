package user

import (
	"context"
	"errors"
	"fmt"
	"net/mail"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/crypto/bcrypt"
)

const (
	minUsernameLength = 3
	maxUsernameLength = 32
	minPasswordLength = 8
	maxPasswordLength = 72
)

var usernamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)

type Service struct {
	store  Store
	nextID uint64
	now    func() time.Time
}

func NewService(store Store) *Service {
	return &Service{
		store: store,
		now:   time.Now,
	}
}

func (s *Service) Register(ctx context.Context, input CreateInput) (User, error) {
	username, err := normalizeUsername(input.Username)
	if err != nil {
		return User{}, err
	}
	email, err := normalizeEmail(input.Email)
	if err != nil {
		return User{}, err
	}
	if err := validatePassword(input.Password); err != nil {
		return User{}, err
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(input.Password), bcrypt.DefaultCost)
	if err != nil {
		return User{}, fmt.Errorf("hash password: %w", err)
	}

	id, err := s.newUserID(ctx)
	if err != nil {
		return User{}, err
	}
	u := User{
		ID:           id,
		Username:     username,
		Email:        email,
		PasswordHash: string(hash),
		Status:       StatusActive,
		CreatedAt:    s.now().UnixMilli(),
	}
	if err := s.store.Create(ctx, u); err != nil {
		return User{}, err
	}
	return u, nil
}

// EnsureSystemUser creates a deterministic non-login account for trusted
// staging workloads. Existing rows are treated as idempotent.
func (s *Service) EnsureSystemUser(ctx context.Context, id int64, prefix string) error {
	if id <= 0 {
		return ErrInvalidUserID
	}
	prefix = strings.ToLower(strings.TrimSpace(prefix))
	if prefix == "" {
		prefix = "system"
	}
	if _, err := s.store.ByID(ctx, id); err == nil {
		return nil
	} else if !errors.Is(err, ErrNotFound) {
		return err
	}
	return s.store.Create(ctx, User{
		ID:           id,
		Username:     fmt.Sprintf("%s_%d", prefix, id),
		Email:        fmt.Sprintf("%s_%d@example.invalid", prefix, id),
		PasswordHash: "system-user-no-login",
		Status:       StatusActive,
		CreatedAt:    s.now().UnixMilli(),
	})
}

func (s *Service) Authenticate(ctx context.Context, username, password string) (User, error) {
	normalizedUsername := strings.ToLower(strings.TrimSpace(username))
	u, err := s.store.ByUsername(ctx, normalizedUsername)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return User{}, ErrInvalidCredentials
		}
		return User{}, err
	}
	if bcrypt.CompareHashAndPassword([]byte(u.PasswordHash), []byte(password)) != nil {
		return User{}, ErrInvalidCredentials
	}
	if u.Status != StatusActive {
		return User{}, ErrUserFrozen
	}
	return u, nil
}

func (s *Service) Get(ctx context.Context, id int64) (User, error) {
	return s.store.ByID(ctx, id)
}

func (s *Service) SetStatus(ctx context.Context, id int64, status Status) error {
	if status != StatusActive && status != StatusFrozen {
		return ErrInvalidStatus
	}
	return s.store.UpdateStatus(ctx, id, status)
}

func (s *Service) newUserID(ctx context.Context) (int64, error) {
	for {
		id := int64(atomic.AddUint64(&s.nextID, 1))
		_, err := s.store.ByID(ctx, id)
		if errors.Is(err, ErrNotFound) {
			return id, nil
		}
		if err != nil {
			return 0, err
		}
	}
}

func normalizeUsername(username string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(username))
	if len(normalized) < minUsernameLength || len(normalized) > maxUsernameLength || !usernamePattern.MatchString(normalized) {
		return "", ErrInvalidUsername
	}
	return normalized, nil
}

func normalizeEmail(email string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(email))
	address, err := mail.ParseAddress(normalized)
	if err != nil || address.Address != normalized || len(normalized) > 128 {
		return "", ErrInvalidEmail
	}
	return normalized, nil
}

func validatePassword(password string) error {
	if len(password) < minPasswordLength || len(password) > maxPasswordLength {
		return ErrInvalidPassword
	}
	return nil
}
