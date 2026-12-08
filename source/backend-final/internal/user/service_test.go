package user

import (
	"context"
	"errors"
	"sync"
	"testing"
)

func TestRegisterNormalizesIdentityAndHashesPassword(t *testing.T) {
	service := NewService(NewMemoryStore())

	u, err := service.Register(context.Background(), CreateInput{
		Username: "  Trader_01 ",
		Email:    " TRADER@Example.com ",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	if u.Username != "trader_01" {
		t.Fatalf("unexpected username: %q", u.Username)
	}
	if u.Email != "trader@example.com" {
		t.Fatalf("unexpected email: %q", u.Email)
	}
	if u.PasswordHash == "correct-horse" || u.PasswordHash == "" {
		t.Fatal("password was not hashed")
	}

	authenticated, err := service.Authenticate(context.Background(), "TRADER_01", "correct-horse")
	if err != nil {
		t.Fatal(err)
	}
	if authenticated.ID != u.ID {
		t.Fatalf("unexpected authenticated user: %d != %d", authenticated.ID, u.ID)
	}
}

func TestEnsureSystemUserIsDeterministicAndIdempotent(t *testing.T) {
	service := NewService(NewMemoryStore())
	if err := service.EnsureSystemUser(context.Background(), 1000, "soak"); err != nil {
		t.Fatal(err)
	}
	if err := service.EnsureSystemUser(context.Background(), 1000, "soak"); err != nil {
		t.Fatal(err)
	}
	user, err := service.Get(context.Background(), 1000)
	if err != nil {
		t.Fatal(err)
	}
	if user.Username != "soak_1000" || user.Status != StatusActive {
		t.Fatalf("unexpected system user: %+v", user)
	}
	if _, err := service.Authenticate(context.Background(), "soak_1000", "system-user-no-login"); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("system user must not be login-capable, got %v", err)
	}
}

func TestRegisterRejectsDuplicateUsernameAndEmail(t *testing.T) {
	service := NewService(NewMemoryStore())
	input := CreateInput{
		Username: "trader",
		Email:    "trader@example.com",
		Password: "correct-horse",
	}
	if _, err := service.Register(context.Background(), input); err != nil {
		t.Fatal(err)
	}

	duplicateUsername := input
	duplicateUsername.Email = "other@example.com"
	if _, err := service.Register(context.Background(), duplicateUsername); !errors.Is(err, ErrUsernameTaken) {
		t.Fatalf("expected username conflict, got %v", err)
	}

	duplicateEmail := input
	duplicateEmail.Username = "other"
	if _, err := service.Register(context.Background(), duplicateEmail); !errors.Is(err, ErrEmailTaken) {
		t.Fatalf("expected email conflict, got %v", err)
	}
}

func TestRejectsInvalidRegistration(t *testing.T) {
	service := NewService(NewMemoryStore())
	tests := []struct {
		name  string
		input CreateInput
		err   error
	}{
		{
			name: "username",
			input: CreateInput{
				Username: "a!",
				Email:    "a@example.com",
				Password: "correct-horse",
			},
			err: ErrInvalidUsername,
		},
		{
			name: "email",
			input: CreateInput{
				Username: "trader",
				Email:    "not-an-email",
				Password: "correct-horse",
			},
			err: ErrInvalidEmail,
		},
		{
			name: "password",
			input: CreateInput{
				Username: "trader",
				Email:    "trader@example.com",
				Password: "short",
			},
			err: ErrInvalidPassword,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := service.Register(context.Background(), test.input); !errors.Is(err, test.err) {
				t.Fatalf("expected %v, got %v", test.err, err)
			}
		})
	}
}

func TestAuthenticateRejectsFrozenUser(t *testing.T) {
	service := NewService(NewMemoryStore())
	u, err := service.Register(context.Background(), CreateInput{
		Username: "trader",
		Email:    "trader@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.SetStatus(context.Background(), u.ID, StatusFrozen); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Authenticate(context.Background(), "trader", "correct-horse"); !errors.Is(err, ErrUserFrozen) {
		t.Fatalf("expected frozen user error, got %v", err)
	}
}

func TestConcurrentUsernameRegistrationHasSingleWinner(t *testing.T) {
	service := NewService(NewMemoryStore())
	const workers = 12

	var (
		wg      sync.WaitGroup
		success int
		mu      sync.Mutex
	)
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			_, err := service.Register(context.Background(), CreateInput{
				Username: "same_user",
				Email:    "same@example.com",
				Password: "correct-horse",
			})
			if err == nil {
				mu.Lock()
				success++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if success != 1 {
		t.Fatalf("expected one successful registration, got %d", success)
	}
}
