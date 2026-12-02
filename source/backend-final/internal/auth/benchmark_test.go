package auth

import (
	"context"
	"testing"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
)

func BenchmarkAuthenticateSession(b *testing.B) {
	service, sessionToken := benchmarkCredentials(b)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := service.AuthenticateSession(ctx, sessionToken); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAuthenticateSessionParallel(b *testing.B) {
	service, sessionToken := benchmarkCredentials(b)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := service.AuthenticateSession(ctx, sessionToken); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkAuthenticateAPIKey(b *testing.B) {
	service, apiKey := benchmarkAPIKeyCredentials(b)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := service.AuthenticateAPIKey(ctx, apiKey); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAuthenticateAPIKeyParallel(b *testing.B) {
	service, apiKey := benchmarkAPIKeyCredentials(b)
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := service.AuthenticateAPIKey(ctx, apiKey); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func benchmarkAPIKeyCredentials(b *testing.B) (*Service, string) {
	b.Helper()
	ctx := context.Background()
	users := user.NewService(user.NewMemoryStore())
	trader, err := users.Register(ctx, user.CreateInput{
		Username: "benchmark",
		Email:    "benchmark@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		b.Fatal(err)
	}
	service, err := NewService(users, NewMemoryAPIKeyStore(), Options{
		SigningKey: []byte("0123456789abcdef0123456789abcdef"),
		SessionTTL: time.Minute,
	})
	if err != nil {
		b.Fatal(err)
	}
	_, apiKey, err := service.CreateAPIKey(
		ctx,
		trader.ID,
		"benchmark",
		[]Permission{PermissionOrderWrite},
	)
	if err != nil {
		b.Fatal(err)
	}

	return service, apiKey
}

func benchmarkCredentials(b *testing.B) (*Service, string) {
	b.Helper()
	ctx := context.Background()
	users := user.NewService(user.NewMemoryStore())
	trader, err := users.Register(ctx, user.CreateInput{
		Username: "benchmark",
		Email:    "benchmark@example.com",
		Password: "correct-horse",
	})
	if err != nil {
		b.Fatal(err)
	}
	service, err := NewService(users, NewMemoryAPIKeyStore(), Options{
		SigningKey: []byte("0123456789abcdef0123456789abcdef"),
		SessionTTL: time.Minute,
	})
	if err != nil {
		b.Fatal(err)
	}
	session, err := service.IssueSession(ctx, trader)
	if err != nil {
		b.Fatal(err)
	}
	return service, session.AccessToken
}
