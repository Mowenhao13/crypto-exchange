package auth

import (
	"errors"
	"os"
	"strings"
	"time"
)

func OptionsFromEnv() (Options, error) {
	signingKey := strings.TrimSpace(os.Getenv("AUTH_SIGNING_KEY"))
	if len(signingKey) < 32 {
		return Options{}, errors.New("AUTH_SIGNING_KEY must contain at least 32 characters")
	}

	sessionTTL := defaultSessionTTL
	if raw := strings.TrimSpace(os.Getenv("AUTH_TOKEN_TTL")); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			return Options{}, errors.New("AUTH_TOKEN_TTL must be a positive Go duration")
		}
		sessionTTL = parsed
	}

	return Options{
		SigningKey: []byte(signingKey),
		SessionTTL: sessionTTL,
	}, nil
}
