package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/user"
	"github.com/golang-jwt/jwt"
)

const (
	defaultSessionTTL = 15 * time.Minute
	defaultIssuer     = "crypto-exchange"
	apiKeyIDPrefix    = "cxk_"
)

type UserService interface {
	Authenticate(ctx context.Context, username, password string) (user.User, error)
	Get(ctx context.Context, id int64) (user.User, error)
}

type Options struct {
	SigningKey []byte
	SessionTTL time.Duration
	Issuer     string
	Now        func() time.Time
}

type Service struct {
	users      UserService
	apiKeys    APIKeyStore
	signingKey []byte
	sessionTTL time.Duration
	issuer     string
	now        func() time.Time
}

type Session struct {
	AccessToken string
	TokenType   string
	ExpiresAt   int64
	Permissions []Permission
}

type sessionClaims struct {
	UserID      int64        `json:"uid"`
	Permissions []Permission `json:"permissions"`
	jwt.StandardClaims
}

func NewService(users UserService, apiKeys APIKeyStore, options Options) (*Service, error) {
	if users == nil {
		return nil, errors.New("auth: user service is required")
	}
	if apiKeys == nil {
		return nil, errors.New("auth: api key store is required")
	}
	if len(options.SigningKey) < 32 {
		return nil, errors.New("auth: signing key must contain at least 32 bytes")
	}
	if options.SessionTTL <= 0 {
		options.SessionTTL = defaultSessionTTL
	}
	if strings.TrimSpace(options.Issuer) == "" {
		options.Issuer = defaultIssuer
	}
	if options.Now == nil {
		options.Now = time.Now
	}

	return &Service{
		users:      users,
		apiKeys:    apiKeys,
		signingKey: append([]byte(nil), options.SigningKey...),
		sessionTTL: options.SessionTTL,
		issuer:     options.Issuer,
		now:        options.Now,
	}, nil
}

func (s *Service) Login(ctx context.Context, username, password string) (UserSession, error) {
	authenticated, err := s.users.Authenticate(ctx, username, password)
	if err != nil {
		return UserSession{}, err
	}
	session, err := s.IssueSession(ctx, authenticated)
	if err != nil {
		return UserSession{}, err
	}
	return UserSession{User: authenticated, Session: session}, nil
}

type UserSession struct {
	User    user.User
	Session Session
}

func (s *Service) IssueSession(ctx context.Context, candidate user.User) (Session, error) {
	current, err := s.users.Get(ctx, candidate.ID)
	if err != nil {
		return Session{}, err
	}
	if current.Status != user.StatusActive {
		return Session{}, user.ErrUserFrozen
	}

	now := s.now().UTC()
	expiresAt := now.Add(s.sessionTTL)
	permissions, err := canonicalSessionPermissions(SessionPermissions())
	if err != nil {
		return Session{}, err
	}
	claims := sessionClaims{
		UserID:      current.ID,
		Permissions: permissions,
		StandardClaims: jwt.StandardClaims{
			Issuer:    s.issuer,
			Subject:   strconv.FormatInt(current.ID, 10),
			IssuedAt:  now.Unix(),
			ExpiresAt: expiresAt.Unix(),
		},
	}
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(s.signingKey)
	if err != nil {
		return Session{}, fmt.Errorf("sign session token: %w", err)
	}
	return Session{
		AccessToken: token,
		TokenType:   "Bearer",
		ExpiresAt:   expiresAt.UnixMilli(),
		Permissions: permissions,
	}, nil
}

func (s *Service) AuthenticateSession(ctx context.Context, rawToken string) (Principal, error) {
	rawToken = strings.TrimSpace(rawToken)
	if rawToken == "" || len(rawToken) > 8192 {
		return Principal{}, ErrInvalidCredential
	}

	claims := &sessionClaims{}
	token, err := jwt.ParseWithClaims(rawToken, claims, func(token *jwt.Token) (interface{}, error) {
		if token.Method.Alg() != jwt.SigningMethodHS256.Alg() {
			return nil, ErrInvalidCredential
		}
		return s.signingKey, nil
	})
	if err != nil ||
		!token.Valid ||
		claims.UserID <= 0 ||
		claims.Issuer != s.issuer ||
		claims.Subject != strconv.FormatInt(claims.UserID, 10) {
		return Principal{}, ErrInvalidCredential
	}
	if err := validateStoredSessionPermissions(claims.Permissions); err != nil {
		return Principal{}, ErrInvalidCredential
	}
	if err := s.requireActiveUser(ctx, claims.UserID); err != nil {
		return Principal{}, err
	}
	return Principal{
		UserID:      claims.UserID,
		Method:      AuthMethodSession,
		Permissions: claims.Permissions,
	}, nil
}

func (s *Service) CreateAPIKey(
	ctx context.Context,
	userID int64,
	name string,
	permissions []Permission,
) (APIKey, string, error) {
	if err := s.requireActiveUser(ctx, userID); err != nil {
		return APIKey{}, "", err
	}
	name, err := normalizeAPIKeyName(name)
	if err != nil {
		return APIKey{}, "", err
	}
	permissions, err = NormalizeAPIKeyPermissions(permissions)
	if err != nil {
		return APIKey{}, "", err
	}

	id, err := randomToken(apiKeyIDPrefix, 12)
	if err != nil {
		return APIKey{}, "", fmt.Errorf("generate api key id: %w", err)
	}
	secret, err := randomToken("", 32)
	if err != nil {
		return APIKey{}, "", fmt.Errorf("generate api key secret: %w", err)
	}
	key := APIKey{
		ID:          id,
		UserID:      userID,
		Name:        name,
		SecretHash:  sha256.Sum256([]byte(secret)),
		Permissions: permissions,
		CreatedAt:   s.now().UnixMilli(),
	}
	if err := s.apiKeys.Create(ctx, key); err != nil {
		return APIKey{}, "", err
	}
	return key, id + "." + secret, nil
}

func (s *Service) AuthenticateAPIKey(ctx context.Context, rawKey string) (Principal, error) {
	rawKey = strings.TrimSpace(rawKey)
	if rawKey == "" || len(rawKey) > 512 {
		return Principal{}, ErrInvalidCredential
	}
	id, secret, ok := strings.Cut(rawKey, ".")
	if !ok || !strings.HasPrefix(id, apiKeyIDPrefix) || secret == "" {
		return Principal{}, ErrInvalidCredential
	}

	key, err := s.apiKeys.ByID(ctx, id)
	if err != nil {
		if errors.Is(err, ErrAPIKeyNotFound) {
			return Principal{}, ErrInvalidCredential
		}
		return Principal{}, err
	}
	if key.Revoked() {
		return Principal{}, ErrInvalidCredential
	}
	hash := sha256.Sum256([]byte(secret))
	if subtle.ConstantTimeCompare(hash[:], key.SecretHash[:]) != 1 {
		return Principal{}, ErrInvalidCredential
	}
	if err := validateStoredAPIKeyPermissions(key.Permissions); err != nil {
		return Principal{}, ErrInvalidCredential
	}
	if err := s.requireActiveUser(ctx, key.UserID); err != nil {
		return Principal{}, err
	}
	return Principal{
		UserID:      key.UserID,
		Method:      AuthMethodAPIKey,
		Permissions: key.Permissions,
	}, nil
}

func (s *Service) ListAPIKeys(ctx context.Context, userID int64) ([]APIKey, error) {
	if err := s.requireActiveUser(ctx, userID); err != nil {
		return nil, err
	}
	return s.apiKeys.ListByUser(ctx, userID)
}

func (s *Service) RevokeAPIKey(ctx context.Context, userID int64, id string) error {
	if err := s.requireActiveUser(ctx, userID); err != nil {
		return err
	}
	id = strings.TrimSpace(id)
	if !strings.HasPrefix(id, apiKeyIDPrefix) {
		return ErrAPIKeyNotFound
	}
	return s.apiKeys.Revoke(ctx, id, userID, s.now().UnixMilli())
}

func (s *Service) requireActiveUser(ctx context.Context, userID int64) error {
	if userID <= 0 {
		return ErrInvalidCredential
	}
	current, err := s.users.Get(ctx, userID)
	if err != nil {
		if errors.Is(err, user.ErrNotFound) {
			return ErrInvalidCredential
		}
		return err
	}
	if current.Status != user.StatusActive {
		return user.ErrUserFrozen
	}
	return nil
}

func normalizeAPIKeyName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" || utf8.RuneCountInString(name) > 64 {
		return "", ErrInvalidAPIKeyName
	}
	return name, nil
}

func randomToken(prefix string, size int) (string, error) {
	buffer := make([]byte, size)
	if _, err := rand.Read(buffer); err != nil {
		return "", err
	}
	return prefix + base64.RawURLEncoding.EncodeToString(buffer), nil
}
