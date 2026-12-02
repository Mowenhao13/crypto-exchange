package auth

import (
	"context"
	"crypto/sha256"
	"errors"
	"sort"
	"strings"
)

type Permission string

const (
	PermissionAccountRead     Permission = "account:read"
	PermissionAccountDeposit  Permission = "account:deposit"
	PermissionAccountWithdraw Permission = "account:withdraw"
	PermissionOrderRead       Permission = "order:read"
	PermissionOrderWrite      Permission = "order:write"
	PermissionAPIKeyManage    Permission = "api-key:manage"
)

const (
	AuthMethodSession = "SESSION"
	AuthMethodAPIKey  = "API_KEY"
)

var apiKeyPermissionCatalog = []Permission{
	PermissionAccountRead,
	PermissionAccountDeposit,
	PermissionAccountWithdraw,
	PermissionOrderRead,
	PermissionOrderWrite,
}

type Principal struct {
	UserID      int64
	Method      string
	Permissions []Permission
}

func (p Principal) HasPermission(permission Permission) bool {
	for _, candidate := range p.Permissions {
		if candidate == permission {
			return true
		}
	}
	return false
}

type APIKey struct {
	ID          string
	UserID      int64
	Name        string
	SecretHash  [sha256.Size]byte
	Permissions []Permission
	CreatedAt   int64
	RevokedAt   int64
}

func (k APIKey) Revoked() bool {
	return k.RevokedAt != 0
}

type APIKeyStore interface {
	Create(ctx context.Context, key APIKey) error
	ByID(ctx context.Context, id string) (APIKey, error)
	ListByUser(ctx context.Context, userID int64) ([]APIKey, error)
	Revoke(ctx context.Context, id string, userID int64, revokedAt int64) error
}

var (
	ErrInvalidCredential = errors.New("invalid authentication credential")
	ErrInvalidPermission = errors.New("invalid permission")
	ErrInvalidAPIKeyName = errors.New("invalid api key name")
	ErrAPIKeyNotFound    = errors.New("api key not found")
)

func SessionPermissions() []Permission {
	permissions := append([]Permission(nil), apiKeyPermissionCatalog...)
	return append(permissions, PermissionAPIKeyManage)
}

func APIKeyPermissionCatalog() []Permission {
	return append([]Permission(nil), apiKeyPermissionCatalog...)
}

func NormalizeAPIKeyPermissions(input []Permission) ([]Permission, error) {
	return canonicalAPIKeyPermissions(input, true)
}

func canonicalAPIKeyPermissions(input []Permission, defaultAll bool) ([]Permission, error) {
	if len(input) == 0 {
		if defaultAll {
			return APIKeyPermissionCatalog(), nil
		}
		return nil, ErrInvalidPermission
	}

	allowed := make(map[Permission]struct{}, len(apiKeyPermissionCatalog))
	for _, permission := range apiKeyPermissionCatalog {
		allowed[permission] = struct{}{}
	}
	requested := make(map[Permission]struct{}, len(input))
	for _, permission := range input {
		if _, ok := allowed[permission]; !ok {
			return nil, ErrInvalidPermission
		}
		requested[permission] = struct{}{}
	}

	normalized := make([]Permission, 0, len(requested))
	for _, permission := range apiKeyPermissionCatalog {
		if _, ok := requested[permission]; ok {
			normalized = append(normalized, permission)
		}
	}
	return normalized, nil
}

func validateStoredAPIKeyPermissions(input []Permission) error {
	if len(input) == 0 {
		return ErrInvalidPermission
	}
	for _, permission := range input {
		if !assignableAPIKeyPermission(permission) {
			return ErrInvalidPermission
		}
	}
	return nil
}

func ParseAPIKeyPermissions(values []string) ([]Permission, error) {
	if len(values) == 0 {
		return APIKeyPermissionCatalog(), nil
	}
	permissions := make([]Permission, 0, len(values))
	for _, value := range values {
		value = strings.ToLower(strings.TrimSpace(value))
		if value == "" {
			return nil, ErrInvalidPermission
		}
		permissions = append(permissions, Permission(value))
	}
	return NormalizeAPIKeyPermissions(permissions)
}

func canonicalSessionPermissions(input []Permission) ([]Permission, error) {
	allowed := make(map[Permission]struct{}, len(apiKeyPermissionCatalog)+1)
	for _, permission := range SessionPermissions() {
		allowed[permission] = struct{}{}
	}
	for _, permission := range input {
		if _, ok := allowed[permission]; !ok {
			return nil, ErrInvalidPermission
		}
	}

	seen := make(map[Permission]struct{}, len(input))
	for _, permission := range input {
		seen[permission] = struct{}{}
	}
	canonical := make([]Permission, 0, len(seen))
	for _, permission := range SessionPermissions() {
		if _, ok := seen[permission]; ok {
			canonical = append(canonical, permission)
		}
	}
	sort.SliceStable(canonical, func(i, j int) bool {
		return canonical[i] < canonical[j]
	})
	return canonical, nil
}

func validateStoredSessionPermissions(input []Permission) error {
	if len(input) == 0 {
		return ErrInvalidPermission
	}
	for _, permission := range input {
		if permission == PermissionAPIKeyManage {
			continue
		}
		if !assignableAPIKeyPermission(permission) {
			return ErrInvalidPermission
		}
	}
	return nil
}

func assignableAPIKeyPermission(permission Permission) bool {
	for _, candidate := range apiKeyPermissionCatalog {
		if permission == candidate {
			return true
		}
	}
	return false
}
