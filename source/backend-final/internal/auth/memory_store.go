package auth

import (
	"context"
	"sort"
	"sync"
)

type MemoryAPIKeyStore struct {
	mu   sync.RWMutex
	keys map[string]APIKey
}

func NewMemoryAPIKeyStore() *MemoryAPIKeyStore {
	return &MemoryAPIKeyStore{keys: make(map[string]APIKey)}
}

func (s *MemoryAPIKeyStore) Create(_ context.Context, key APIKey) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.keys[key.ID]; exists {
		return ErrInvalidCredential
	}
	key.Permissions = append([]Permission(nil), key.Permissions...)
	s.keys[key.ID] = key
	return nil
}

func (s *MemoryAPIKeyStore) ByID(_ context.Context, id string) (APIKey, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	key, ok := s.keys[id]
	if !ok {
		return APIKey{}, ErrAPIKeyNotFound
	}
	key.Permissions = append([]Permission(nil), key.Permissions...)
	return key, nil
}

func (s *MemoryAPIKeyStore) ListByUser(_ context.Context, userID int64) ([]APIKey, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	keys := make([]APIKey, 0)
	for _, key := range s.keys {
		if key.UserID != userID {
			continue
		}
		key.Permissions = append([]Permission(nil), key.Permissions...)
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].CreatedAt == keys[j].CreatedAt {
			return keys[i].ID < keys[j].ID
		}
		return keys[i].CreatedAt > keys[j].CreatedAt
	})
	return keys, nil
}

func (s *MemoryAPIKeyStore) Revoke(_ context.Context, id string, userID int64, revokedAt int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	key, ok := s.keys[id]
	if !ok || key.UserID != userID {
		return ErrAPIKeyNotFound
	}
	if key.RevokedAt == 0 {
		key.RevokedAt = revokedAt
		s.keys[id] = key
	}
	return nil
}
