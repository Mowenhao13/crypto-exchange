package user

import (
	"context"
	"sync"
)

type MemoryStore struct {
	mu        sync.RWMutex
	users     map[int64]User
	usernames map[string]int64
	emails    map[string]int64
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		users:     make(map[int64]User),
		usernames: make(map[string]int64),
		emails:    make(map[string]int64),
	}
}

func (s *MemoryStore) Create(_ context.Context, u User) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.users[u.ID]; ok {
		return ErrUserIDTaken
	}
	if _, ok := s.usernames[u.Username]; ok {
		return ErrUsernameTaken
	}
	if _, ok := s.emails[u.Email]; ok {
		return ErrEmailTaken
	}

	s.users[u.ID] = u
	s.usernames[u.Username] = u.ID
	s.emails[u.Email] = u.ID
	return nil
}

func (s *MemoryStore) ByID(_ context.Context, id int64) (User, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	u, ok := s.users[id]
	if !ok {
		return User{}, ErrNotFound
	}
	return u, nil
}

func (s *MemoryStore) ByUsername(_ context.Context, username string) (User, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	id, ok := s.usernames[username]
	if !ok {
		return User{}, ErrNotFound
	}
	return s.users[id], nil
}

func (s *MemoryStore) UpdateStatus(_ context.Context, id int64, status Status) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	u, ok := s.users[id]
	if !ok {
		return ErrNotFound
	}
	u.Status = status
	s.users[id] = u
	return nil
}
