package funding

import (
	"context"
	"sort"
	"strconv"
	"sync"
)

type MemoryStore struct {
	mu              sync.RWMutex
	requests        map[string]Request
	idempotencyKeys map[string]string
	events          map[string][]Event
	nextEventID     int64
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		requests:        make(map[string]Request),
		idempotencyKeys: make(map[string]string),
		events:          make(map[string][]Event),
	}
}

func (s *MemoryStore) Create(ctx context.Context, request Request) error {
	if err := contextError(ctx); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.requests[request.ID]; ok {
		return ErrAlreadyExists
	}
	key := idempotencyMapKey(request.Kind, request.UserID, request.IdempotencyKey)
	if _, ok := s.idempotencyKeys[key]; ok {
		return ErrAlreadyExists
	}
	s.requests[request.ID] = request
	s.idempotencyKeys[key] = request.ID
	return nil
}

func (s *MemoryStore) ByID(ctx context.Context, requestID string) (Request, error) {
	if err := contextError(ctx); err != nil {
		return Request{}, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	request, ok := s.requests[requestID]
	if !ok {
		return Request{}, ErrNotFound
	}
	return request, nil
}

func (s *MemoryStore) ByIdempotencyKey(
	ctx context.Context,
	kind Kind,
	userID int64,
	key string,
) (Request, error) {
	if err := contextError(ctx); err != nil {
		return Request{}, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	requestID, ok := s.idempotencyKeys[idempotencyMapKey(kind, userID, key)]
	if !ok {
		return Request{}, ErrNotFound
	}
	return s.requests[requestID], nil
}

func (s *MemoryStore) ListByUser(ctx context.Context, userID int64) ([]Request, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	requests := make([]Request, 0)
	for _, request := range s.requests {
		if request.UserID == userID {
			requests = append(requests, request)
		}
	}
	sortRequests(requests)
	return requests, nil
}

func (s *MemoryStore) Pending(ctx context.Context, limit int) ([]Request, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = 100
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	requests := make([]Request, 0)
	for _, request := range s.requests {
		if !request.Status.Terminal() {
			requests = append(requests, request)
		}
	}
	sortRequests(requests)
	if len(requests) > limit {
		requests = requests[:limit]
	}
	return requests, nil
}

func (s *MemoryStore) Transition(
	ctx context.Context,
	requestID string,
	from Status,
	to Status,
	providerReference string,
	failureReason string,
	updatedAt int64,
) (Request, error) {
	if err := contextError(ctx); err != nil {
		return Request{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	request, ok := s.requests[requestID]
	if !ok {
		return Request{}, ErrNotFound
	}
	if request.Status == to {
		return request, nil
	}
	if request.Status != from {
		return Request{}, ErrConcurrentUpdate
	}
	if !ValidTransition(request.Kind, from, to) {
		return Request{}, ErrInvalidTransition
	}

	request.Status = to
	if providerReference != "" {
		request.ProviderReference = providerReference
	}
	if failureReason != "" {
		request.FailureReason = failureReason
	}
	request.UpdatedAt = updatedAt
	s.requests[requestID] = request

	s.nextEventID++
	s.events[requestID] = append(s.events[requestID], Event{
		ID:         s.nextEventID,
		RequestID:  requestID,
		FromStatus: from,
		ToStatus:   to,
		Reason:     failureReason,
		CreatedAt:  updatedAt,
	})
	return request, nil
}

func (s *MemoryStore) Events(ctx context.Context, requestID string) ([]Event, error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	if _, ok := s.requests[requestID]; !ok {
		return nil, ErrNotFound
	}
	events := s.events[requestID]
	copied := make([]Event, len(events))
	copy(copied, events)
	return copied, nil
}

func idempotencyMapKey(kind Kind, userID int64, key string) string {
	return string(kind) + ":" + strconv.FormatInt(userID, 10) + ":" + key
}

func sortRequests(requests []Request) {
	sort.Slice(requests, func(i, j int) bool {
		if requests[i].CreatedAt == requests[j].CreatedAt {
			return requests[i].ID < requests[j].ID
		}
		return requests[i].CreatedAt < requests[j].CreatedAt
	})
}

func contextError(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}
