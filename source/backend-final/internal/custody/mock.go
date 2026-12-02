package custody

import (
	"context"
	"strings"
	"sync"
)

// Mock is an in-memory custody provider for local development and tests. It
// completes synchronously by default, while overrides can model pending and
// failed provider states.
type Mock struct {
	mu               sync.RWMutex
	results          map[string]Result
	providerRequests map[string]string
	overrides        map[string]Result
}

func NewMock() *Mock {
	return &Mock{
		results:          make(map[string]Result),
		providerRequests: make(map[string]string),
		overrides:        make(map[string]Result),
	}
}

func (m *Mock) Name() string {
	return "mock"
}

func (m *Mock) Submit(ctx context.Context, request Request) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if result, ok := m.results[request.RequestID]; ok {
		return result, nil
	}

	result, ok := m.overrides[request.RequestID]
	if !ok {
		result = Result{State: StateCompleted}
	}
	result = normalizeMockResult(request.RequestID, result)
	m.results[request.RequestID] = result
	m.providerRequests[result.ProviderReference] = request.RequestID
	return result, nil
}

func (m *Mock) Status(ctx context.Context, _ Request, providerReference string) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	if requestID, ok := m.providerRequests[providerReference]; ok {
		result := m.results[requestID]
		return result, nil
	}
	return Result{}, ErrRequestNotFound
}

// SetResult updates the provider result for a request. Tests and local demos
// use this to model a callback or a reconciliation poll.
func (m *Mock) SetResult(requestID string, result Result) {
	m.mu.Lock()
	defer m.mu.Unlock()

	result = normalizeMockResult(requestID, result)
	if existing, ok := m.results[requestID]; ok {
		delete(m.providerRequests, existing.ProviderReference)
		m.results[requestID] = result
		m.providerRequests[result.ProviderReference] = requestID
		return
	}
	m.overrides[requestID] = result
}

func normalizeMockResult(requestID string, result Result) Result {
	if result.State == "" {
		result.State = StateCompleted
	}
	if strings.TrimSpace(result.ProviderReference) == "" {
		result.ProviderReference = "mock:" + requestID
	}
	if result.State == StateFailed && strings.TrimSpace(result.FailureReason) == "" {
		result.FailureReason = "mock custody rejected the request"
	}
	return result
}
