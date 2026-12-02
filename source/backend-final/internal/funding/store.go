package funding

import "context"

type Store interface {
	Create(ctx context.Context, request Request) error
	ByID(ctx context.Context, requestID string) (Request, error)
	ByIdempotencyKey(ctx context.Context, kind Kind, userID int64, key string) (Request, error)
	ListByUser(ctx context.Context, userID int64) ([]Request, error)
	Pending(ctx context.Context, limit int) ([]Request, error)
	Transition(
		ctx context.Context,
		requestID string,
		from Status,
		to Status,
		providerReference string,
		failureReason string,
		updatedAt int64,
	) (Request, error)
	Events(ctx context.Context, requestID string) ([]Event, error)
}
