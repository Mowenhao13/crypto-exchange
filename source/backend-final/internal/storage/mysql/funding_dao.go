package mysqlstorage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/funding"
	"github.com/jmoiron/sqlx"
)

type FundingDAO struct {
	db *sqlx.DB
}

type fundingRow struct {
	RequestID         string `db:"request_id"`
	Kind              string `db:"kind"`
	UserID            int64  `db:"user_id"`
	Currency          string `db:"currency"`
	Amount            int64  `db:"amount"`
	Network           string `db:"network"`
	Destination       string `db:"destination"`
	IdempotencyKey    string `db:"idempotency_key"`
	Status            string `db:"status"`
	Provider          string `db:"provider"`
	ProviderReference string `db:"provider_reference"`
	FailureReason     string `db:"failure_reason"`
	CreatedAt         int64  `db:"created_at"`
	UpdatedAt         int64  `db:"updated_at"`
}

type fundingEventRow struct {
	ID         int64  `db:"id"`
	RequestID  string `db:"request_id"`
	FromStatus string `db:"from_status"`
	ToStatus   string `db:"to_status"`
	Reason     string `db:"reason"`
	CreatedAt  int64  `db:"created_at"`
}

func NewFundingDAO(db *sqlx.DB) *FundingDAO {
	return &FundingDAO{db: db}
}

func (d *FundingDAO) Create(ctx context.Context, request funding.Request) error {
	const query = `
		INSERT INTO funding_requests (
			request_id, kind, user_id, currency, amount, network, destination,
			idempotency_key, status, provider, provider_reference, failure_reason,
			created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	_, err := d.db.ExecContext(ctx, query,
		request.ID,
		request.Kind,
		request.UserID,
		request.Currency,
		request.Amount,
		request.Network,
		request.Destination,
		request.IdempotencyKey,
		request.Status,
		request.Provider,
		request.ProviderReference,
		request.FailureReason,
		request.CreatedAt,
		request.UpdatedAt,
	)
	if isDuplicateEntry(err) {
		return funding.ErrAlreadyExists
	}
	if err != nil {
		return fmt.Errorf("create funding request: %w", err)
	}
	return nil
}

func (d *FundingDAO) ByID(ctx context.Context, requestID string) (funding.Request, error) {
	const query = `
		SELECT request_id, kind, user_id, currency, amount, network, destination,
		       idempotency_key, status, provider, provider_reference, failure_reason,
		       created_at, updated_at
		FROM funding_requests
		WHERE request_id = ?`
	var row fundingRow
	if err := d.db.GetContext(ctx, &row, query, requestID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return funding.Request{}, funding.ErrNotFound
		}
		return funding.Request{}, fmt.Errorf("get funding request: %w", err)
	}
	return row.request(), nil
}

func (d *FundingDAO) ByIdempotencyKey(
	ctx context.Context,
	kind funding.Kind,
	userID int64,
	key string,
) (funding.Request, error) {
	const query = `
		SELECT request_id, kind, user_id, currency, amount, network, destination,
		       idempotency_key, status, provider, provider_reference, failure_reason,
		       created_at, updated_at
		FROM funding_requests
		WHERE kind = ? AND user_id = ? AND idempotency_key = ?`
	var row fundingRow
	if err := d.db.GetContext(ctx, &row, query, kind, userID, key); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return funding.Request{}, funding.ErrNotFound
		}
		return funding.Request{}, fmt.Errorf("get funding request by idempotency key: %w", err)
	}
	return row.request(), nil
}

func (d *FundingDAO) ListByUser(ctx context.Context, userID int64) ([]funding.Request, error) {
	const query = `
		SELECT request_id, kind, user_id, currency, amount, network, destination,
		       idempotency_key, status, provider, provider_reference, failure_reason,
		       created_at, updated_at
		FROM funding_requests
		WHERE user_id = ?
		ORDER BY created_at, request_id`
	var rows []fundingRow
	if err := d.db.SelectContext(ctx, &rows, query, userID); err != nil {
		return nil, fmt.Errorf("list funding requests: %w", err)
	}
	requests := make([]funding.Request, len(rows))
	for i, row := range rows {
		requests[i] = row.request()
	}
	return requests, nil
}

func (d *FundingDAO) Pending(ctx context.Context, limit int) ([]funding.Request, error) {
	if limit <= 0 {
		limit = 100
	}
	const query = `
		SELECT request_id, kind, user_id, currency, amount, network, destination,
		       idempotency_key, status, provider, provider_reference, failure_reason,
		       created_at, updated_at
		FROM funding_requests
		WHERE status IN ('PENDING', 'PROCESSING', 'APPLYING', 'COMPENSATING')
		ORDER BY updated_at, request_id
		LIMIT ?`
	var rows []fundingRow
	if err := d.db.SelectContext(ctx, &rows, query, limit); err != nil {
		return nil, fmt.Errorf("list pending funding requests: %w", err)
	}
	requests := make([]funding.Request, len(rows))
	for i, row := range rows {
		requests[i] = row.request()
	}
	return requests, nil
}

func (d *FundingDAO) Transition(
	ctx context.Context,
	requestID string,
	from funding.Status,
	to funding.Status,
	providerReference string,
	failureReason string,
	updatedAt int64,
) (funding.Request, error) {
	var result funding.Request
	err := withTransaction(ctx, d.db, func(tx *sqlx.Tx) error {
		const selectQuery = `
			SELECT request_id, kind, user_id, currency, amount, network, destination,
			       idempotency_key, status, provider, provider_reference, failure_reason,
			       created_at, updated_at
			FROM funding_requests
			WHERE request_id = ?
			FOR UPDATE`
		var row fundingRow
		if err := tx.GetContext(ctx, &row, selectQuery, requestID); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return funding.ErrNotFound
			}
			return err
		}
		if row.Status == string(to) {
			result = row.request()
			return nil
		}
		if row.Status != string(from) {
			return funding.ErrConcurrentUpdate
		}
		request := row.request()
		if !funding.ValidTransition(request.Kind, from, to) {
			return funding.ErrInvalidTransition
		}

		const updateQuery = `
			UPDATE funding_requests
			SET status = ?,
			    provider_reference = CASE WHEN ? = '' THEN provider_reference ELSE ? END,
			    failure_reason = CASE WHEN ? = '' THEN failure_reason ELSE ? END,
			    updated_at = ?
			WHERE request_id = ?`
		if _, err := tx.ExecContext(ctx, updateQuery,
			to,
			providerReference,
			providerReference,
			failureReason,
			failureReason,
			updatedAt,
			requestID,
		); err != nil {
			return err
		}
		const insertEvent = `
			INSERT INTO funding_request_events (
				request_id, from_status, to_status, reason, created_at
			) VALUES (?, ?, ?, ?, ?)`
		if _, err := tx.ExecContext(ctx, insertEvent,
			requestID,
			from,
			to,
			failureReason,
			updatedAt,
		); err != nil {
			return err
		}

		request.Status = to
		if providerReference != "" {
			request.ProviderReference = providerReference
		}
		if failureReason != "" {
			request.FailureReason = failureReason
		}
		request.UpdatedAt = updatedAt
		result = request
		return nil
	})
	return result, err
}

func (d *FundingDAO) Events(ctx context.Context, requestID string) ([]funding.Event, error) {
	const query = `
		SELECT id, request_id, from_status, to_status, reason, created_at
		FROM funding_request_events
		WHERE request_id = ?
		ORDER BY id`
	var rows []fundingEventRow
	if err := d.db.SelectContext(ctx, &rows, query, requestID); err != nil {
		return nil, fmt.Errorf("list funding request events: %w", err)
	}
	events := make([]funding.Event, len(rows))
	for i, row := range rows {
		events[i] = funding.Event{
			ID:         row.ID,
			RequestID:  row.RequestID,
			FromStatus: funding.Status(row.FromStatus),
			ToStatus:   funding.Status(row.ToStatus),
			Reason:     row.Reason,
			CreatedAt:  row.CreatedAt,
		}
	}
	return events, nil
}

func (r fundingRow) request() funding.Request {
	return funding.Request{
		ID:                r.RequestID,
		Kind:              funding.Kind(r.Kind),
		UserID:            r.UserID,
		Currency:          r.Currency,
		Amount:            r.Amount,
		Network:           r.Network,
		Destination:       r.Destination,
		IdempotencyKey:    r.IdempotencyKey,
		Status:            funding.Status(r.Status),
		Provider:          r.Provider,
		ProviderReference: r.ProviderReference,
		FailureReason:     r.FailureReason,
		CreatedAt:         r.CreatedAt,
		UpdatedAt:         r.UpdatedAt,
	}
}
