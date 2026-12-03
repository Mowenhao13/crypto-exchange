package funding

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/account"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/custody"
)

const maxTransitionSteps = 32

type AccountGateway interface {
	EnsureAccount(ctx context.Context, userID int64, currency string) (account.BalanceSnapshot, error)
	CreditDeposit(
		ctx context.Context,
		reference string,
		userID int64,
		currency string,
		amount account.Amount,
	) (account.BalanceSnapshot, error)
	Reserve(ctx context.Context, reservationID string, userID int64, currency string, amount account.Amount) error
	SettleWithdrawal(ctx context.Context, reference, reservationID string) error
	ReleaseWithdrawal(ctx context.Context, reference, reservationID string) error
}

type Observer interface {
	RequestUpdated(context.Context, Request)
}

type Service struct {
	store    Store
	accounts AccountGateway
	custody  custody.Adapter
	now      func() time.Time
	newID    func() (string, error)

	observerMu sync.RWMutex
	observer   Observer
}

func NewService(store Store, accounts AccountGateway, adapter custody.Adapter) (*Service, error) {
	if store == nil {
		return nil, errors.New("funding: store is required")
	}
	if accounts == nil {
		return nil, errors.New("funding: account gateway is required")
	}
	if adapter == nil || strings.TrimSpace(adapter.Name()) == "" {
		return nil, errors.New("funding: custody adapter is required")
	}
	return &Service{
		store:    store,
		accounts: accounts,
		custody:  adapter,
		now:      time.Now,
		newID:    randomID,
	}, nil
}

// SetObserver configures a best-effort private-status observer. Observers are
// called after durable state transitions and must not block for long.
func (s *Service) SetObserver(observer Observer) {
	s.observerMu.Lock()
	s.observer = observer
	s.observerMu.Unlock()
}

func (s *Service) Deposit(ctx context.Context, input DepositInput) (Request, error) {
	currency, network, key, err := normalizeDepositInput(input)
	if err != nil {
		return Request{}, err
	}
	request, err := s.prepareRequest(ctx, Request{
		Kind:           KindDeposit,
		UserID:         input.UserID,
		Currency:       currency,
		Amount:         input.Amount,
		Network:        network,
		IdempotencyKey: key,
	})
	if err != nil {
		return Request{}, err
	}
	return s.Process(ctx, request.ID)
}

func (s *Service) Withdraw(ctx context.Context, input WithdrawalInput) (Request, error) {
	currency, network, destination, key, err := normalizeWithdrawalInput(input)
	if err != nil {
		return Request{}, err
	}
	request, err := s.prepareRequest(ctx, Request{
		Kind:           KindWithdrawal,
		UserID:         input.UserID,
		Currency:       currency,
		Amount:         input.Amount,
		Network:        network,
		Destination:    destination,
		IdempotencyKey: key,
	})
	if err != nil {
		return Request{}, err
	}
	return s.Process(ctx, request.ID)
}

func (s *Service) Get(ctx context.Context, requestID string) (Request, error) {
	requestID = strings.TrimSpace(requestID)
	if requestID == "" {
		return Request{}, ErrNotFound
	}
	return s.store.ByID(ctx, requestID)
}

func (s *Service) List(ctx context.Context, userID int64) ([]Request, error) {
	if userID <= 0 {
		return nil, ErrInvalidUserID
	}
	return s.store.ListByUser(ctx, userID)
}

func (s *Service) Events(ctx context.Context, requestID string) ([]Event, error) {
	requestID = strings.TrimSpace(requestID)
	if requestID == "" {
		return nil, ErrNotFound
	}
	return s.store.Events(ctx, requestID)
}

// Process resumes a request from its persisted state. It is safe to call
// repeatedly and from multiple workers because account side effects use the
// funding request ID as an idempotency key.
func (s *Service) Process(ctx context.Context, requestID string) (Request, error) {
	requestID = strings.TrimSpace(requestID)
	if requestID == "" {
		return Request{}, ErrNotFound
	}

	var last Request
	for step := 0; step < maxTransitionSteps; step++ {
		request, err := s.store.ByID(ctx, requestID)
		if err != nil {
			return Request{}, err
		}
		last = request
		if request.Status.Terminal() {
			return request, nil
		}
		if request.Kind != KindDeposit && request.Kind != KindWithdrawal {
			return request, ErrInvalidKind
		}
		if request.Provider != s.custody.Name() {
			return request, ErrProviderMismatch
		}

		switch request.Status {
		case StatusPending:
			if request.Kind == KindWithdrawal {
				if err := s.reserveWithdrawal(ctx, request); err != nil {
					return s.failBeforeSubmission(ctx, request, err)
				}
			}

			result, err := s.custody.Submit(ctx, custodyRequest(request))
			if err != nil {
				return request, fmt.Errorf("%w: %v", ErrCustodyUnavailable, err)
			}
			result, err = normalizeCustodyResult(request, result)
			if err != nil {
				return request, err
			}
			_, err = s.transition(
				ctx,
				request,
				StatusProcessing,
				result.ProviderReference,
				result.FailureReason,
			)
			if errors.Is(err, ErrConcurrentUpdate) {
				continue
			}
			if err != nil {
				return request, err
			}

		case StatusProcessing:
			result, err := s.custody.Status(ctx, custodyRequest(request), request.ProviderReference)
			if err != nil {
				return request, fmt.Errorf("%w: %v", ErrCustodyUnavailable, err)
			}
			result, err = normalizeCustodyResult(request, result)
			if err != nil {
				return request, err
			}

			var next Status
			switch result.State {
			case custody.StatePending:
				return request, nil
			case custody.StateCompleted:
				next = StatusApplying
			case custody.StateFailed:
				if request.Kind == KindWithdrawal {
					next = StatusCompensating
				} else {
					next = StatusFailed
				}
			default:
				return request, ErrCustodyResult
			}
			_, err = s.transition(
				ctx,
				request,
				next,
				result.ProviderReference,
				result.FailureReason,
			)
			if errors.Is(err, ErrConcurrentUpdate) {
				continue
			}
			if err != nil {
				return request, err
			}

		case StatusApplying:
			reference := accountReference(request.ID)
			if request.Kind == KindDeposit {
				_, err = s.accounts.CreditDeposit(
					ctx,
					reference,
					request.UserID,
					request.Currency,
					account.Amount(request.Amount),
				)
			} else if request.Kind == KindWithdrawal {
				err = s.accounts.SettleWithdrawal(
					ctx,
					reference,
					withdrawalReservationID(request.ID),
				)
			} else {
				return request, ErrInvalidKind
			}
			if err != nil {
				return request, fmt.Errorf("apply funding request: %w", err)
			}
			_, err = s.transition(ctx, request, StatusCompleted, "", "")
			if errors.Is(err, ErrConcurrentUpdate) {
				continue
			}
			if err != nil {
				return request, err
			}

		case StatusCompensating:
			if request.Kind != KindWithdrawal {
				return request, ErrInvalidTransition
			}
			err := s.accounts.ReleaseWithdrawal(
				ctx,
				accountReference(request.ID)+":release",
				withdrawalReservationID(request.ID),
			)
			if err != nil {
				return request, fmt.Errorf("compensate withdrawal: %w", err)
			}
			_, err = s.transition(ctx, request, StatusFailed, "", "")
			if errors.Is(err, ErrConcurrentUpdate) {
				continue
			}
			if err != nil {
				return request, err
			}

		default:
			return request, ErrInvalidStatus
		}
	}
	return last, ErrTransitionLimit
}

func (s *Service) ProcessPending(ctx context.Context, limit int) (ProcessReport, error) {
	requests, err := s.store.Pending(ctx, limit)
	if err != nil {
		return ProcessReport{}, err
	}

	report := ProcessReport{}
	var firstErr error
	for _, request := range requests {
		if _, err := s.Process(ctx, request.ID); err != nil {
			report.Failed++
			if firstErr == nil {
				firstErr = fmt.Errorf("process funding request %s: %w", request.ID, err)
			}
			continue
		}
		report.Processed++
	}
	return report, firstErr
}

func (s *Service) prepareRequest(ctx context.Context, request Request) (Request, error) {
	if request.IdempotencyKey != "" {
		existing, err := s.store.ByIdempotencyKey(
			ctx,
			request.Kind,
			request.UserID,
			request.IdempotencyKey,
		)
		if err == nil {
			if !existing.SameTerms(request) {
				return Request{}, ErrIdempotencyConflict
			}
			return existing, nil
		}
		if !errors.Is(err, ErrNotFound) {
			return Request{}, err
		}
	}

	if _, err := s.accounts.EnsureAccount(ctx, request.UserID, request.Currency); err != nil {
		return Request{}, err
	}

	id, err := s.newID()
	if err != nil {
		return Request{}, fmt.Errorf("generate funding request id: %w", err)
	}
	now := s.now().UnixMilli()
	request.ID = id
	if request.IdempotencyKey == "" {
		request.IdempotencyKey = id
	}
	request.Status = StatusPending
	request.Provider = s.custody.Name()
	request.CreatedAt = now
	request.UpdatedAt = now
	if err := s.store.Create(ctx, request); err != nil {
		if !errors.Is(err, ErrAlreadyExists) {
			return Request{}, err
		}
		existing, lookupErr := s.store.ByIdempotencyKey(
			ctx,
			request.Kind,
			request.UserID,
			request.IdempotencyKey,
		)
		if lookupErr != nil {
			return Request{}, lookupErr
		}
		if !existing.SameTerms(request) {
			return Request{}, ErrIdempotencyConflict
		}
		return existing, nil
	}
	s.notify(ctx, request)
	return request, nil
}

func (s *Service) reserveWithdrawal(ctx context.Context, request Request) error {
	return s.accounts.Reserve(
		ctx,
		withdrawalReservationID(request.ID),
		request.UserID,
		request.Currency,
		account.Amount(request.Amount),
	)
}

func (s *Service) failBeforeSubmission(
	ctx context.Context,
	request Request,
	cause error,
) (Request, error) {
	if !permanentFundingError(cause) {
		return request, cause
	}
	failed, err := s.transition(ctx, request, StatusFailed, "", cause.Error())
	if errors.Is(err, ErrConcurrentUpdate) {
		return s.Process(ctx, request.ID)
	}
	if err != nil {
		return request, err
	}
	return failed, cause
}

func (s *Service) transition(
	ctx context.Context,
	request Request,
	to Status,
	providerReference string,
	failureReason string,
) (Request, error) {
	if !ValidTransition(request.Kind, request.Status, to) {
		return Request{}, fmt.Errorf(
			"%w: %s -> %s",
			ErrInvalidTransition,
			request.Status,
			to,
		)
	}
	updated, err := s.store.Transition(
		ctx,
		request.ID,
		request.Status,
		to,
		providerReference,
		strings.TrimSpace(failureReason),
		s.now().UnixMilli(),
	)
	if err == nil && updated.Status != request.Status {
		s.notify(ctx, updated)
	}
	return updated, err
}

func (s *Service) notify(ctx context.Context, request Request) {
	s.observerMu.RLock()
	observer := s.observer
	s.observerMu.RUnlock()
	if observer != nil {
		observer.RequestUpdated(ctx, request)
	}
}

func normalizeDepositInput(input DepositInput) (string, string, string, error) {
	currency, err := normalizeCurrency(input.Currency)
	if err != nil {
		return "", "", "", err
	}
	if input.UserID <= 0 {
		return "", "", "", ErrInvalidUserID
	}
	if input.Amount <= 0 {
		return "", "", "", ErrInvalidAmount
	}
	network, err := normalizeNetwork(input.Network)
	if err != nil {
		return "", "", "", err
	}
	key, err := normalizeIdempotencyKey(input.IdempotencyKey)
	if err != nil {
		return "", "", "", err
	}
	return currency, network, key, nil
}

func normalizeWithdrawalInput(input WithdrawalInput) (string, string, string, string, error) {
	currency, err := normalizeCurrency(input.Currency)
	if err != nil {
		return "", "", "", "", err
	}
	if input.UserID <= 0 {
		return "", "", "", "", ErrInvalidUserID
	}
	if input.Amount <= 0 {
		return "", "", "", "", ErrInvalidAmount
	}
	network, err := normalizeNetwork(input.Network)
	if err != nil {
		return "", "", "", "", err
	}
	destination := strings.TrimSpace(input.Destination)
	if destination == "" || len(destination) > 256 {
		return "", "", "", "", ErrInvalidDestination
	}
	key, err := normalizeIdempotencyKey(input.IdempotencyKey)
	if err != nil {
		return "", "", "", "", err
	}
	return currency, network, destination, key, nil
}

func normalizeCurrency(value string) (string, error) {
	currency := strings.ToUpper(strings.TrimSpace(value))
	if len(currency) < 3 || len(currency) > 16 {
		return "", ErrInvalidCurrency
	}
	for _, r := range currency {
		if (r < 'A' || r > 'Z') && (r < '0' || r > '9') {
			return "", ErrInvalidCurrency
		}
	}
	return currency, nil
}

func normalizeNetwork(value string) (string, error) {
	network := strings.ToUpper(strings.TrimSpace(value))
	if network == "" {
		network = "MOCK"
	}
	if len(network) > 32 {
		return "", ErrInvalidNetwork
	}
	for _, r := range network {
		if (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '-' && r != '_' {
			return "", ErrInvalidNetwork
		}
	}
	return network, nil
}

func normalizeIdempotencyKey(value string) (string, error) {
	key := strings.TrimSpace(value)
	if len(key) > 128 {
		return "", ErrInvalidIdempotency
	}
	for _, r := range key {
		if r < 0x21 || r > 0x7e {
			return "", ErrInvalidIdempotency
		}
	}
	return key, nil
}

func normalizeCustodyResult(request Request, result custody.Result) (custody.Result, error) {
	if !result.State.Valid() {
		return custody.Result{}, ErrCustodyResult
	}
	result.ProviderReference = strings.TrimSpace(result.ProviderReference)
	if result.ProviderReference == "" {
		result.ProviderReference = request.ProviderReference
	}
	if result.ProviderReference == "" {
		return custody.Result{}, fmt.Errorf("%w: provider reference is required", ErrCustodyResult)
	}
	result.FailureReason = strings.TrimSpace(result.FailureReason)
	if result.State == custody.StateFailed && result.FailureReason == "" {
		result.FailureReason = "custody operation failed"
	}
	return result, nil
}

func permanentFundingError(err error) bool {
	return errors.Is(err, account.ErrAccountNotFound) ||
		errors.Is(err, account.ErrInvalidUserID) ||
		errors.Is(err, account.ErrInvalidCurrency) ||
		errors.Is(err, account.ErrInvalidAmount) ||
		errors.Is(err, account.ErrAmountOverflow) ||
		errors.Is(err, account.ErrInsufficientFunds) ||
		errors.Is(err, account.ErrInsufficientFrozen) ||
		errors.Is(err, account.ErrInvalidReservation) ||
		errors.Is(err, account.ErrReservationConflict)
}

func custodyRequest(request Request) custody.Request {
	operation := custody.OperationDeposit
	if request.Kind == KindWithdrawal {
		operation = custody.OperationWithdrawal
	}
	return custody.Request{
		RequestID:   request.ID,
		Operation:   operation,
		UserID:      request.UserID,
		Currency:    request.Currency,
		Amount:      request.Amount,
		Network:     request.Network,
		Destination: request.Destination,
	}
}

func withdrawalReservationID(requestID string) string {
	return "withdrawal:" + requestID
}

func accountReference(requestID string) string {
	return "funding:" + requestID
}

func randomID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return "fund_" + hex.EncodeToString(raw[:]), nil
}
