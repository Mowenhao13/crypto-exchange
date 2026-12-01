package account

import (
	"context"
	"strings"
	"time"
)

// Service owns validation and delegates all state changes to Store. Database
// transactions, locking, and SQL stay outside the account domain package.
type Service struct {
	store Store
	now   func() time.Time
}

func NewService(stores ...Store) *Service {
	store := Store(NewMemoryStore())
	if len(stores) > 0 && stores[0] != nil {
		store = stores[0]
	}
	return &Service{
		store: store,
		now:   time.Now,
	}
}

func (s *Service) EnsureAccount(ctx context.Context, userID int64, currency string) (Balance, error) {
	currency, err := validateAccount(userID, currency)
	if err != nil {
		return Balance{}, err
	}
	return s.store.EnsureAccount(ctx, userID, currency, s.now().UnixMilli())
}

func (s *Service) Deposit(ctx context.Context, userID int64, currency string, amount Amount) (Balance, error) {
	currency, err := validateAccount(userID, currency)
	if err != nil {
		return Balance{}, err
	}
	if amount <= 0 {
		return Balance{}, ErrInvalidAmount
	}
	return s.store.Deposit(ctx, userID, currency, amount, s.now().UnixMilli())
}

func (s *Service) Balance(ctx context.Context, userID int64, currency string) (Balance, error) {
	currency, err := validateAccount(userID, currency)
	if err != nil {
		return Balance{}, err
	}
	return s.store.Balance(ctx, userID, currency)
}

func (s *Service) ListBalances(ctx context.Context, userID int64) ([]Balance, error) {
	if userID <= 0 {
		return nil, ErrInvalidUserID
	}
	return s.store.ListBalances(ctx, userID)
}

func (s *Service) Reserve(ctx context.Context, reservationID string, userID int64, currency string, amount Amount) error {
	reservationID = strings.TrimSpace(reservationID)
	if reservationID == "" {
		return ErrInvalidReservation
	}
	currency, err := validateAccount(userID, currency)
	if err != nil {
		return err
	}
	if amount <= 0 {
		return ErrInvalidAmount
	}
	return s.store.Reserve(ctx, reservationID, userID, currency, amount, s.now().UnixMilli())
}

func (s *Service) ReleaseReservation(ctx context.Context, reservationID string) (Amount, error) {
	reservationID = strings.TrimSpace(reservationID)
	if reservationID == "" {
		return 0, ErrInvalidReservation
	}
	return s.store.ReleaseReservation(ctx, reservationID, s.now().UnixMilli())
}

func (s *Service) SettleReservation(ctx context.Context, reference, reservationID string, toUserID int64, amount Amount) error {
	reference = strings.TrimSpace(reference)
	reservationID = strings.TrimSpace(reservationID)
	if reference == "" {
		return ErrInvalidReference
	}
	if reservationID == "" {
		return ErrInvalidReservation
	}
	if toUserID <= 0 {
		return ErrInvalidUserID
	}
	if amount <= 0 {
		return ErrInvalidAmount
	}
	return s.store.SettleReservation(ctx, reference, reservationID, toUserID, amount, s.now().UnixMilli())
}

func (s *Service) Ledger(ctx context.Context) ([]LedgerEntry, error) {
	return s.store.Ledger(ctx)
}

func validateAccount(userID int64, currency string) (string, error) {
	if userID <= 0 {
		return "", ErrInvalidUserID
	}
	normalized := strings.ToUpper(strings.TrimSpace(currency))
	if len(normalized) < 3 || len(normalized) > 16 {
		return "", ErrInvalidCurrency
	}
	for _, r := range normalized {
		if (r < 'A' || r > 'Z') && (r < '0' || r > '9') {
			return "", ErrInvalidCurrency
		}
	}
	return normalized, nil
}
