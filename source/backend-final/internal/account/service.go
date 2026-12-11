package account

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"time"
)

// Service owns validation and delegates all state changes to Store. Database
// transactions, locking, and SQL stay outside the account domain package.
type Service struct {
	store               Store
	now                 func() time.Time
	nextManualReference uint64
	unifiedSubmitter    UnifiedMutationSubmitter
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

func (s *Service) UnifiedTransactions() (UnifiedTransactionManager, bool) {
	manager, ok := s.store.(UnifiedTransactionManager)
	return manager, ok
}

func (s *Service) PipelinedTransactions() (PipelinedTransactionManager, bool) {
	manager, ok := s.store.(PipelinedTransactionManager)
	return manager, ok
}

func (s *Service) SetUnifiedMutationSubmitter(submitter UnifiedMutationSubmitter) {
	s.unifiedSubmitter = submitter
}

func (s *Service) submitUnified(ctx context.Context, mutations []Mutation) (bool, error) {
	if s.unifiedSubmitter == nil {
		return false, nil
	}
	normalized := append([]Mutation(nil), mutations...)
	for i := range normalized {
		normalized[i].Version = MutationVersion
	}
	return true, s.unifiedSubmitter(ctx, normalized)
}

func (s *Service) CaptureSnapshot(ctx context.Context) error {
	capturer, ok := s.store.(SnapshotCapturer)
	if !ok {
		return nil
	}
	return capturer.CaptureSnapshot(ctx)
}

func (s *Service) EnsureAccount(ctx context.Context, userID int64, currency string) (BalanceSnapshot, error) {
	currency, err := validateAccount(userID, currency)
	if err != nil {
		return BalanceSnapshot{}, err
	}
	updatedAt := s.now().UnixMilli()
	if submitted, err := s.submitUnified(ctx, []Mutation{{
		Kind:      MutationEnsureAccount,
		UserID:    userID,
		Currency:  currency,
		UpdatedAt: updatedAt,
	}}); submitted {
		if err != nil {
			return BalanceSnapshot{}, err
		}
		return s.store.Balance(ctx, userID, currency)
	}
	return s.store.EnsureAccount(ctx, userID, currency, updatedAt)
}

func (s *Service) EnsureAccounts(
	ctx context.Context,
	userID int64,
	currencies ...string,
) ([]BalanceSnapshot, error) {
	if userID <= 0 {
		return nil, ErrInvalidUserID
	}
	if len(currencies) == 0 {
		return []BalanceSnapshot{}, nil
	}
	normalized := make([]string, 0, len(currencies))
	for _, currency := range currencies {
		value, err := validateAccount(userID, currency)
		if err != nil {
			return nil, err
		}
		normalized = append(normalized, value)
	}
	updatedAt := s.now().UnixMilli()
	if submitted, err := s.submitUnified(ctx, []Mutation{{
		Kind:       MutationEnsureAccounts,
		UserID:     userID,
		Currencies: normalized,
		UpdatedAt:  updatedAt,
	}}); submitted {
		if err != nil {
			return nil, err
		}
		balances := make([]BalanceSnapshot, 0, len(normalized))
		for _, currency := range normalized {
			balance, err := s.store.Balance(ctx, userID, currency)
			if err != nil {
				return nil, err
			}
			balances = append(balances, balance)
		}
		return balances, nil
	}
	if ensurer, ok := s.store.(MultiAccountEnsurer); ok {
		return ensurer.EnsureAccounts(ctx, userID, normalized, updatedAt)
	}
	balances := make([]BalanceSnapshot, 0, len(normalized))
	for _, currency := range normalized {
		balance, err := s.store.EnsureAccount(ctx, userID, currency, updatedAt)
		if err != nil {
			return nil, err
		}
		balances = append(balances, balance)
	}
	return balances, nil
}

func (s *Service) Deposit(ctx context.Context, userID int64, currency string, amount Amount) (BalanceSnapshot, error) {
	currency, err := validateAccount(userID, currency)
	if err != nil {
		return BalanceSnapshot{}, err
	}
	if amount <= 0 {
		return BalanceSnapshot{}, ErrInvalidAmount
	}
	createdAt := s.now().UnixMilli()
	reference := fmt.Sprintf(
		"manual-deposit:%d:%d",
		createdAt,
		atomic.AddUint64(&s.nextManualReference, 1),
	)
	return s.CreditDeposit(ctx, reference, userID, currency, amount)
}

func (s *Service) CreditDeposit(
	ctx context.Context,
	reference string,
	userID int64,
	currency string,
	amount Amount,
) (BalanceSnapshot, error) {
	reference = strings.TrimSpace(reference)
	if reference == "" {
		return BalanceSnapshot{}, ErrInvalidReference
	}
	currency, err := validateAccount(userID, currency)
	if err != nil {
		return BalanceSnapshot{}, err
	}
	if amount <= 0 {
		return BalanceSnapshot{}, ErrInvalidAmount
	}
	createdAt := s.now().UnixMilli()
	if submitted, err := s.submitUnified(ctx, []Mutation{{
		Kind:      MutationCreditDeposit,
		Reference: reference,
		UserID:    userID,
		Currency:  currency,
		Amount:    amount,
		CreatedAt: createdAt,
	}}); submitted {
		if err != nil {
			return BalanceSnapshot{}, err
		}
		return s.store.Balance(ctx, userID, currency)
	}
	return s.store.CreditDeposit(ctx, reference, userID, currency, amount, createdAt)
}

func (s *Service) Balance(ctx context.Context, userID int64, currency string) (BalanceSnapshot, error) {
	currency, err := validateAccount(userID, currency)
	if err != nil {
		return BalanceSnapshot{}, err
	}
	return s.store.Balance(ctx, userID, currency)
}

func (s *Service) ListBalances(ctx context.Context, userID int64) ([]BalanceSnapshot, error) {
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
	createdAt := s.now().UnixMilli()
	if submitted, err := s.submitUnified(ctx, []Mutation{{
		Kind:          MutationReserve,
		ReservationID: reservationID,
		UserID:        userID,
		Currency:      currency,
		Amount:        amount,
		CreatedAt:     createdAt,
	}}); submitted {
		return err
	}
	return s.store.Reserve(ctx, reservationID, userID, currency, amount, createdAt)
}

// ReserveBatch validates reservations in slice order and preserves one result
// per request. Stores with a native batch primitive commit all valid
// reservations in one ordered transaction.
func (s *Service) ReserveBatch(
	ctx context.Context,
	requests []ReservationRequest,
) []error {
	results := make([]error, len(requests))
	if len(requests) == 0 {
		return results
	}
	normalized := make([]ReservationRequest, 0, len(requests))
	indexes := make([]int, 0, len(requests))
	for i, request := range requests {
		request.ReservationID = strings.TrimSpace(request.ReservationID)
		if request.ReservationID == "" {
			results[i] = ErrInvalidReservation
			continue
		}
		currency, err := validateAccount(request.UserID, request.Currency)
		if err != nil {
			results[i] = err
			continue
		}
		if request.Amount <= 0 {
			results[i] = ErrInvalidAmount
			continue
		}
		request.Currency = currency
		normalized = append(normalized, request)
		indexes = append(indexes, i)
	}
	if len(normalized) == 0 {
		return results
	}

	createdAt := s.now().UnixMilli()
	if reserver, ok := s.store.(BatchReserver); ok {
		batchResults := reserver.ReserveBatch(ctx, normalized, createdAt)
		for i, index := range indexes {
			if i < len(batchResults) {
				results[index] = batchResults[i]
			} else {
				results[index] = fmt.Errorf("account: missing batch reservation result")
			}
		}
		return results
	}
	for i, index := range indexes {
		request := normalized[i]
		results[index] = s.store.Reserve(
			ctx,
			request.ReservationID,
			request.UserID,
			request.Currency,
			request.Amount,
			createdAt,
		)
	}
	return results
}

func (s *Service) ReleaseReservation(ctx context.Context, reservationID string) (Amount, error) {
	reservationID = strings.TrimSpace(reservationID)
	if reservationID == "" {
		return 0, ErrInvalidReservation
	}
	return s.store.ReleaseReservation(ctx, reservationID, s.now().UnixMilli())
}

// ReleaseReservations preserves one result per reservation ID. Stores with a
// native batch primitive release all valid IDs in order.
func (s *Service) ReleaseReservations(
	ctx context.Context,
	reservationIDs []string,
) ([]Amount, []error) {
	amounts := make([]Amount, len(reservationIDs))
	errs := make([]error, len(reservationIDs))
	normalized := make([]string, 0, len(reservationIDs))
	indexes := make([]int, 0, len(reservationIDs))
	for i, reservationID := range reservationIDs {
		reservationID = strings.TrimSpace(reservationID)
		if reservationID == "" {
			errs[i] = ErrInvalidReservation
			continue
		}
		normalized = append(normalized, reservationID)
		indexes = append(indexes, i)
	}
	if len(normalized) == 0 {
		return amounts, errs
	}
	createdAt := s.now().UnixMilli()
	if releaser, ok := s.store.(BatchReleaser); ok {
		batchAmounts, batchErrs := releaser.ReleaseReservations(ctx, normalized, createdAt)
		for i, index := range indexes {
			if i < len(batchAmounts) {
				amounts[index] = batchAmounts[i]
			}
			if i < len(batchErrs) {
				errs[index] = batchErrs[i]
			} else {
				errs[index] = fmt.Errorf("account: missing batch release result")
			}
		}
		return amounts, errs
	}
	for i, index := range indexes {
		amounts[index], errs[index] = s.store.ReleaseReservation(
			ctx,
			normalized[i],
			createdAt,
		)
	}
	return amounts, errs
}

func (s *Service) SettleWithdrawal(ctx context.Context, reference, reservationID string) error {
	reference = strings.TrimSpace(reference)
	reservationID = strings.TrimSpace(reservationID)
	if reference == "" {
		return ErrInvalidReference
	}
	if reservationID == "" {
		return ErrInvalidReservation
	}
	createdAt := s.now().UnixMilli()
	if submitted, err := s.submitUnified(ctx, []Mutation{{
		Kind:          MutationSettleWithdrawal,
		Reference:     reference,
		ReservationID: reservationID,
		CreatedAt:     createdAt,
	}}); submitted {
		return err
	}
	return s.store.SettleWithdrawal(ctx, reference, reservationID, createdAt)
}

func (s *Service) ReleaseWithdrawal(ctx context.Context, reference, reservationID string) error {
	reference = strings.TrimSpace(reference)
	reservationID = strings.TrimSpace(reservationID)
	if reference == "" {
		return ErrInvalidReference
	}
	if reservationID == "" {
		return ErrInvalidReservation
	}
	createdAt := s.now().UnixMilli()
	if submitted, err := s.submitUnified(ctx, []Mutation{{
		Kind:          MutationReleaseWithdrawal,
		Reference:     reference,
		ReservationID: reservationID,
		CreatedAt:     createdAt,
	}}); submitted {
		return err
	}
	return s.store.ReleaseWithdrawal(ctx, reference, reservationID, createdAt)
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

// SettleTrade consumes the buyer's quote reservation and the seller's base
// reservation as one account transaction. Either both asset legs are applied or
// neither is.
func (s *Service) SettleTrade(ctx context.Context, settlement TradeSettlement) error {
	settlement, err := validateTradeSettlement(settlement)
	if err != nil {
		return err
	}
	return s.store.SettleTrade(ctx, settlement, s.now().UnixMilli())
}

func (s *Service) SettleTrades(ctx context.Context, settlements []TradeSettlement) error {
	if len(settlements) == 0 {
		return nil
	}
	normalized := make([]TradeSettlement, len(settlements))
	for i, settlement := range settlements {
		value, err := validateTradeSettlement(settlement)
		if err != nil {
			return err
		}
		normalized[i] = value
	}
	createdAt := s.now().UnixMilli()
	if settler, ok := s.store.(BatchTradeSettler); ok {
		return settler.SettleTrades(ctx, normalized, createdAt)
	}
	for _, settlement := range normalized {
		if err := s.store.SettleTrade(ctx, settlement, createdAt); err != nil {
			return err
		}
	}
	return nil
}

func validateTradeSettlement(settlement TradeSettlement) (TradeSettlement, error) {
	settlement.Reference = strings.TrimSpace(settlement.Reference)
	settlement.BuyerQuoteReservationID = strings.TrimSpace(settlement.BuyerQuoteReservationID)
	settlement.SellerBaseReservationID = strings.TrimSpace(settlement.SellerBaseReservationID)
	if settlement.Reference == "" {
		return TradeSettlement{}, ErrInvalidReference
	}
	if settlement.BuyerQuoteReservationID == "" || settlement.SellerBaseReservationID == "" {
		return TradeSettlement{}, ErrInvalidReservation
	}
	if settlement.BuyerUserID <= 0 || settlement.SellerUserID <= 0 {
		return TradeSettlement{}, ErrInvalidUserID
	}
	if settlement.BaseAmount <= 0 || settlement.QuoteAmount <= 0 {
		return TradeSettlement{}, ErrInvalidAmount
	}
	baseCurrency, err := validateAccount(settlement.BuyerUserID, settlement.BaseCurrency)
	if err != nil {
		return TradeSettlement{}, err
	}
	quoteCurrency, err := validateAccount(settlement.SellerUserID, settlement.QuoteCurrency)
	if err != nil {
		return TradeSettlement{}, err
	}
	if baseCurrency == quoteCurrency {
		return TradeSettlement{}, ErrInvalidCurrency
	}
	settlement.BaseCurrency = baseCurrency
	settlement.QuoteCurrency = quoteCurrency
	return settlement, nil
}

func (s *Service) Ledger(ctx context.Context) ([]LedgerEntry, error) {
	return s.store.Ledger(ctx)
}

func (s *Service) AccountStats() RuntimeStats {
	provider, ok := s.store.(StatsProvider)
	if !ok {
		return RuntimeStats{}
	}
	return provider.AccountStats()
}

func validateAccount(userID int64, currency string) (string, error) {
	if userID <= 0 {
		return "", ErrInvalidUserID
	}
	normalized := strings.ToUpper(strings.TrimSpace(currency))
	if len(normalized) < 1 || len(normalized) > 16 {
		return "", ErrInvalidCurrency
	}
	for _, r := range normalized {
		if (r < 'A' || r > 'Z') && (r < '0' || r > '9') && r != '_' {
			return "", ErrInvalidCurrency
		}
	}
	return normalized, nil
}
