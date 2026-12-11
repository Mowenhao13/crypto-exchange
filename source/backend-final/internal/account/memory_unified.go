package account

import (
	"context"
	"errors"
	"fmt"
)

func (s *MemoryStore) SealBootstrap() error {
	return nil
}

func (s *MemoryStore) BeginUnifiedTransaction(commandIndex uint64) error {
	s.unifiedOrderMu.Lock()
	for {
		current := s.unifiedIndex.Load()
		if commandIndex == current+1 {
			break
		}
		if commandIndex <= current {
			s.unifiedOrderMu.Unlock()
			return fmt.Errorf(
				"account memory: unified command index %d is not after %d",
				commandIndex,
				current,
			)
		}
		s.unifiedCond.Wait()
	}
	s.unifiedOrderMu.Unlock()

	s.unifiedTxMu.Lock()
	s.unifiedActive = true
	return nil
}

func (s *MemoryStore) ApplyUnifiedMutation(
	ctx context.Context,
	mutation Mutation,
) error {
	if !s.unifiedActive {
		return errors.New("account memory: unified transaction is not active")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return s.applyUnifiedMutation(ctx, mutation)
}

func (s *MemoryStore) ApplyUnifiedMutations(
	ctx context.Context,
	mutations []Mutation,
) []error {
	results := make([]error, len(mutations))
	if !s.unifiedActive {
		err := errors.New("account memory: unified transaction is not active")
		for i := range results {
			results[i] = err
		}
		return results
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for i, mutation := range mutations {
		results[i] = s.applyUnifiedMutation(ctx, mutation)
	}
	return results
}

func (s *MemoryStore) FinishUnifiedTransaction(commandIndex uint64) error {
	if !s.unifiedActive {
		return errors.New("account memory: unified transaction is not active")
	}
	s.unifiedOrderMu.Lock()
	current := s.unifiedIndex.Load()
	if commandIndex != current+1 {
		s.unifiedOrderMu.Unlock()
		s.unifiedActive = false
		s.unifiedTxMu.Unlock()
		s.unifiedCond.Broadcast()
		return fmt.Errorf(
			"account memory: finish unified command index %d after %d",
			commandIndex,
			current,
		)
	}
	s.unifiedIndex.Store(commandIndex)
	s.unifiedCond.Broadcast()
	s.unifiedOrderMu.Unlock()
	s.unifiedActive = false
	s.unifiedTxMu.Unlock()
	return nil
}

func (s *MemoryStore) AbortUnifiedTransaction() {
	if !s.unifiedActive {
		return
	}
	s.unifiedActive = false
	s.unifiedTxMu.Unlock()
	s.unifiedOrderMu.Lock()
	s.unifiedCond.Broadcast()
	s.unifiedOrderMu.Unlock()
}

func (s *MemoryStore) UnifiedCommandIndex() uint64 {
	return s.unifiedIndex.Load()
}

func (s *MemoryStore) applyUnifiedMutation(
	ctx context.Context,
	mutation Mutation,
) error {
	switch mutation.Kind {
	case MutationEnsureAccount:
		_, err := s.EnsureAccount(
			ctx,
			mutation.UserID,
			mutation.Currency,
			mutation.UpdatedAt,
		)
		return err
	case MutationEnsureAccounts:
		_, err := s.EnsureAccounts(
			ctx,
			mutation.UserID,
			mutation.Currencies,
			mutation.UpdatedAt,
		)
		return err
	case MutationCreditDeposit:
		_, err := s.CreditDeposit(
			ctx,
			mutation.Reference,
			mutation.UserID,
			mutation.Currency,
			mutation.Amount,
			mutation.CreatedAt,
		)
		return err
	case MutationReserve:
		if mutation.ReservationOrderID != 0 {
			return s.ReserveOrder(
				ctx,
				mutation.ReservationOrderID,
				mutation.UserID,
				mutation.Currency,
				mutation.Amount,
				mutation.CreatedAt,
			)
		}
		return s.Reserve(
			ctx,
			mutation.ReservationID,
			mutation.UserID,
			mutation.Currency,
			mutation.Amount,
			mutation.CreatedAt,
		)
	case MutationReleaseReservation:
		if mutation.ReservationOrderID != 0 {
			_, err := s.ReleaseReservationOrder(ctx, mutation.ReservationOrderID, mutation.CreatedAt)
			return err
		}
		_, err := s.ReleaseReservation(ctx, mutation.ReservationID, mutation.CreatedAt)
		return err
	case MutationSettleWithdrawal:
		return s.SettleWithdrawal(
			ctx,
			mutation.Reference,
			mutation.ReservationID,
			mutation.CreatedAt,
		)
	case MutationReleaseWithdrawal:
		return s.ReleaseWithdrawal(
			ctx,
			mutation.Reference,
			mutation.ReservationID,
			mutation.CreatedAt,
		)
	case MutationSettleReservation:
		return s.SettleReservation(
			ctx,
			mutation.Reference,
			mutation.ReservationID,
			mutation.ToUserID,
			mutation.Amount,
			mutation.CreatedAt,
		)
	case MutationSettleTrade:
		return s.SettleTrade(ctx, mutation.Settlement, mutation.CreatedAt)
	case MutationReserveBatch:
		for _, reservation := range mutation.Reservations {
			err := s.Reserve(
				ctx,
				reservation.ReservationID,
				reservation.UserID,
				reservation.Currency,
				reservation.Amount,
				mutation.CreatedAt,
			)
			if err != nil && !IsDomainError(err) {
				return err
			}
		}
		return nil
	case MutationReleaseReservations:
		_, results := s.ReleaseReservations(
			ctx,
			mutation.ReleaseReservationIDs,
			mutation.CreatedAt,
		)
		for _, err := range results {
			if err != nil && !IsDomainError(err) {
				return err
			}
		}
		return nil
	case MutationSettleTrades:
		return s.SettleTrades(ctx, mutation.Settlements, mutation.CreatedAt)
	default:
		return fmt.Errorf("account memory: unsupported mutation kind %d", mutation.Kind)
	}
}
