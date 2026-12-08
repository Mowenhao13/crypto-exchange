package account

import (
	"fmt"
	"sort"
)

const memoryStateVersion = 1

type ReservationSnapshot struct {
	ReservationID string
	UserID        int64
	Currency      string
	Amount        Amount
	Remaining     Amount
}

type SettlementSnapshot struct {
	Reference     string
	ReservationID string
	ToUserID      int64
	Currency      string
	Amount        Amount
}

type AccountOperationSnapshot struct {
	Reference     string
	Kind          string
	ReservationID string
	UserID        int64
	Currency      string
	Amount        Amount
}

type MemoryState struct {
	Version          int
	Accounts         []BalanceSnapshot
	Reservations     []ReservationSnapshot
	Settlements      []SettlementSnapshot
	TradeSettlements []TradeSettlement
	Operations       []AccountOperationSnapshot
	Ledger           []LedgerEntry
	NextLedgerID     int64
}

func (s *MemoryStore) ExportState() MemoryState {
	s.mu.RLock()
	defer s.mu.RUnlock()

	state := MemoryState{
		Version:          memoryStateVersion,
		Accounts:         make([]BalanceSnapshot, 0, len(s.accounts)),
		Reservations:     make([]ReservationSnapshot, 0, len(s.reservations)),
		Settlements:      make([]SettlementSnapshot, 0, len(s.settlements)),
		TradeSettlements: make([]TradeSettlement, 0, len(s.tradeSettlements)),
		Operations:       make([]AccountOperationSnapshot, 0, len(s.operations)),
		Ledger:           append([]LedgerEntry(nil), s.ledger...),
		NextLedgerID:     s.nextLedgerID,
	}
	for _, balance := range s.accounts {
		state.Accounts = append(state.Accounts, balance.Snapshot())
	}
	sort.Slice(state.Accounts, func(i, j int) bool {
		if state.Accounts[i].UserID == state.Accounts[j].UserID {
			return state.Accounts[i].Currency < state.Accounts[j].Currency
		}
		return state.Accounts[i].UserID < state.Accounts[j].UserID
	})
	for reservationID, reservation := range s.reservations {
		state.Reservations = append(state.Reservations, ReservationSnapshot{
			ReservationID: reservationID,
			UserID:        reservation.userID,
			Currency:      reservation.currency,
			Amount:        reservation.amount,
			Remaining:     reservation.remaining,
		})
	}
	sort.Slice(state.Reservations, func(i, j int) bool {
		return state.Reservations[i].ReservationID < state.Reservations[j].ReservationID
	})
	for key, settlement := range s.settlements {
		state.Settlements = append(state.Settlements, SettlementSnapshot{
			Reference:     key.reference,
			ReservationID: key.reservationID,
			ToUserID:      settlement.toUserID,
			Currency:      settlement.currency,
			Amount:        settlement.amount,
		})
	}
	sort.Slice(state.Settlements, func(i, j int) bool {
		if state.Settlements[i].Reference == state.Settlements[j].Reference {
			return state.Settlements[i].ReservationID < state.Settlements[j].ReservationID
		}
		return state.Settlements[i].Reference < state.Settlements[j].Reference
	})
	for _, settlement := range s.tradeSettlements {
		state.TradeSettlements = append(state.TradeSettlements, settlement.settlement)
	}
	sort.Slice(state.TradeSettlements, func(i, j int) bool {
		return state.TradeSettlements[i].Reference < state.TradeSettlements[j].Reference
	})
	for reference, operation := range s.operations {
		state.Operations = append(state.Operations, AccountOperationSnapshot{
			Reference:     reference,
			Kind:          operation.kind,
			ReservationID: operation.reservationID,
			UserID:        operation.userID,
			Currency:      operation.currency,
			Amount:        operation.amount,
		})
	}
	sort.Slice(state.Operations, func(i, j int) bool {
		return state.Operations[i].Reference < state.Operations[j].Reference
	})
	return state
}

func (s *MemoryStore) RestoreState(state MemoryState) error {
	if state.Version != memoryStateVersion {
		return fmt.Errorf("account: unsupported memory state version %d", state.Version)
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	accounts := make(map[accountKey]*Balance, len(state.Accounts))
	for _, snapshot := range state.Accounts {
		balance := NewBalance(snapshot.UserID, snapshot.Currency)
		balance.available = snapshot.Available
		balance.frozen = snapshot.Frozen
		balance.updatedAt = snapshot.UpdatedAt
		accounts[accountKey{userID: snapshot.UserID, currency: snapshot.Currency}] = balance
	}
	reservations := make(map[string]reservationState, len(state.Reservations))
	for _, snapshot := range state.Reservations {
		reservations[snapshot.ReservationID] = reservationState{
			userID:    snapshot.UserID,
			currency:  snapshot.Currency,
			amount:    snapshot.Amount,
			remaining: snapshot.Remaining,
		}
	}
	settlements := make(map[settlementKey]settlementState, len(state.Settlements))
	for _, snapshot := range state.Settlements {
		settlements[settlementKey{
			reference:     snapshot.Reference,
			reservationID: snapshot.ReservationID,
		}] = settlementState{
			toUserID: snapshot.ToUserID,
			currency: snapshot.Currency,
			amount:   snapshot.Amount,
		}
	}
	tradeSettlements := make(map[string]tradeSettlementState, len(state.TradeSettlements))
	for _, settlement := range state.TradeSettlements {
		tradeSettlements[settlement.Reference] = tradeSettlementState{settlement: settlement}
	}
	operations := make(map[string]accountOperationState, len(state.Operations))
	for _, snapshot := range state.Operations {
		operations[snapshot.Reference] = accountOperationState{
			kind:          snapshot.Kind,
			reservationID: snapshot.ReservationID,
			userID:        snapshot.UserID,
			currency:      snapshot.Currency,
			amount:        snapshot.Amount,
		}
	}

	s.accounts = accounts
	s.reservations = reservations
	s.settlements = settlements
	s.tradeSettlements = tradeSettlements
	s.operations = operations
	s.ledger = append([]LedgerEntry(nil), state.Ledger...)
	s.nextLedgerID = state.NextLedgerID
	return nil
}
