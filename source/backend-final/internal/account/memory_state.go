package account

import (
	"fmt"
	"strconv"
)

const (
	memoryStateVersionV1 = 1
	memoryStateVersion   = 2
)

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

type SettlementOrderSnapshot struct {
	Reference     string
	ReservationID string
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
	SettlementOrder  []SettlementOrderSnapshot
	TradeOrder       []string
	OperationOrder   []string
	Ledger           []LedgerEntry
	NextLedgerID     int64
}

func (s *MemoryStore) ExportState() MemoryState {
	s.mu.RLock()
	defer s.mu.RUnlock()

	state := MemoryState{
		Version:          memoryStateVersion,
		Accounts:         make([]BalanceSnapshot, 0, len(s.accounts)),
		Reservations:     make([]ReservationSnapshot, 0, len(s.reservations)+len(s.orderReservations)),
		Settlements:      make([]SettlementSnapshot, 0, len(s.settlements)),
		TradeSettlements: make([]TradeSettlement, 0, len(s.tradeSettlements)),
		Operations:       make([]AccountOperationSnapshot, 0, len(s.operations)),
		Ledger:           append([]LedgerEntry(nil), s.ledger...),
		NextLedgerID:     s.nextLedgerID,
	}
	for _, balance := range s.accounts {
		state.Accounts = append(state.Accounts, balance.Snapshot())
	}
	for reservationID, reservation := range s.reservations {
		state.Reservations = append(state.Reservations, ReservationSnapshot{
			ReservationID: reservationID,
			UserID:        reservation.userID,
			Currency:      reservation.currency,
			Amount:        reservation.amount,
			Remaining:     reservation.remaining,
		})
	}
	for orderID, reservation := range s.orderReservations {
		state.Reservations = append(state.Reservations, ReservationSnapshot{
			ReservationID: "order:" + strconv.FormatUint(orderID, 10),
			UserID:        reservation.userID,
			Currency:      reservation.currency,
			Amount:        reservation.amount,
			Remaining:     reservation.remaining,
		})
	}
	for key, settlement := range s.settlements {
		state.Settlements = append(state.Settlements, SettlementSnapshot{
			Reference:     key.reference,
			ReservationID: key.reservationID,
			ToUserID:      settlement.toUserID,
			Currency:      settlement.currency,
			Amount:        settlement.amount,
		})
	}
	for _, settlement := range s.tradeSettlements {
		state.TradeSettlements = append(state.TradeSettlements, settlement.settlement)
	}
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
	for _, key := range s.settlementOrder.order() {
		if _, ok := s.settlements[key]; ok {
			state.SettlementOrder = append(state.SettlementOrder, SettlementOrderSnapshot{
				Reference:     key.reference,
				ReservationID: key.reservationID,
			})
		}
	}
	for _, reference := range s.tradeSettlementOrder.order() {
		if _, ok := s.tradeSettlements[reference]; ok {
			state.TradeOrder = append(state.TradeOrder, reference)
		}
	}
	for _, reference := range s.operationOrder.order() {
		if _, ok := s.operations[reference]; ok {
			state.OperationOrder = append(state.OperationOrder, reference)
		}
	}
	return state
}

func (s *MemoryStore) RestoreState(state MemoryState) error {
	if state.Version != memoryStateVersionV1 && state.Version != memoryStateVersion {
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
	orderReservations := make(map[uint64]reservationState, len(state.Reservations))
	for _, snapshot := range state.Reservations {
		reservation := reservationState{
			userID:    snapshot.UserID,
			currency:  snapshot.Currency,
			amount:    snapshot.Amount,
			remaining: snapshot.Remaining,
		}
		if orderID, ok := parseOrderReservationID(snapshot.ReservationID); ok {
			orderReservations[orderID] = reservation
		} else {
			reservations[snapshot.ReservationID] = reservation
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
	s.orderReservations = orderReservations
	s.settlements = settlements
	s.tradeSettlements = tradeSettlements
	s.operations = operations
	s.ledger = append([]LedgerEntry(nil), state.Ledger...)
	s.nextLedgerID = state.NextLedgerID
	s.dirtyBalances = make(map[accountKey]uint64, len(s.accounts))
	s.spareBalances = make(map[accountKey]uint64)
	s.inflightChanges = nil
	s.dirtyVersion = 0
	for key := range s.accounts {
		s.markBalanceLocked(key)
	}

	settlementOrder := make([]settlementKey, 0, len(state.SettlementOrder))
	for _, snapshot := range state.SettlementOrder {
		settlementOrder = append(settlementOrder, settlementKey{
			reference:     snapshot.Reference,
			reservationID: snapshot.ReservationID,
		})
	}
	if len(settlementOrder) == 0 {
		for key := range s.settlements {
			settlementOrder = append(settlementOrder, key)
		}
	}
	tradeOrder := append([]string(nil), state.TradeOrder...)
	if len(tradeOrder) == 0 {
		for reference := range s.tradeSettlements {
			tradeOrder = append(tradeOrder, reference)
		}
	}
	operationOrder := append([]string(nil), state.OperationOrder...)
	if len(operationOrder) == 0 {
		for reference := range s.operations {
			operationOrder = append(operationOrder, reference)
		}
	}
	s.settlementOrder.reset(settlementOrder, s.historyLimit)
	s.tradeSettlementOrder.reset(tradeOrder, s.historyLimit)
	s.operationOrder.reset(operationOrder, s.historyLimit)
	s.pruneHistory()
	return nil
}

func (s *MemoryStore) pruneHistory() {
	if s.historyLimit <= 0 {
		return
	}
	if len(s.settlements) > s.historyLimit {
		order := s.settlementOrder.order()
		order = keepLast(order, s.historyLimit)
		keep := make(map[settlementKey]struct{}, len(order))
		for _, key := range order {
			keep[key] = struct{}{}
		}
		for key := range s.settlements {
			if _, ok := keep[key]; !ok {
				delete(s.settlements, key)
			}
		}
		s.settlementOrder.reset(order, s.historyLimit)
	}
	if len(s.tradeSettlements) > s.historyLimit {
		order := s.tradeSettlementOrder.order()
		order = keepLast(order, s.historyLimit)
		keep := make(map[string]struct{}, len(order))
		for _, key := range order {
			keep[key] = struct{}{}
		}
		for key := range s.tradeSettlements {
			if _, ok := keep[key]; !ok {
				delete(s.tradeSettlements, key)
			}
		}
		s.tradeSettlementOrder.reset(order, s.historyLimit)
	}
	if len(s.operations) > s.historyLimit {
		order := s.operationOrder.order()
		order = keepLast(order, s.historyLimit)
		keep := make(map[string]struct{}, len(order))
		for _, key := range order {
			keep[key] = struct{}{}
		}
		for key := range s.operations {
			if _, ok := keep[key]; !ok {
				delete(s.operations, key)
			}
		}
		s.operationOrder.reset(order, s.historyLimit)
	}
}

func keepLast[K comparable](keys []K, limit int) []K {
	if limit <= 0 || len(keys) <= limit {
		return keys
	}
	return keys[len(keys)-limit:]
}
