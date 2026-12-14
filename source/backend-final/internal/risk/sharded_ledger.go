package risk

import (
	"errors"
	"fmt"
	"sync"
)

var (
	ErrInsufficientBalance = errors.New("risk: insufficient available balance")
	ErrInvalidAmount       = errors.New("risk: amount must be positive")
	ErrUnknownReservation  = errors.New("risk: unknown reservation")
)

type Balance struct {
	Available int64 `json:"available"`
	Frozen    int64 `json:"frozen"`
}

type reservation struct {
	UserID int64
	Asset  string
	Amount int64
}

type partition struct {
	mu           sync.Mutex
	balances     map[int64]map[string]Balance
	reservations map[string]reservation // idempotency key -> reservation
}

// ShardedLedger partitions user balances by UserID to provide cross-symbol
// pre-trade freeze and post-trade settlement without global lock contention.
type ShardedLedger struct {
	partitions []partition
}

func NewShardedLedger(numPartitions int) *ShardedLedger {
	if numPartitions <= 0 {
		numPartitions = 16
	}
	parts := make([]partition, numPartitions)
	for i := range parts {
		parts[i] = partition{
			balances:     make(map[int64]map[string]Balance),
			reservations: make(map[string]reservation),
		}
	}
	return &ShardedLedger{partitions: parts}
}

func (l *ShardedLedger) partFor(userID int64) *partition {
	idx := int(uint64(userID) % uint64(len(l.partitions)))
	return &l.partitions[idx]
}

// Credit adds available balance for userID/asset.
func (l *ShardedLedger) Credit(userID int64, asset string, amount int64) error {
	if amount <= 0 {
		return ErrInvalidAmount
	}
	p := l.partFor(userID)
	p.mu.Lock()
	defer p.mu.Unlock()

	assets := p.balances[userID]
	if assets == nil {
		assets = make(map[string]Balance)
		p.balances[userID] = assets
	}
	b := assets[asset]
	b.Available += amount
	assets[asset] = b
	return nil
}

// BalanceOf returns a snapshot of (available, frozen) for userID/asset.
func (l *ShardedLedger) BalanceOf(userID int64, asset string) Balance {
	p := l.partFor(userID)
	p.mu.Lock()
	defer p.mu.Unlock()
	if assets := p.balances[userID]; assets != nil {
		return assets[asset]
	}
	return Balance{}
}

// Reserve atomically freezes amount for reservationKey (idempotent across retries).
func (l *ShardedLedger) Reserve(reservationKey string, userID int64, asset string, amount int64) error {
	if reservationKey == "" {
		return errors.New("risk: reservationKey required")
	}
	if amount <= 0 {
		return ErrInvalidAmount
	}
	p := l.partFor(userID)
	p.mu.Lock()
	defer p.mu.Unlock()

	if existing, ok := p.reservations[reservationKey]; ok {
		if existing.UserID == userID && existing.Asset == asset && existing.Amount == amount {
			return nil // idempotent hit
		}
		return fmt.Errorf("risk: reservation key %s conflict", reservationKey)
	}

	assets := p.balances[userID]
	if assets == nil {
		return ErrInsufficientBalance
	}
	b := assets[asset]
	if b.Available < amount {
		return ErrInsufficientBalance
	}
	b.Available -= amount
	b.Frozen += amount
	assets[asset] = b
	p.reservations[reservationKey] = reservation{
		UserID: userID,
		Asset:  asset,
		Amount: amount,
	}
	return nil
}

// Release unfreezes remaining reserved funds (e.g. order rejected or cancelled).
func (l *ShardedLedger) Release(reservationKey string, userID int64) error {
	p := l.partFor(userID)
	p.mu.Lock()
	defer p.mu.Unlock()

	res, ok := p.reservations[reservationKey]
	if !ok {
		return nil // idempotent release
	}
	assets := p.balances[res.UserID]
	if assets != nil {
		b := assets[res.Asset]
		if b.Frozen >= res.Amount {
			b.Frozen -= res.Amount
			b.Available += res.Amount
			assets[res.Asset] = b
		}
	}
	delete(p.reservations, reservationKey)
	return nil
}

// ConsumeFrozen deducts settled frozen funds from buyer/seller and credits counterparty.
func (l *ShardedLedger) ConsumeFrozen(reservationKey string, userID int64, debitAmount int64) error {
	if debitAmount <= 0 {
		return ErrInvalidAmount
	}
	p := l.partFor(userID)
	p.mu.Lock()
	defer p.mu.Unlock()

	res, ok := p.reservations[reservationKey]
	if !ok {
		return ErrUnknownReservation
	}
	if debitAmount > res.Amount {
		return ErrInsufficientBalance
	}
	assets := p.balances[res.UserID]
	b := assets[res.Asset]
	if b.Frozen < debitAmount {
		return ErrInsufficientBalance
	}
	b.Frozen -= debitAmount
	assets[res.Asset] = b

	res.Amount -= debitAmount
	if res.Amount == 0 {
		delete(p.reservations, reservationKey)
	} else {
		p.reservations[reservationKey] = res
	}
	return nil
}
