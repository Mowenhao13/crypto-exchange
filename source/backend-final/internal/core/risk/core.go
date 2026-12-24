// Package risk implements the pure deterministic, single-writer, lock-free
// in-memory pre-trade freeze and post-trade settlement ledger core.
//
// It replaces per-order map[string]Balance and "order:<id>" string keys with
// flat pointer-free (GC noscan) arenas indexed by numeric UserAssetKey and
// OrderID uint64.
package risk

import (
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/contract"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/fixedpoint"
)

const invalidSlot uint32 = ^uint32(0)

// UserAssetKey is a compact, pointer-free map key identifying one account.
type UserAssetKey struct {
	UserID  contract.UserID
	AssetID contract.AssetID
	_       [6]byte
}

// Balance is a value snapshot of available and frozen funds.
type Balance struct {
	Available int64
	Frozen    int64
}

// AccountSlot stores one user/asset balance in a flat pointer-free arena.
type AccountSlot struct {
	UserID    contract.UserID
	Available int64
	Frozen    int64
	UpdatedAt int64
	AssetID   contract.AssetID
	_         [6]byte
}

// ReservationSlot stores one active order freeze in a flat pointer-free arena.
type ReservationSlot struct {
	OrderID   contract.OrderID
	UserID    contract.UserID
	Amount    int64
	Remaining int64
	CreatedAt int64
	freeNext  uint32
	AssetID   contract.AssetID
	inUse     bool
	_         uint8
}

// MarketPair maps a dense MarketSlot to its base/quote assets and scales.
type MarketPair struct {
	BaseAsset  contract.AssetID
	QuoteAsset contract.AssetID
	PriceScale uint8
	QtyScale   uint8
	QuoteScale uint8
	Configured bool
	_          [4]byte
}

// Options configures a Core hot-ledger instance.
type Options struct {
	MaxMarkets          int
	InitialAccounts     int
	InitialReservations int
}

// Core is a single-writer, lock-free deterministic balance and reservation core.
type Core struct {
	markets         []MarketPair
	accounts        []AccountSlot
	accountIndex    map[UserAssetKey]uint32
	reservations    []ReservationSlot
	reserveFreeHead uint32
	reserveIndex    map[uint64]uint32
}

// NewCore creates a pure hot-ledger Core.
func NewCore(opts Options) *Core {
	maxMarkets := opts.MaxMarkets
	if maxMarkets < 0 {
		maxMarkets = 0
	}
	initAccts := opts.InitialAccounts
	if initAccts < 0 {
		initAccts = 0
	}
	initRes := opts.InitialReservations
	if initRes < 0 {
		initRes = 0
	}
	return &Core{
		markets:         make([]MarketPair, maxMarkets),
		accounts:        make([]AccountSlot, 0, initAccts),
		accountIndex:    make(map[UserAssetKey]uint32, initAccts),
		reservations:    make([]ReservationSlot, 0, initRes),
		reserveFreeHead: invalidSlot,
		reserveIndex:    make(map[uint64]uint32, initRes),
	}
}

// RegisterMarket binds a MarketSlot to its base and quote AssetIDs.
func (c *Core) RegisterMarket(slot contract.MarketSlot, pair MarketPair) {
	idx := int(slot)
	if idx >= len(c.markets) {
		grown := make([]MarketPair, idx+1)
		copy(grown, c.markets)
		c.markets = grown
	}
	pair.Configured = true
	c.markets[idx] = pair
}

func (c *Core) getOrCreateAccount(userID contract.UserID, assetID contract.AssetID) (uint32, *AccountSlot) {
	key := UserAssetKey{UserID: userID, AssetID: assetID}
	if idx, ok := c.accountIndex[key]; ok {
		return idx, &c.accounts[idx]
	}
	idx := uint32(len(c.accounts))
	c.accounts = append(c.accounts, AccountSlot{
		UserID:  userID,
		AssetID: assetID,
	})
	c.accountIndex[key] = idx
	return idx, &c.accounts[idx]
}

func (c *Core) getAccount(userID contract.UserID, assetID contract.AssetID) *AccountSlot {
	key := UserAssetKey{UserID: userID, AssetID: assetID}
	idx, ok := c.accountIndex[key]
	if !ok {
		return nil
	}
	return &c.accounts[idx]
}

func (c *Core) acquireReservation(slot ReservationSlot) uint32 {
	slot.inUse = true
	slot.freeNext = invalidSlot
	if c.reserveFreeHead != invalidSlot {
		idx := c.reserveFreeHead
		c.reserveFreeHead = c.reservations[idx].freeNext
		c.reservations[idx] = slot
		return idx
	}
	idx := uint32(len(c.reservations))
	c.reservations = append(c.reservations, slot)
	return idx
}

func (c *Core) releaseReservationSlot(idx uint32) {
	c.reservations[idx] = ReservationSlot{
		freeNext: c.reserveFreeHead,
	}
	c.reserveFreeHead = idx
}

func (c *Core) emitBalance(buf *contract.EventBuffer, epoch uint64, acct *AccountSlot, ts int64) {
	if buf == nil || acct == nil {
		return
	}
	buf.Emit(contract.Event{
		Epoch: epoch,
		Kind:  contract.EventKindBalanceChanged,
		Balance: contract.BalanceEvent{
			UserID:    acct.UserID,
			AssetID:   acct.AssetID,
			Available: acct.Available,
			Frozen:    acct.Frozen,
			Timestamp: ts,
		},
	})
}

// Credit adds available balance to (userID, assetID) directly.
func (c *Core) Credit(userID contract.UserID, assetID contract.AssetID, amount int64, ts int64) contract.RejectCode {
	if userID <= 0 {
		return contract.RejectInvalidUserID
	}
	if assetID == 0 {
		return contract.RejectInvalidAsset
	}
	if amount <= 0 {
		return contract.RejectInvalidAmount
	}
	_, acct := c.getOrCreateAccount(userID, assetID)
	acct.Available += amount
	if ts > 0 {
		acct.UpdatedAt = ts
	}
	return contract.RejectNone
}

// BalanceOf returns a snapshot of (Available, Frozen) for (userID, assetID).
func (c *Core) BalanceOf(userID contract.UserID, assetID contract.AssetID) Balance {
	acct := c.getAccount(userID, assetID)
	if acct == nil {
		return Balance{}
	}
	return Balance{Available: acct.Available, Frozen: acct.Frozen}
}

// TotalAssets sums Available and Frozen across all accounts for assetID.
// Used by conservation-of-funds invariants in tests and audits.
func (c *Core) TotalAssets(assetID contract.AssetID) (available int64, frozen int64) {
	for i := range c.accounts {
		if c.accounts[i].AssetID == assetID {
			available += c.accounts[i].Available
			frozen += c.accounts[i].Frozen
		}
	}
	return available, frozen
}

// ActiveReservationCount returns the number of currently active order freezes.
func (c *Core) ActiveReservationCount() int {
	return len(c.reserveIndex)
}

func (c *Core) marketPair(slot contract.MarketSlot) (MarketPair, bool) {
	idx := int(slot)
	if idx < 0 || idx >= len(c.markets) || !c.markets[idx].Configured {
		return MarketPair{}, false
	}
	return c.markets[idx], true
}

func (c *Core) resolveReserve(cmd *contract.Command, pair MarketPair) (contract.AssetID, int64, contract.RejectCode) {
	if cmd.Bid {
		if cmd.ReserveAmount > 0 {
			return pair.QuoteAsset, int64(cmd.ReserveAmount), contract.RejectNone
		}
		if cmd.Kind == contract.CommandPlaceMarket && cmd.QuantityUnit == contract.QuantityUnitQuote {
			return pair.QuoteAsset, int64(cmd.Size), contract.RejectNone
		}
		price := cmd.Price
		if cmd.Kind == contract.CommandPlaceMarket {
			price = cmd.ProtectionPrice
		}
		if price <= 0 || cmd.Size <= 0 {
			return 0, 0, contract.RejectInvalidAmount
		}
		q, err := fixedpoint.MulDivRound(int64(price), int64(cmd.Size), pair.PriceScale, pair.QtyScale, pair.QuoteScale)
		if err != nil || q <= 0 {
			return 0, 0, contract.RejectInvalidAmount
		}
		return pair.QuoteAsset, q, contract.RejectNone
	}
	if cmd.ReserveAmount > 0 {
		return pair.BaseAsset, int64(cmd.ReserveAmount), contract.RejectNone
	}
	if cmd.Size <= 0 {
		return 0, 0, contract.RejectInvalidAmount
	}
	return pair.BaseAsset, int64(cmd.Size), contract.RejectNone
}

// PrepareBatch runs pre-trade credits and balance reservations in command order
// over a whole committed batch. Rejected commands have preRejects[i] populated.
func (c *Core) PrepareBatch(
	cmds []contract.Command,
	preRejects []contract.RejectCode,
	acctEvents *contract.EventBuffer,
) {
	for i := range cmds {
		if i < len(preRejects) && preRejects[i] != contract.RejectNone {
			continue
		}
		cmd := &cmds[i]
		switch cmd.Kind {
		case contract.CommandCredit:
			rej := c.Credit(cmd.UserID, cmd.AssetID, int64(cmd.Size), cmd.Timestamp)
			if rej != contract.RejectNone {
				preRejects[i] = rej
				continue
			}
			c.emitBalance(acctEvents, cmd.Epoch, c.getAccount(cmd.UserID, cmd.AssetID), cmd.Timestamp)

		case contract.CommandPlaceLimit, contract.CommandPlaceMarket:
			if cmd.UserID <= 0 {
				preRejects[i] = contract.RejectInvalidUserID
				continue
			}
			if cmd.OrderID == 0 {
				preRejects[i] = contract.RejectInvalidOrderID
				continue
			}
			pair, ok := c.marketPair(cmd.MarketSlot)
			if !ok {
				preRejects[i] = contract.RejectUnknownMarket
				continue
			}
			assetID, amount, rej := c.resolveReserve(cmd, pair)
			if rej != contract.RejectNone {
				preRejects[i] = rej
				continue
			}
			if existingIdx, exists := c.reserveIndex[uint64(cmd.OrderID)]; exists {
				res := &c.reservations[existingIdx]
				if res.UserID == cmd.UserID && res.AssetID == assetID && res.Amount == amount {
					continue // idempotent retry
				}
				preRejects[i] = contract.RejectReservationConflict
				continue
			}
			acct := c.getAccount(cmd.UserID, assetID)
			if acct == nil || acct.Available < amount {
				preRejects[i] = contract.RejectInsufficientBalance
				continue
			}
			acct.Available -= amount
			acct.Frozen += amount
			acct.UpdatedAt = cmd.Timestamp

			resIdx := c.acquireReservation(ReservationSlot{
				OrderID:   cmd.OrderID,
				UserID:    cmd.UserID,
				AssetID:   assetID,
				Amount:    amount,
				Remaining: amount,
				CreatedAt: cmd.Timestamp,
			})
			c.reserveIndex[uint64(cmd.OrderID)] = resIdx
			c.emitBalance(acctEvents, cmd.Epoch, acct, cmd.Timestamp)
		}
	}
}

// FinalizeBatch settles fills from matchEvents and releases unused frozen funds
// for rejected or terminal orders. Funds are strictly conserved across trades.
func (c *Core) FinalizeBatch(
	cmds []contract.Command,
	matchEvents []contract.Event,
	outcomes []contract.CommandOutcome,
	acctEvents *contract.EventBuffer,
) {
	for i := range cmds {
		cmd := &cmds[i]
		if cmd.Kind == contract.CommandCredit {
			continue
		}
		out := outcomes[i]
		if out.Reject != contract.RejectNone {
			if cmd.Kind == contract.CommandPlaceLimit || cmd.Kind == contract.CommandPlaceMarket {
				c.releaseOrder(cmd.OrderID, cmd.Epoch, cmd.Timestamp, acctEvents)
			}
			continue
		}

		start := int(out.EventOffset)
		end := start + int(out.EventCount)
		if start < 0 || end > len(matchEvents) {
			continue
		}
		pair, hasPair := c.marketPair(cmd.MarketSlot)
		for j := start; j < end; j++ {
			ev := &matchEvents[j]
			switch ev.Kind {
			case contract.EventKindTrade:
				if hasPair {
					c.settleTrade(&ev.Trade, pair, ev.Epoch, acctEvents)
				}
			case contract.EventKindOrderState:
				if isTerminalStatus(ev.Order.Order.Status) {
					c.releaseOrder(ev.Order.Order.ID, ev.Epoch, ev.Order.Timestamp, acctEvents)
				}
			}
		}
	}
}

func (c *Core) settleTrade(
	tr *contract.TradeEvent,
	pair MarketPair,
	epoch uint64,
	acctEvents *contract.EventBuffer,
) {
	quoteAmt := int64(tr.QuoteUnits)
	baseAmt := int64(tr.Size)

	// Debit buyer's frozen quote and release any price-improvement difference
	// later when the buyer order terminates.
	c.consumeFrozen(tr.BidOrder.ID, tr.BidOrder.UserID, pair.QuoteAsset, quoteAmt, epoch, tr.Timestamp, acctEvents)
	// Credit seller available quote.
	_, sellerQuote := c.getOrCreateAccount(tr.AskOrder.UserID, pair.QuoteAsset)
	sellerQuote.Available += quoteAmt
	sellerQuote.UpdatedAt = tr.Timestamp
	c.emitBalance(acctEvents, epoch, sellerQuote, tr.Timestamp)

	// Debit seller's frozen base.
	c.consumeFrozen(tr.AskOrder.ID, tr.AskOrder.UserID, pair.BaseAsset, baseAmt, epoch, tr.Timestamp, acctEvents)
	// Credit buyer available base.
	_, buyerBase := c.getOrCreateAccount(tr.BidOrder.UserID, pair.BaseAsset)
	buyerBase.Available += baseAmt
	buyerBase.UpdatedAt = tr.Timestamp
	c.emitBalance(acctEvents, epoch, buyerBase, tr.Timestamp)
}

func (c *Core) consumeFrozen(
	orderID contract.OrderID,
	userID contract.UserID,
	assetID contract.AssetID,
	amount int64,
	epoch uint64,
	ts int64,
	acctEvents *contract.EventBuffer,
) {
	if amount <= 0 {
		return
	}
	resIdx, ok := c.reserveIndex[uint64(orderID)]
	if !ok {
		return
	}
	res := &c.reservations[resIdx]
	debit := amount
	if debit > res.Remaining {
		debit = res.Remaining
	}
	acct := c.getAccount(userID, assetID)
	if acct != nil && acct.Frozen >= debit {
		acct.Frozen -= debit
		acct.UpdatedAt = ts
		c.emitBalance(acctEvents, epoch, acct, ts)
	}
	res.Remaining -= debit
	if res.Remaining == 0 {
		delete(c.reserveIndex, uint64(orderID))
		c.releaseReservationSlot(resIdx)
	}
}

func (c *Core) releaseOrder(
	orderID contract.OrderID,
	epoch uint64,
	ts int64,
	acctEvents *contract.EventBuffer,
) {
	resIdx, ok := c.reserveIndex[uint64(orderID)]
	if !ok {
		return
	}
	res := c.reservations[resIdx]
	if res.Remaining > 0 {
		acct := c.getAccount(res.UserID, res.AssetID)
		if acct != nil && acct.Frozen >= res.Remaining {
			acct.Frozen -= res.Remaining
			acct.Available += res.Remaining
			acct.UpdatedAt = ts
			c.emitBalance(acctEvents, epoch, acct, ts)
		}
	}
	delete(c.reserveIndex, uint64(orderID))
	c.releaseReservationSlot(resIdx)
}

func isTerminalStatus(s contract.OrderStatus) bool {
	return s == contract.OrderStatusFilled ||
		s == contract.OrderStatusCanceled ||
		s == contract.OrderStatusExpired ||
		s == contract.OrderStatusRejected
}
