package matching

import "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/contract"

// ShardBooks groups multiple lock-free Books owned by a single-writer shard.
// Lookup is an O(1) dense slice index by Command.MarketSlot, eliminating
// per-order string hashing in the hot path.
type ShardBooks struct {
	books []*Book
}

// NewShardBooks allocates a shard container with capacity for numSlots books.
func NewShardBooks(numSlots int) *ShardBooks {
	if numSlots < 0 {
		numSlots = 0
	}
	return &ShardBooks{
		books: make([]*Book, numSlots),
	}
}

// Register attaches book at its configured MarketSlot.
func (s *ShardBooks) Register(slot contract.MarketSlot, book *Book) {
	idx := int(slot)
	if idx >= len(s.books) {
		grown := make([]*Book, idx+1)
		copy(grown, s.books)
		s.books = grown
	}
	s.books[idx] = book
}

// Book returns the book bound to slot, or nil if unassigned.
func (s *ShardBooks) Book(slot contract.MarketSlot) *Book {
	idx := int(slot)
	if idx < 0 || idx >= len(s.books) {
		return nil
	}
	return s.books[idx]
}

// ApplyBatch executes an entire committed command batch in a tight,
// single-threaded loop with zero interface dispatch and zero heap allocations
// in steady state.
func (s *ShardBooks) ApplyBatch(
	cmds []contract.Command,
	preRejects []contract.RejectCode,
	eventBuf *contract.EventBuffer,
	outcomes []contract.CommandOutcome,
) {
	for i := range cmds {
		if i < len(preRejects) && preRejects[i] != contract.RejectNone {
			outcomes[i] = contract.CommandOutcome{
				Reject:      preRejects[i],
				FinalStatus: contract.OrderStatusRejected,
			}
			continue
		}
		cmd := &cmds[i]
		if cmd.Kind == contract.CommandCredit {
			// Account-only commands do not touch the orderbook.
			outcomes[i] = contract.CommandOutcome{}
			continue
		}
		slot := int(cmd.MarketSlot)
		if slot < 0 || slot >= len(s.books) || s.books[slot] == nil {
			outcomes[i] = contract.CommandOutcome{
				Reject:      contract.RejectUnknownMarket,
				FinalStatus: contract.OrderStatusRejected,
			}
			continue
		}
		outcomes[i] = s.books[slot].applyOne(cmd, eventBuf)
	}
}
