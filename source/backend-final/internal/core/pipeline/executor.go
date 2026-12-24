// Package pipeline composes the pure deterministic risk and matching cores
// using concrete types only (zero interface dispatch on the hot path).
package pipeline

import (
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/contract"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/core/matching"
	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/core/risk"
)

// Executor executes committed command batches through risk preparation,
// matching, and settlement/release over a caller-owned BatchWorkspace.
type Executor struct {
	risk     *risk.Core
	matching *matching.ShardBooks
}

// NewExecutor statically binds concrete risk and matching cores.
func NewExecutor(r *risk.Core, m *matching.ShardBooks) *Executor {
	return &Executor{
		risk:     r,
		matching: m,
	}
}

// Risk returns the bound risk core.
func (e *Executor) Risk() *risk.Core { return e.risk }

// Matching returns the bound matching shard books.
func (e *Executor) Matching() *matching.ShardBooks { return e.matching }

// ExecuteBatch runs PrepareBatch -> ApplyBatch -> FinalizeBatch in one
// single-threaded deterministic pass using the borrowed workspace buffers.
func (e *Executor) ExecuteBatch(cmds []contract.Command, ws *contract.BatchWorkspace) {
	ws.Prepare(len(cmds))
	e.risk.PrepareBatch(cmds, ws.PreRejects, &ws.AccountEvents)
	e.matching.ApplyBatch(cmds, ws.PreRejects, &ws.MatchEvents, ws.Outcomes)
	e.risk.FinalizeBatch(cmds, ws.MatchEvents.Items, ws.Outcomes, &ws.AccountEvents)
}
