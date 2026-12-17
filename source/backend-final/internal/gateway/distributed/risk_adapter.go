package distributed

import "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/risk"

// PreTradeRiskClient isolates the stateless gateway from the current local
// transitional ledger. Production can replace this with a remote, user-sharded
// risk service without changing HTTP handlers.
type PreTradeRiskClient interface {
	Credit(userID int64, asset string, amount int64) error
	BalanceOf(userID int64, asset string) risk.Balance
	Reserve(key string, userID int64, asset string, amount int64) error
	Release(key string, userID int64) error
}

// LocalLedgerRisk is the explicit dev/single-replica adapter.
type LocalLedgerRisk struct {
	ledger *risk.ShardedLedger
}

func NewLocalLedgerRisk(partitions int) *LocalLedgerRisk {
	return &LocalLedgerRisk{ledger: risk.NewShardedLedger(partitions)}
}
func (r *LocalLedgerRisk) Credit(userID int64, asset string, amount int64) error {
	return r.ledger.Credit(userID, asset, amount)
}
func (r *LocalLedgerRisk) BalanceOf(userID int64, asset string) risk.Balance {
	return r.ledger.BalanceOf(userID, asset)
}
func (r *LocalLedgerRisk) Reserve(key string, userID int64, asset string, amount int64) error {
	return r.ledger.Reserve(key, userID, asset, amount)
}
func (r *LocalLedgerRisk) Release(key string, userID int64) error {
	return r.ledger.Release(key, userID)
}
