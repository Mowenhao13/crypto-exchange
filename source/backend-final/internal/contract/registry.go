package contract

import "fmt"

// SymbolRegistry maps human-readable market and asset strings to compact
// interned integer IDs at the cold-to-hot boundary. It is intended to be built
// at startup (or replaced via copy-on-write snapshot) and treated as immutable
// during hot-path reads so lookups require zero locks.
type SymbolRegistry struct {
	marketToID map[string]MarketID
	idToMarket []string
	assetToID  map[string]AssetID
	idToAsset  []string
}

// NewSymbolRegistry creates an empty registry with ID 0 reserved as invalid.
func NewSymbolRegistry() *SymbolRegistry {
	return &SymbolRegistry{
		marketToID: make(map[string]MarketID),
		idToMarket: []string{""},
		assetToID:  make(map[string]AssetID),
		idToAsset:  []string{""},
	}
}

// RegisterMarket assigns or returns the interned MarketID for symbol.
func (r *SymbolRegistry) RegisterMarket(symbol string) (MarketID, error) {
	if symbol == "" {
		return 0, fmt.Errorf("contract: market symbol must not be empty")
	}
	if id, ok := r.marketToID[symbol]; ok {
		return id, nil
	}
	if len(r.idToMarket) >= int(^MarketID(0)) {
		return 0, fmt.Errorf("contract: market registry exhausted")
	}
	id := MarketID(len(r.idToMarket))
	r.marketToID[symbol] = id
	r.idToMarket = append(r.idToMarket, symbol)
	return id, nil
}

// RegisterAsset assigns or returns the interned AssetID for asset code.
func (r *SymbolRegistry) RegisterAsset(asset string) (AssetID, error) {
	if asset == "" {
		return 0, fmt.Errorf("contract: asset code must not be empty")
	}
	if id, ok := r.assetToID[asset]; ok {
		return id, nil
	}
	if len(r.idToAsset) >= int(^AssetID(0)) {
		return 0, fmt.Errorf("contract: asset registry exhausted")
	}
	id := AssetID(len(r.idToAsset))
	r.assetToID[asset] = id
	r.idToAsset = append(r.idToAsset, asset)
	return id, nil
}

// MarketID resolves symbol to its interned MarketID.
func (r *SymbolRegistry) MarketID(symbol string) (MarketID, bool) {
	id, ok := r.marketToID[symbol]
	return id, ok
}

// MarketSymbol resolves an interned MarketID back to its symbol string.
func (r *SymbolRegistry) MarketSymbol(id MarketID) (string, bool) {
	if id == 0 || int(id) >= len(r.idToMarket) {
		return "", false
	}
	return r.idToMarket[id], true
}

// AssetID resolves asset code to its interned AssetID.
func (r *SymbolRegistry) AssetID(asset string) (AssetID, bool) {
	id, ok := r.assetToID[asset]
	return id, ok
}

// AssetCode resolves an interned AssetID back to its code string.
func (r *SymbolRegistry) AssetCode(id AssetID) (string, bool) {
	if id == 0 || int(id) >= len(r.idToAsset) {
		return "", false
	}
	return r.idToAsset[id], true
}
