package matching

import "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/contract"

const (
	priceTreeDegree   = 16
	priceTreeMaxItems = 2*priceTreeDegree - 1
	priceTreeMinItems = priceTreeDegree - 1
)

type priceTreeNode struct {
	count    int
	leaf     bool
	keys     [priceTreeMaxItems]contract.PriceTicks
	values   [priceTreeMaxItems]uint32
	children [priceTreeMaxItems + 1]*priceTreeNode
}

type priceNodePool struct {
	free []*priceTreeNode
}

func (p *priceNodePool) acquire(leaf bool) *priceTreeNode {
	if n := len(p.free); n > 0 {
		node := p.free[n-1]
		p.free[n-1] = nil
		p.free = p.free[:n-1]
		node.count = 0
		node.leaf = leaf
		return node
	}
	return &priceTreeNode{leaf: leaf}
}

func (p *priceNodePool) release(node *priceTreeNode) {
	if node == nil {
		return
	}
	clear(node.children[:node.count+1])
	node.count = 0
	p.free = append(p.free, node)
}

// priceTree is a compact fixed-fanout B-tree mapping PriceTicks to uint32 limit
// arena indices. Asks are sorted ascending; bids are sorted descending so the
// best level is always the leftmost item.
type priceTree struct {
	root    *priceTreeNode
	bestIdx uint32
	bid     bool
}

func newPriceTree(bid bool) priceTree {
	return priceTree{
		bestIdx: invalidIdx,
		bid:     bid,
	}
}

func (t *priceTree) less(a, b contract.PriceTicks) bool {
	if t.bid {
		return a > b
	}
	return a < b
}

func (t *priceTree) searchKey(node *priceTreeNode, key contract.PriceTicks) (int, bool) {
	lo, hi := 0, node.count
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if t.less(node.keys[mid], key) {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, lo < node.count && node.keys[lo] == key
}

func (t *priceTree) find(key contract.PriceTicks) uint32 {
	node := t.root
	for node != nil {
		idx, found := t.searchKey(node, key)
		if found {
			return node.values[idx]
		}
		if node.leaf {
			return invalidIdx
		}
		node = node.children[idx]
	}
	return invalidIdx
}

func (t *priceTree) best(limits *limitArena) (uint32, *Limit) {
	if t.bestIdx == invalidIdx {
		return invalidIdx, nil
	}
	return t.bestIdx, limits.slot(t.bestIdx)
}

func (t *priceTree) refreshBest() {
	node := t.root
	if node == nil {
		t.bestIdx = invalidIdx
		return
	}
	for !node.leaf {
		node = node.children[0]
	}
	if node.count == 0 {
		t.bestIdx = invalidIdx
		return
	}
	t.bestIdx = node.values[0]
}

func (t *priceTree) insert(pool *priceNodePool, limits *limitArena, limitIdx uint32) {
	limit := limits.slot(limitIdx)
	if limit == nil {
		return
	}
	key := limit.Price
	if t.root == nil {
		root := pool.acquire(true)
		root.keys[0] = key
		root.values[0] = limitIdx
		root.count = 1
		t.root = root
		t.bestIdx = limitIdx
		return
	}
	if t.root.count == priceTreeMaxItems {
		newRoot := pool.acquire(false)
		newRoot.children[0] = t.root
		t.splitChild(pool, newRoot, 0)
		t.root = newRoot
	}
	t.insertNonFull(pool, t.root, key, limitIdx)
	if t.bestIdx == invalidIdx {
		t.bestIdx = limitIdx
	} else if cur := limits.slot(t.bestIdx); cur == nil || t.less(key, cur.Price) {
		t.bestIdx = limitIdx
	}
}

func (t *priceTree) splitChild(pool *priceNodePool, parent *priceTreeNode, idx int) {
	full := parent.children[idx]
	right := pool.acquire(full.leaf)
	right.count = priceTreeMinItems

	mid := priceTreeDegree - 1
	copy(right.keys[:priceTreeMinItems], full.keys[priceTreeDegree:priceTreeMaxItems])
	copy(right.values[:priceTreeMinItems], full.values[priceTreeDegree:priceTreeMaxItems])
	if !full.leaf {
		copy(right.children[:priceTreeDegree], full.children[priceTreeDegree:priceTreeMaxItems+1])
		clear(full.children[priceTreeDegree : priceTreeMaxItems+1])
	}
	full.count = priceTreeMinItems

	copy(parent.children[idx+2:parent.count+2], parent.children[idx+1:parent.count+1])
	parent.children[idx+1] = right
	copy(parent.keys[idx+1:parent.count+1], parent.keys[idx:parent.count])
	copy(parent.values[idx+1:parent.count+1], parent.values[idx:parent.count])
	parent.keys[idx] = full.keys[mid]
	parent.values[idx] = full.values[mid]
	parent.count++
}

func (t *priceTree) insertNonFull(pool *priceNodePool, node *priceTreeNode, key contract.PriceTicks, val uint32) {
	for {
		idx, found := t.searchKey(node, key)
		if found {
			node.values[idx] = val
			return
		}
		if node.leaf {
			copy(node.keys[idx+1:node.count+1], node.keys[idx:node.count])
			copy(node.values[idx+1:node.count+1], node.values[idx:node.count])
			node.keys[idx] = key
			node.values[idx] = val
			node.count++
			return
		}
		if node.children[idx].count == priceTreeMaxItems {
			t.splitChild(pool, node, idx)
			if node.keys[idx] == key {
				node.values[idx] = val
				return
			}
			if t.less(node.keys[idx], key) {
				idx++
			}
		}
		node = node.children[idx]
	}
}

func (t *priceTree) remove(pool *priceNodePool, limits *limitArena, key contract.PriceTicks) {
	if t.root == nil {
		return
	}
	bestPrice := contract.PriceTicks(0)
	hasBest := false
	if cur := limits.slot(t.bestIdx); cur != nil {
		bestPrice = cur.Price
		hasBest = true
	}
	t.removeFrom(pool, t.root, key)
	if t.root.count == 0 {
		old := t.root
		if t.root.leaf {
			t.root = nil
		} else {
			t.root = t.root.children[0]
		}
		pool.release(old)
	}
	if !hasBest || key == bestPrice || t.root == nil {
		t.refreshBest()
	}
}

func (t *priceTree) removeFrom(pool *priceNodePool, node *priceTreeNode, key contract.PriceTicks) {
	idx, found := t.searchKey(node, key)
	if found {
		if node.leaf {
			copy(node.keys[idx:node.count-1], node.keys[idx+1:node.count])
			copy(node.values[idx:node.count-1], node.values[idx+1:node.count])
			node.count--
			return
		}
		left := node.children[idx]
		right := node.children[idx+1]
		if left.count >= priceTreeDegree {
			pk, pv := maxItem(left)
			node.keys[idx] = pk
			node.values[idx] = pv
			t.removeFrom(pool, left, pk)
			return
		}
		if right.count >= priceTreeDegree {
			sk, sv := minItem(right)
			node.keys[idx] = sk
			node.values[idx] = sv
			t.removeFrom(pool, right, sk)
			return
		}
		t.mergeChildren(pool, node, idx)
		t.removeFrom(pool, left, key)
		return
	}
	if node.leaf {
		return
	}
	child := node.children[idx]
	if child.count == priceTreeMinItems {
		idx = t.fillChild(pool, node, idx)
	}
	t.removeFrom(pool, node.children[idx], key)
}

func (t *priceTree) fillChild(pool *priceNodePool, parent *priceTreeNode, idx int) int {
	if idx > 0 && parent.children[idx-1].count >= priceTreeDegree {
		t.borrowFromPrev(parent, idx)
		return idx
	}
	if idx < parent.count && parent.children[idx+1].count >= priceTreeDegree {
		t.borrowFromNext(parent, idx)
		return idx
	}
	if idx < parent.count {
		t.mergeChildren(pool, parent, idx)
		return idx
	}
	t.mergeChildren(pool, parent, idx-1)
	return idx - 1
}

func (t *priceTree) borrowFromPrev(parent *priceTreeNode, idx int) {
	child := parent.children[idx]
	sibling := parent.children[idx-1]
	copy(child.keys[1:child.count+1], child.keys[:child.count])
	copy(child.values[1:child.count+1], child.values[:child.count])
	if !child.leaf {
		copy(child.children[1:child.count+2], child.children[:child.count+1])
		child.children[0] = sibling.children[sibling.count]
		sibling.children[sibling.count] = nil
	}
	child.keys[0] = parent.keys[idx-1]
	child.values[0] = parent.values[idx-1]
	parent.keys[idx-1] = sibling.keys[sibling.count-1]
	parent.values[idx-1] = sibling.values[sibling.count-1]
	child.count++
	sibling.count--
}

func (t *priceTree) borrowFromNext(parent *priceTreeNode, idx int) {
	child := parent.children[idx]
	sibling := parent.children[idx+1]
	child.keys[child.count] = parent.keys[idx]
	child.values[child.count] = parent.values[idx]
	if !child.leaf {
		child.children[child.count+1] = sibling.children[0]
		copy(sibling.children[:sibling.count], sibling.children[1:sibling.count+1])
		sibling.children[sibling.count] = nil
	}
	parent.keys[idx] = sibling.keys[0]
	parent.values[idx] = sibling.values[0]
	copy(sibling.keys[:sibling.count-1], sibling.keys[1:sibling.count])
	copy(sibling.values[:sibling.count-1], sibling.values[1:sibling.count])
	child.count++
	sibling.count--
}

func (t *priceTree) mergeChildren(pool *priceNodePool, parent *priceTreeNode, idx int) {
	left := parent.children[idx]
	right := parent.children[idx+1]
	left.keys[priceTreeMinItems] = parent.keys[idx]
	left.values[priceTreeMinItems] = parent.values[idx]
	copy(left.keys[priceTreeDegree:priceTreeMaxItems], right.keys[:right.count])
	copy(left.values[priceTreeDegree:priceTreeMaxItems], right.values[:right.count])
	if !left.leaf {
		copy(left.children[priceTreeDegree:priceTreeMaxItems+1], right.children[:right.count+1])
	}
	left.count = priceTreeMaxItems

	copy(parent.keys[idx:parent.count-1], parent.keys[idx+1:parent.count])
	copy(parent.values[idx:parent.count-1], parent.values[idx+1:parent.count])
	copy(parent.children[idx+1:parent.count], parent.children[idx+2:parent.count+1])
	parent.children[parent.count] = nil
	parent.count--
	pool.release(right)
}

func minItem(node *priceTreeNode) (contract.PriceTicks, uint32) {
	for !node.leaf {
		node = node.children[0]
	}
	return node.keys[0], node.values[0]
}

func maxItem(node *priceTreeNode) (contract.PriceTicks, uint32) {
	for !node.leaf {
		node = node.children[node.count]
	}
	return node.keys[node.count-1], node.values[node.count-1]
}

func (t *priceTree) walkUntil(limits *limitArena, fn func(uint32, *Limit) bool) {
	if t.root == nil {
		return
	}
	walkNodeUntil(t.root, limits, fn)
}

func walkNodeUntil(node *priceTreeNode, limits *limitArena, fn func(uint32, *Limit) bool) bool {
	for i := 0; i < node.count; i++ {
		if !node.leaf {
			if !walkNodeUntil(node.children[i], limits, fn) {
				return false
			}
		}
		lim := limits.slot(node.values[i])
		if lim != nil {
			if !fn(node.values[i], lim) {
				return false
			}
		}
	}
	if !node.leaf {
		return walkNodeUntil(node.children[node.count], limits, fn)
	}
	return true
}
