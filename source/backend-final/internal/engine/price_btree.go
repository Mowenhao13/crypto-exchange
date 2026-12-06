package engine

const (
	priceBTreeMaxKeys     = 2*priceBTreeDegree - 1
	priceBTreeMaxChildren = 2 * priceBTreeDegree
	priceBTreeMaxDepth    = 64
	// Tiny nodes are cheaper to scan than to enter a binary-search loop.
	priceBTreeLinearLimit = 8
)

type priceNode struct {
	count    int
	prices   [priceBTreeMaxKeys]float64
	limits   [priceBTreeMaxKeys]*Limit
	children [priceBTreeMaxChildren]*priceNode
}

func (n *priceNode) leaf() bool {
	return n.children[0] == nil
}

type priceNodePool struct {
	free     *priceNode
	count    int
	capacity int
}

func (p *priceNodePool) acquire() *priceNode {
	node := p.free
	if node == nil {
		return &priceNode{}
	}
	p.free = node.children[0]
	p.count--
	node.children[0] = nil
	return node
}

func (p *priceNodePool) release(node *priceNode) {
	if node == nil || p.capacity == 0 || p.count >= p.capacity {
		return
	}
	*node = priceNode{}
	node.children[0] = p.free
	p.free = node
	p.count++
}

type priceTree struct {
	root     *priceNode
	bid      bool
	bestNode *Limit
	count    int
}

func (t *priceTree) find(price float64) *Limit {
	node := t.root
	for node != nil {
		index := lowerBoundPrice(node, price, t.bid)
		if index < node.count && node.prices[index] == price {
			return node.limits[index]
		}
		if node.leaf() {
			return nil
		}
		node = node.children[index]
	}
	return nil
}

func (t *priceTree) insert(pool *priceNodePool, limit *Limit) {
	if t.root == nil {
		t.root = pool.acquire()
		insertNodeEntry(t.root, 0, limit.Price, limit)
		t.count++
		t.updateBest(limit)
		return
	}
	if t.root.count == priceBTreeMaxKeys {
		root := pool.acquire()
		root.children[0] = t.root
		t.splitChild(pool, root, 0, t.root)
		t.root = root
	}

	node := t.root
	for {
		index := lowerBoundPrice(node, limit.Price, t.bid)
		if index < node.count && node.prices[index] == limit.Price {
			node.limits[index] = limit
			t.updateBest(limit)
			return
		}
		if node.leaf() {
			insertNodeEntry(node, index, limit.Price, limit)
			t.count++
			t.updateBest(limit)
			return
		}

		child := node.children[index]
		if child.count == priceBTreeMaxKeys {
			t.splitChild(pool, node, index, child)
			if node.prices[index] == limit.Price {
				node.limits[index] = limit
				t.updateBest(limit)
				return
			}
			if priceBefore(limit.Price, node.prices[index], t.bid) {
				child = node.children[index]
			} else {
				child = node.children[index+1]
			}
		}
		node = child
	}
}

func (t *priceTree) splitChild(
	pool *priceNodePool,
	parent *priceNode,
	index int,
	child *priceNode,
) {
	right := pool.acquire()
	medianIndex := priceBTreeDegree - 1
	splitCount := priceBTreeMaxKeys - priceBTreeDegree
	right.count = splitCount
	copy(right.prices[:splitCount], child.prices[priceBTreeDegree:priceBTreeMaxKeys])
	copy(right.limits[:splitCount], child.limits[priceBTreeDegree:priceBTreeMaxKeys])
	if !child.leaf() {
		copy(
			right.children[:priceBTreeDegree],
			child.children[priceBTreeDegree:priceBTreeMaxChildren],
		)
	}

	medianPrice := child.prices[medianIndex]
	medianLimit := child.limits[medianIndex]
	child.count = medianIndex
	clearPriceNodeRange(child, child.count, priceBTreeMaxKeys)

	for i := parent.count; i > index; i-- {
		parent.prices[i] = parent.prices[i-1]
		parent.limits[i] = parent.limits[i-1]
		parent.children[i+1] = parent.children[i]
	}
	parent.prices[index] = medianPrice
	parent.limits[index] = medianLimit
	parent.children[index+1] = right
	parent.count++
}

func (t *priceTree) remove(pool *priceNodePool, price float64) (*Limit, bool) {
	if t.root == nil {
		return nil, false
	}

	var parents [priceBTreeMaxDepth]*priceNode
	var childIndexes [priceBTreeMaxDepth]int
	node := t.root
	depth := 0
	foundIndex := -1
	for {
		index := lowerBoundPrice(node, price, t.bid)
		if index < node.count && node.prices[index] == price {
			foundIndex = index
			break
		}
		if node.leaf() {
			return nil, false
		}
		if depth >= priceBTreeMaxDepth {
			return nil, false
		}
		parents[depth] = node
		childIndexes[depth] = index
		node = node.children[index]
		depth++
	}

	removedLimit := node.limits[foundIndex]
	leaf := node
	if !node.leaf() {
		parents[depth] = node
		childIndexes[depth] = foundIndex
		depth++
		predecessor := node.children[foundIndex]
		for !predecessor.leaf() {
			if depth >= priceBTreeMaxDepth {
				return nil, false
			}
			parents[depth] = predecessor
			childIndexes[depth] = predecessor.count
			predecessor = predecessor.children[predecessor.count]
			depth++
		}
		predecessorIndex := predecessor.count - 1
		node.prices[foundIndex] = predecessor.prices[predecessorIndex]
		node.limits[foundIndex] = predecessor.limits[predecessorIndex]
		removeNodeEntry(predecessor, predecessorIndex)
		leaf = predecessor
	} else {
		removeNodeEntry(node, foundIndex)
	}
	t.count--

	if leaf == t.root {
		if leaf.count == 0 {
			t.root = nil
			pool.release(leaf)
		}
		t.refreshBestAfterRemove(price)
		return removedLimit, true
	}
	if leaf.count >= priceBTreeDegree {
		t.refreshBestAfterRemove(price)
		return removedLimit, true
	}

	for d := depth - 1; d >= 0; d-- {
		parent := parents[d]
		index := childIndexes[d]
		child := parent.children[index]
		if child.count >= priceBTreeDegree {
			break
		}

		leftIndex := index - 1
		rightIndex := index + 1
		if leftIndex >= 0 && parent.children[leftIndex].count >= priceBTreeDegree {
			t.borrowFromLeft(parent, index)
			break
		}
		if rightIndex <= parent.count && parent.children[rightIndex].count >= priceBTreeDegree {
			t.borrowFromRight(parent, index)
			break
		}

		if leftIndex >= 0 {
			left := parent.children[leftIndex]
			mergePriceNodes(left, child, parent.prices[leftIndex], parent.limits[leftIndex])
			removeChildEntry(parent, leftIndex)
			pool.release(child)
			if parent == t.root && parent.count == 0 {
				t.root = left
				pool.release(parent)
				break
			}
			continue
		}

		right := parent.children[rightIndex]
		mergePriceNodes(child, right, parent.prices[index], parent.limits[index])
		removeChildEntry(parent, index)
		pool.release(right)
		if parent == t.root && parent.count == 0 {
			t.root = child
			pool.release(parent)
			break
		}
	}

	t.refreshBestAfterRemove(price)
	return removedLimit, true
}

func (t *priceTree) borrowFromLeft(parent *priceNode, index int) {
	child := parent.children[index]
	left := parent.children[index-1]
	for i := child.count; i > 0; i-- {
		child.prices[i] = child.prices[i-1]
		child.limits[i] = child.limits[i-1]
	}
	if !child.leaf() {
		for i := child.count + 1; i > 0; i-- {
			child.children[i] = child.children[i-1]
		}
		child.children[0] = left.children[left.count]
	}
	child.prices[0] = parent.prices[index-1]
	child.limits[0] = parent.limits[index-1]
	child.count++

	parent.prices[index-1] = left.prices[left.count-1]
	parent.limits[index-1] = left.limits[left.count-1]
	left.count--
	clearPriceNodeRange(left, left.count, left.count+1)
}

func (t *priceTree) borrowFromRight(parent *priceNode, index int) {
	child := parent.children[index]
	right := parent.children[index+1]
	child.prices[child.count] = parent.prices[index]
	child.limits[child.count] = parent.limits[index]
	if !child.leaf() {
		child.children[child.count+1] = right.children[0]
		for i := 0; i < right.count; i++ {
			right.children[i] = right.children[i+1]
		}
		right.children[right.count] = nil
	}
	child.count++

	parent.prices[index] = right.prices[0]
	parent.limits[index] = right.limits[0]
	removeNodeEntry(right, 0)
}

func mergePriceNodes(left, right *priceNode, separatorPrice float64, separatorLimit *Limit) {
	leftIndex := left.count
	left.prices[leftIndex] = separatorPrice
	left.limits[leftIndex] = separatorLimit
	copy(left.prices[leftIndex+1:], right.prices[:right.count])
	copy(left.limits[leftIndex+1:], right.limits[:right.count])
	if !left.leaf() {
		copy(left.children[leftIndex+1:], right.children[:right.count+1])
	}
	left.count += 1 + right.count
}

func removeChildEntry(node *priceNode, index int) {
	for i := index; i < node.count-1; i++ {
		node.prices[i] = node.prices[i+1]
		node.limits[i] = node.limits[i+1]
		node.children[i+1] = node.children[i+2]
	}
	node.count--
	node.prices[node.count] = 0
	node.limits[node.count] = nil
	node.children[node.count+1] = nil
}

func insertNodeEntry(node *priceNode, index int, price float64, limit *Limit) {
	for i := node.count; i > index; i-- {
		node.prices[i] = node.prices[i-1]
		node.limits[i] = node.limits[i-1]
	}
	node.prices[index] = price
	node.limits[index] = limit
	node.count++
}

func removeNodeEntry(node *priceNode, index int) {
	for i := index; i < node.count-1; i++ {
		node.prices[i] = node.prices[i+1]
		node.limits[i] = node.limits[i+1]
	}
	node.count--
	node.prices[node.count] = 0
	node.limits[node.count] = nil
}

func clearPriceNodeRange(node *priceNode, start, end int) {
	for i := start; i < end; i++ {
		node.prices[i] = 0
		node.limits[i] = nil
	}
	for i := start + 1; i < len(node.children); i++ {
		node.children[i] = nil
	}
}

func lowerBoundPrice(node *priceNode, price float64, bid bool) int {
	if priceBTreeHybridSearch && node.count <= priceBTreeLinearLimit {
		index := 0
		for index < node.count && priceBefore(node.prices[index], price, bid) {
			index++
		}
		return index
	}

	low := 0
	high := node.count
	for low < high {
		mid := low + (high-low)/2
		if priceBefore(node.prices[mid], price, bid) {
			low = mid + 1
		} else {
			high = mid
		}
	}
	return low
}

func priceBefore(a, b float64, bid bool) bool {
	if bid {
		return a > b
	}
	return a < b
}

func (t *priceTree) updateBest(limit *Limit) {
	if limit == nil {
		return
	}
	if t.bestNode == nil ||
		limit.Price == t.bestNode.Price ||
		priceBefore(limit.Price, t.bestNode.Price, t.bid) {
		t.bestNode = limit
	}
}

func (t *priceTree) refreshBestAfterRemove(price float64) {
	if t.bestNode != nil && t.bestNode.Price == price {
		t.bestNode = t.leftmost()
	}
}

func (t *priceTree) best() *Limit {
	return t.bestNode
}

func (t *priceTree) leftmost() *Limit {
	node := t.root
	if node == nil {
		return nil
	}
	for !node.leaf() {
		node = node.children[0]
	}
	if node.count == 0 {
		return nil
	}
	return node.limits[0]
}

func (t *priceTree) walkUntil(visit func(*Limit) bool) {
	var nodes [priceBTreeMaxDepth]*priceNode
	var indexes [priceBTreeMaxDepth]int
	depth := 0
	node := t.root
	for node != nil || depth > 0 {
		if node != nil {
			if depth >= priceBTreeMaxDepth {
				return
			}
			nodes[depth] = node
			indexes[depth] = 0
			depth++
			node = node.children[0]
			continue
		}
		top := depth - 1
		node = nodes[top]
		index := indexes[top]
		if index >= node.count {
			node = nil
			depth--
			continue
		}
		if !visit(node.limits[index]) {
			return
		}
		indexes[top] = index + 1
		node = node.children[index+1]
	}
}

func (t *priceTree) levels() []BookLevel {
	levels := make([]BookLevel, 0)
	t.walkUntil(func(limit *Limit) bool {
		levels = append(levels, BookLevel{
			Price:       limit.Price,
			TotalVolume: limit.TotalVolume,
			Orders:      limit.Orders(),
		})
		return true
	})
	return levels
}

func (t *priceTree) levelCount() int {
	return t.count
}

func (t *priceTree) releaseAll(pool *priceNodePool) {
	var nodes [priceBTreeMaxDepth]*priceNode
	var indexes [priceBTreeMaxDepth]int
	if t.root == nil {
		t.bestNode = nil
		t.count = 0
		return
	}
	nodes[0] = t.root
	depth := 1
	for depth > 0 {
		node := nodes[depth-1]
		index := indexes[depth-1]
		if index <= node.count {
			indexes[depth-1] = index + 1
			child := node.children[index]
			if child == nil {
				continue
			}
			if depth >= priceBTreeMaxDepth {
				continue
			}
			nodes[depth] = child
			indexes[depth] = 0
			depth++
			continue
		}
		depth--
		pool.release(node)
	}
	t.root = nil
	t.bestNode = nil
	t.count = 0
}
