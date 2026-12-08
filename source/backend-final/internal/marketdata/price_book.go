package marketdata

import "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"

// priceBook mirrors the matching orderbook's price index shape: a treap orders
// price levels while a map provides O(1) node lookup. It stores only aggregate
// quantity because order ownership remains in marketState.orders.
type priceBook struct {
	root  *priceNode
	nodes map[engine.PriceTicks]*priceNode
	bid   bool
}

type priceNode struct {
	price    engine.PriceTicks
	quantity engine.QtyLots
	priority uint64
	left     *priceNode
	right    *priceNode
}

func newPriceBook(bid bool) *priceBook {
	return &priceBook{
		nodes: make(map[engine.PriceTicks]*priceNode),
		bid:   bid,
	}
}

func (b *priceBook) set(price engine.PriceTicks, quantity engine.QtyLots) {
	if quantity <= 0 {
		b.remove(price)
		return
	}
	if node := b.nodes[price]; node != nil {
		node.quantity = quantity
		return
	}
	node := &priceNode{
		price:    price,
		quantity: quantity,
		priority: pricePriority(price),
	}
	b.nodes[price] = node
	b.root = insertPriceNode(b.root, node, b.bid)
}

func (b *priceBook) remove(price engine.PriceTicks) {
	if _, ok := b.nodes[price]; !ok {
		return
	}
	delete(b.nodes, price)
	var removedNode *priceNode
	b.root, removedNode = removePriceNode(b.root, price, b.bid)
	if removedNode != nil {
		removedNode.left = nil
		removedNode.right = nil
	}
}

func (b *priceBook) quantity(price engine.PriceTicks) engine.QtyLots {
	node := b.nodes[price]
	if node == nil {
		return 0
	}
	return node.quantity
}

func (b *priceBook) bestPrice() engine.PriceTicks {
	node := b.root
	if node == nil {
		return 0
	}
	for node.left != nil {
		node = node.left
	}
	return node.price
}

// levels traverses only the best `limit` price levels in price-time-priority
// order. It does not materialize or sort the remaining book.
func (b *priceBook) levels(limit int) []Level {
	if limit <= 0 || b.root == nil {
		return []Level{}
	}
	capacity := limit
	if len(b.nodes) < capacity {
		capacity = len(b.nodes)
	}
	levels := make([]Level, 0, capacity)
	var walk func(*priceNode) bool
	walk = func(node *priceNode) bool {
		if node == nil {
			return true
		}
		if !walk(node.left) {
			return false
		}
		levels = append(levels, Level{Price: node.price, Quantity: node.quantity})
		if len(levels) == limit {
			return false
		}
		return walk(node.right)
	}
	walk(b.root)
	return levels
}

func insertPriceNode(root, node *priceNode, bid bool) *priceNode {
	if root == nil {
		return node
	}
	if priceBefore(node.price, root.price, bid) {
		root.left = insertPriceNode(root.left, node, bid)
		if root.left.priority > root.priority {
			return rotatePriceRight(root)
		}
		return root
	}
	root.right = insertPriceNode(root.right, node, bid)
	if root.right.priority > root.priority {
		return rotatePriceLeft(root)
	}
	return root
}

func removePriceNode(root *priceNode, price engine.PriceTicks, bid bool) (*priceNode, *priceNode) {
	if root == nil {
		return nil, nil
	}
	if price == root.price {
		return mergePriceNodes(root.left, root.right), root
	}
	if priceBefore(price, root.price, bid) {
		var removed *priceNode
		root.left, removed = removePriceNode(root.left, price, bid)
		return root, removed
	}
	var removed *priceNode
	root.right, removed = removePriceNode(root.right, price, bid)
	return root, removed
}

func mergePriceNodes(left, right *priceNode) *priceNode {
	if left == nil {
		return right
	}
	if right == nil {
		return left
	}
	if left.priority > right.priority {
		left.right = mergePriceNodes(left.right, right)
		return left
	}
	right.left = mergePriceNodes(left, right.left)
	return right
}

func priceBefore(left, right engine.PriceTicks, bid bool) bool {
	if bid {
		return left > right
	}
	return left < right
}

func rotatePriceLeft(root *priceNode) *priceNode {
	next := root.right
	root.right = next.left
	next.left = root
	return next
}

func rotatePriceRight(root *priceNode) *priceNode {
	next := root.left
	root.left = next.right
	next.right = root
	return next
}

func pricePriority(price engine.PriceTicks) uint64 {
	value := uint64(price)
	value ^= value >> 30
	value *= 0xbf58476d1ce4e5b9
	value ^= value >> 27
	value *= 0x94d049bb133111eb
	value ^= value >> 31
	return value
}
