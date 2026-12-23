package sql

// txKeys indexes the latest private writes by physical key. The write journal
// and point map remain authoritative for values and savepoint rollback.
type txKeys struct {
	root *txKeyNode
	seed uint64
}

type txKeyNode struct {
	key         string
	priority    uint64
	left, right *txKeyNode
}

func (t *txKeys) add(key string) {
	// SplitMix64 gives sequential inserts independent heap priorities.
	t.seed += 0x9e3779b97f4a7c15
	p := t.seed
	p = (p ^ p>>30) * 0xbf58476d1ce4e5b9
	p = (p ^ p>>27) * 0x94d049bb133111eb
	t.root = insertTxKey(t.root, &txKeyNode{key: key, priority: p ^ p>>31})
}

func insertTxKey(root, node *txKeyNode) *txKeyNode {
	if root == nil {
		return node
	}
	if node.key < root.key {
		root.left = insertTxKey(root.left, node)
		if root.left.priority < root.priority {
			child := root.left
			root.left, child.right = child.right, root
			return child
		}
	} else if node.key > root.key {
		root.right = insertTxKey(root.right, node)
		if root.right.priority < root.priority {
			child := root.right
			root.right, child.left = child.left, root
			return child
		}
	}
	return root
}

func (t *txKeys) remove(key string) { t.root = removeTxKey(t.root, key) }

func removeTxKey(root *txKeyNode, key string) *txKeyNode {
	if root == nil {
		return nil
	}
	switch {
	case key < root.key:
		root.left = removeTxKey(root.left, key)
	case key > root.key:
		root.right = removeTxKey(root.right, key)
	default:
		return mergeTxKeys(root.left, root.right)
	}
	return root
}

func mergeTxKeys(left, right *txKeyNode) *txKeyNode {
	if left == nil {
		return right
	}
	if right == nil {
		return left
	}
	if left.priority < right.priority {
		left.right = mergeTxKeys(left.right, right)
		return left
	}
	right.left = mergeTxKeys(left, right.left)
	return right
}

func (t *txKeys) walk(lower, upper []byte, visit func(string)) {
	walkTxKeys(t.root, string(lower), string(upper), upper != nil, visit)
}

func walkTxKeys(n *txKeyNode, lower, upper string, bounded bool, visit func(string)) {
	if n == nil {
		return
	}
	if n.key > lower {
		walkTxKeys(n.left, lower, upper, bounded, visit)
	}
	if bounded && n.key >= upper {
		return
	}
	if n.key >= lower {
		visit(n.key)
	}
	walkTxKeys(n.right, lower, upper, bounded, visit)
}

type historicIndexDeletes struct {
	keys    txKeys
	seen    map[string]bool
	pos     int
	catalog *catalogLookups
}
