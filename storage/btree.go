package storage

import "bytes"

// btree is an in-memory B-tree index. Values, including tombstones, remain in
// the tree so a delete can be faithfully represented during WAL replay.
const btreeMinDegree = 16

type item struct {
	key       []byte
	value     []byte
	tombstone bool
}

type btreeNode struct {
	items    []item
	children []*btreeNode
	leaf     bool
}

type btree struct {
	root *btreeNode
}

func newBTree() *btree { return &btree{root: &btreeNode{leaf: true}} }

func (t *btree) get(key []byte) (item, bool) {
	return t.root.get(key)
}

func (n *btreeNode) get(key []byte) (item, bool) {
	i := n.search(key)
	if i < len(n.items) && bytes.Equal(n.items[i].key, key) {
		return n.items[i], true
	}
	if n.leaf {
		return item{}, false
	}
	return n.children[i].get(key)
}

func (n *btreeNode) search(key []byte) int {
	return sortSearch(len(n.items), func(i int) bool { return bytes.Compare(n.items[i].key, key) >= 0 })
}

func (t *btree) set(v item) {
	if _, ok := t.get(v.key); ok {
		t.replace(v.key, v)
		return
	}
	if len(t.root.items) == 2*btreeMinDegree-1 {
		root := &btreeNode{children: []*btreeNode{t.root}}
		root.splitChild(0)
		t.root = root
	}
	t.root.insertNonFull(v)
}

func (t *btree) replace(key []byte, v item) {
	n := t.root
	for {
		i := n.search(key)
		if i < len(n.items) && bytes.Equal(n.items[i].key, key) {
			n.items[i] = v
			return
		}
		n = n.children[i]
	}
}

func (n *btreeNode) splitChild(i int) {
	t := btreeMinDegree
	child := n.children[i]
	right := &btreeNode{leaf: child.leaf, items: append([]item(nil), child.items[t:]...)}
	middle := child.items[t-1]
	clear(child.items[t-1:])
	child.items = child.items[:t-1]
	if !child.leaf {
		right.children = append([]*btreeNode(nil), child.children[t:]...)
		clear(child.children[t:])
		child.children = child.children[:t]
	}
	n.items = append(n.items, item{})
	copy(n.items[i+1:], n.items[i:])
	n.items[i] = middle
	n.children = append(n.children, nil)
	copy(n.children[i+2:], n.children[i+1:])
	n.children[i+1] = right
}

func (n *btreeNode) insertNonFull(v item) {
	i := n.search(v.key)
	if n.leaf {
		n.items = append(n.items, item{})
		copy(n.items[i+1:], n.items[i:])
		n.items[i] = v
		return
	}
	if len(n.children[i].items) == 2*btreeMinDegree-1 {
		n.splitChild(i)
		if bytes.Compare(v.key, n.items[i].key) > 0 {
			i++
		}
	}
	n.children[i].insertNonFull(v)
}

func (t *btree) rangeItems(start, end []byte) []item {
	var result []item
	t.root.rangeItems(start, end, &result)
	return result
}

func (n *btreeNode) rangeItems(start, end []byte, result *[]item) {
	for i, v := range n.items {
		if !n.leaf && (len(start) == 0 || bytes.Compare(start, v.key) <= 0) {
			n.children[i].rangeItems(start, end, result)
		}
		if (len(start) == 0 || bytes.Compare(v.key, start) >= 0) &&
			(len(end) == 0 || bytes.Compare(v.key, end) < 0) && !v.tombstone {
			// The store replaces entire items and clones bytes on iterator access.
			// A shallow snapshot keeps the old immutable buffers alive.
			*result = append(*result, v)
		}
		if len(end) > 0 && bytes.Compare(v.key, end) >= 0 {
			return
		}
	}
	if !n.leaf {
		n.children[len(n.items)].rangeItems(start, end, result)
	}
}

// sortSearch is the small local equivalent of sort.Search, kept here so the
// B-tree's ordering primitive is explicit alongside its comparison semantics.
func sortSearch(n int, predicate func(int) bool) int {
	i, j := 0, n
	for i < j {
		h := int(uint(i+j) >> 1)
		if !predicate(h) {
			i = h + 1
		} else {
			j = h
		}
	}
	return i
}
