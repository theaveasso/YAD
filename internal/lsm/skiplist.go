package lsm

import (
	"bytes"
	"math/rand/v2"
)

const (
	maxLevel         = 12   // supports ~4^12 ≈ 16M entries comfortably
	levelProbability = 0.25 // chance a node also appears one level higher
)

type skiplistNode struct {
	entry Entry
	next  []*skiplistNode
}

type Skiplist struct {
	head      *skiplistNode // sentinel; holds no entry, has maxLevel next pointers
	height    int           // number of levels currently in use (1..maxLevel)
	length    int           // number of distinct keys
	sizeBytes int           // sum of len(key)+len(value) over all entries
	random    *rand.Rand
}

func NewSkiplist(seed int64) *Skiplist {
	return &Skiplist{
		head:   &skiplistNode{next: make([]*skiplistNode, maxLevel)},
		height: 1,
		random: rand.New(rand.NewPCG(uint64(seed), 0)),
	}
}

func (s *Skiplist) randomLevel() int {
	level := 1
	for level < maxLevel && s.random.Float64() < levelProbability {
		level++
	}
	return level
}

// TODO(you) — Task 5, Step 3. Steps:
//  1. Search, top level down. Keep update[level] = the last node whose key is
//     < entry.Key at that level (start each level from where the level above stopped).
//  2. candidate := update[0].next[0]. If candidate != nil and its key equals
//     entry.Key → replace candidate.entry, fix sizeBytes, return.
//  3. Otherwise: newLevel := s.randomLevel(). If newLevel > s.height, the new
//     levels' update[] entries are s.head; then raise s.height.
//  4. Build the node (next has newLevel slots) and, for each level < newLevel,
//     splice it in: node.next[level] = update[level].next[level];
//     update[level].next[level] = node.
//  5. length++ and sizeBytes += len(key) + len(value).
func (s *Skiplist) Set(entry Entry) {
	var update [maxLevel]*skiplistNode
	node := s.head
	for level := s.height - 1; level >= 0; level-- {
		for node.next[level] != nil && bytes.Compare(node.next[level].entry.Key, entry.Key) < 0 {
			node = node.next[level]
		}
		update[level] = node
	}

	candidate := update[0].next[0]
	if candidate != nil && bytes.Equal(candidate.entry.Key, entry.Key) {
		s.sizeBytes -= len(candidate.entry.Value)
		candidate.entry.Value = bytes.Clone(entry.Value)
		candidate.entry.Kind = entry.Kind
		s.sizeBytes += len(candidate.entry.Value)
		return
	}

	newLevel := s.randomLevel()
	if newLevel > s.height {
		for level := s.height; level < newLevel; level++ {
			update[level] = s.head
		}
		s.height = newLevel
	}

	newNode := &skiplistNode{
		entry: Entry{Key: bytes.Clone(entry.Key), Value: bytes.Clone(entry.Value), Kind: entry.Kind},
		next:  make([]*skiplistNode, newLevel),
	}

	for level := 0; level < newLevel; level++ {
		newNode.next[level] = update[level].next[level]
		update[level].next[level] = newNode
	}
	s.length++
	s.sizeBytes += len(entry.Key) + len(entry.Value)
}

func (s *Skiplist) Get(key []byte) (Entry, bool) {
	node := s.head
	for level := s.height - 1; level >= 0; level-- {
		for node.next[level] != nil && bytes.Compare(node.next[level].entry.Key, key) < 0 {
			node = node.next[level]
		}
	}

	candidate := node.next[0]
	if candidate != nil && bytes.Equal(candidate.entry.Key, key) {
		return candidate.entry, true
	}
	return Entry{}, false
}

func (s *Skiplist) Len() int { return s.length }

func (s *Skiplist) SizeBytes() int { return s.sizeBytes }

func (s *Skiplist) Iter() Iterator {
	return &skiplistIterator{nextNode: s.head.next[0]}
}

type skiplistIterator struct {
	nextNode *skiplistNode
	current  Entry
}

func (iterator *skiplistIterator) Next() bool {
	if iterator.nextNode == nil {
		return false
	}
	iterator.current = iterator.nextNode.entry
	iterator.nextNode = iterator.nextNode.next[0]
	return true
}

func (iterator *skiplistIterator) Entry() Entry { return iterator.current }
func (iterator *skiplistIterator) Err() error   { return nil }
func (iterator *skiplistIterator) Close() error { return nil }
