package lsm

import (
	"bytes"
	"math/rand/v2"
)

// A skiplist is a sorted linked list with "express lanes".
//
//	level 3: head ─────────────────────────► 40 ──────────► nil
//	level 2: head ──────────► 20 ──────────► 40 ──────────► nil
//	level 1: head ──► 10 ───► 20 ───► 30 ──► 40 ───► 50 ──► nil
//	level 0: head ──► 10 ───► 20 ───► 30 ──► 40 ───► 50 ──► nil  (every node)
//
// Search starts at the top level, moves right while the next key is smaller,
// and drops down a level when it would overshoot. Expected cost: O(log n).
// Level 0 is a plain sorted list, which is why iteration is trivial.

const (
	maxLevel         = 12   // supports ~4^12 ≈ 16M entries comfortably
	levelProbability = 0.25 // chance a node also appears one level higher
)

type skiplistNode struct {
	entry Entry
	next  []*skiplistNode // next[level] = following node at that level
}

// Skiplist is the memtable: a sorted in-memory map from key to Entry.
// It is not safe for concurrent use; the DB's mutex guards it.
type Skiplist struct {
	head      *skiplistNode // sentinel; holds no entry, has maxLevel next pointers
	height    int           // number of levels currently in use (1..maxLevel)
	length    int           // number of distinct keys
	sizeBytes int           // sum of len(key)+len(value) over all entries
	random    *rand.Rand
}

// NewSkiplist returns an empty skiplist. The seed makes tests repeatable.
func NewSkiplist(seed int64) *Skiplist {
	return &Skiplist{
		head:   &skiplistNode{next: make([]*skiplistNode, maxLevel)},
		height: 1,
		random: rand.New(rand.NewPCG(uint64(seed), 0)),
	}
}

// randomLevel returns how many levels a new node spans: 1 with probability
// 0.75, 2 with 0.1875, 3 with ~0.047, ... capped at maxLevel.
func (s *Skiplist) randomLevel() int {
	level := 1
	for level < maxLevel && s.random.Float64() < levelProbability {
		level++
	}
	return level
}

// Set inserts entry, or replaces the existing entry with the same key.
// It stores copies of entry.Key and entry.Value (the caller may reuse them).
//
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
	_ = bytes.Compare // remove once you use bytes.Compare / bytes.Equal
}

// Get returns the entry for key. Tombstones are returned too (ok = true,
// Kind = KindDelete): the caller decides what a delete means.
//
// TODO(you) — Task 5, Step 3. Same top-down search as Set, without update[].
// After the search, check node.next[0]: equal key → found.
func (s *Skiplist) Get(key []byte) (Entry, bool) {
	return Entry{}, false
}

// Len returns the number of distinct keys.
func (s *Skiplist) Len() int { return s.length }

// SizeBytes approximates memory use: sum of len(key)+len(value).
// The DB flushes the memtable to an SSTable when this passes a threshold.
func (s *Skiplist) SizeBytes() int { return s.sizeBytes }

// Iter walks every entry in ascending key order (level 0 of the list).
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
