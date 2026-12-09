package lsm

import (
	"bytes"
	"container/heap"
	"errors"
)

// A merge iterator combines several sorted iterators into one sorted stream.
// It powers Scan (memtable + every SSTable) and compaction (many tables → one).
//
//	source 0 (newest): a=3        c=9
//	source 1:          a=1   b=2
//	source 2 (oldest):            c=1   d=4
//	merged:            a=3   b=2  c=9   d=4      ← one entry per key, newest wins
//
// A min-heap holds the current entry of each source, ordered by key, and for
// equal keys by source index (lower index = newer = comes out first).

// heapItem is one source's current entry.
type heapItem struct {
	entry       Entry
	sourceIndex int
}

// mergeHeap implements heap.Interface (container/heap does the sifting).
type mergeHeap []heapItem

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(left, right int) bool {
	if comparison := bytes.Compare(h[left].entry.Key, h[right].entry.Key); comparison != 0 {
		return comparison < 0
	}
	return h[left].sourceIndex < h[right].sourceIndex // same key: newer first
}
func (h mergeHeap) Swap(left, right int) { h[left], h[right] = h[right], h[left] }
func (h *mergeHeap) Push(item any)        { *h = append(*h, item.(heapItem)) }
func (h *mergeHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}

type mergeIterator struct {
	sources []Iterator
	items   mergeHeap
	current Entry
	err     error
}

// NewMergeIterator merges sources. sources[0] is the NEWEST. For keys that
// appear in several sources, only the newest source's entry is emitted
// (tombstones included — the caller decides what a delete means).
//
// TODO(you) — Task 9, Step 3:
//  1. Build merger := &mergeIterator{sources: sources}.
//  2. For every sourceIndex, call merger.advance(sourceIndex) — it pushes
//     that source's first entry onto the heap (if it has one).
//  3. heap.Init(&merger.items) is NOT needed if you only use advance (it uses
//     heap.Push, which keeps the heap valid). Return merger.
func NewMergeIterator(sources []Iterator) Iterator {
	return &mergeIterator{sources: sources}
}

// advance moves source sourceIndex forward and pushes its next entry onto
// the heap. A source that is exhausted is simply not pushed again; a source
// that failed records its error.
func (merger *mergeIterator) advance(sourceIndex int) {
	source := merger.sources[sourceIndex]
	if source.Next() {
		heap.Push(&merger.items, heapItem{entry: source.Entry(), sourceIndex: sourceIndex})
		return
	}
	if err := source.Err(); err != nil && merger.err == nil {
		merger.err = err
	}
}

// Next moves to the next key.
//
// TODO(you) — Task 9, Step 3:
//  1. If merger.err != nil or the heap is empty → return false.
//  2. smallest := heap.Pop(&merger.items).(heapItem)
//     merger.current = smallest.entry; merger.advance(smallest.sourceIndex)
//  3. Skip older copies of the same key: while the heap is not empty and
//     merger.items[0].entry.Key equals merger.current.Key → pop it and
//     advance its source.  (merger.items[0] is the heap's smallest item.)
//  4. If merger.err != nil (a source failed while advancing) → return false.
//     Otherwise return true.
func (merger *mergeIterator) Next() bool {
	return false
}

func (merger *mergeIterator) Entry() Entry { return merger.current }
func (merger *mergeIterator) Err() error   { return merger.err }

// Close closes every source.
func (merger *mergeIterator) Close() error {
	var closeErrors []error
	for _, source := range merger.sources {
		closeErrors = append(closeErrors, source.Close())
	}
	return errors.Join(closeErrors...)
}
