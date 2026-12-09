package lsm

import (
	"bytes"
	"container/heap"
	"errors"
)

type heapItem struct {
	entry       Entry
	sourceIndex int
}

type mergeHeap []heapItem

func (h mergeHeap) Len() int { return len(h) }

func (h mergeHeap) Less(left, right int) bool {
	if comparison := bytes.Compare(h[left].entry.Key, h[right].entry.Key); comparison != 0 {
		return comparison < 0
	}
	return h[left].sourceIndex < h[right].sourceIndex
}

func (h mergeHeap) Swap(left, right int) { h[left], h[right] = h[right], h[left] }

func (h *mergeHeap) Push(item any) { *h = append(*h, item.(heapItem)) }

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

func NewMergeIterator(sources []Iterator) Iterator {
	merger := &mergeIterator{sources: sources}
	for sourceIndex := range sources {
		merger.advance(sourceIndex)
	}
	return merger
}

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

func (merger *mergeIterator) Next() bool {
	if merger.err != nil || len(merger.items) == 0 {
		return false
	}

	smallest := heap.Pop(&merger.items).(heapItem)
	merger.current = smallest.entry
	merger.advance(smallest.sourceIndex)

	for len(merger.items) > 0 && bytes.Equal(merger.items[0].entry.Key, merger.current.Key) {
		older := heap.Pop(&merger.items).(heapItem)
		merger.advance(older.sourceIndex)
	}
	return merger.err == nil
}

func (merger *mergeIterator) Entry() Entry { return merger.current }

func (merger *mergeIterator) Err() error { return merger.err }

func (merger *mergeIterator) Close() error {
	var closeErrors []error
	for _, source := range merger.sources {
		closeErrors = append(closeErrors, source.Close())
	}
	return errors.Join(closeErrors...)
}
