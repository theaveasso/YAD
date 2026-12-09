package lsm

import (
	"errors"
	"testing"
)

func mergeAll(t *testing.T, sources ...Iterator) []Entry {
	t.Helper()
	merged, err := collect(NewMergeIterator(sources))
	if err != nil {
		t.Fatalf("merge error: %v", err)
	}
	return merged
}

func TestMergeOrder(t *testing.T) {
	got := mergeAll(t,
		newSliceIterator(putEntry("b", "1"), putEntry("e", "1")),
		newSliceIterator(putEntry("a", "2"), putEntry("d", "2")),
		newSliceIterator(putEntry("c", "3"), putEntry("f", "3")),
	)
	assertSameEntries(t, got, []Entry{
		putEntry("a", "2"), putEntry("b", "1"), putEntry("c", "3"),
		putEntry("d", "2"), putEntry("e", "1"), putEntry("f", "3"),
	})
}

func TestMergeNewestWins(t *testing.T) {
	got := mergeAll(t,
		newSliceIterator(putEntry("a", "new")),
		newSliceIterator(putEntry("a", "mid"), putEntry("b", "only")),
		newSliceIterator(putEntry("a", "old")),
	)
	assertSameEntries(t, got, []Entry{putEntry("a", "new"), putEntry("b", "only")})
}

func TestMergeKeepsTombstone(t *testing.T) {
	got := mergeAll(t,
		newSliceIterator(deleteEntry("a")),
		newSliceIterator(putEntry("a", "old")),
	)
	assertSameEntries(t, got, []Entry{deleteEntry("a")})
}

func TestMergeEmpty(t *testing.T) {
	if got := mergeAll(t); len(got) != 0 {
		t.Fatalf("no sources yielded %d entries", len(got))
	}
	if got := mergeAll(t, newSliceIterator(), newSliceIterator()); len(got) != 0 {
		t.Fatalf("empty sources yielded %d entries", len(got))
	}
}

type failingIterator struct{ err error }

func (iterator *failingIterator) Next() bool   { return false }
func (iterator *failingIterator) Entry() Entry { return Entry{} }
func (iterator *failingIterator) Err() error   { return iterator.err }
func (iterator *failingIterator) Close() error { return nil }

func TestMergeReportsSourceError(t *testing.T) {
	diskError := errors.New("disk on fire")
	merger := NewMergeIterator([]Iterator{
		newSliceIterator(putEntry("a", "1")),
		&failingIterator{err: diskError},
	})
	for merger.Next() {
	}
	if !errors.Is(merger.Err(), diskError) {
		t.Fatalf("Err() = %v, want the source's error", merger.Err())
	}
}
