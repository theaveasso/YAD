package lsm

type sliceIterator struct {
	entries  []Entry
	position int
}

func newSliceIterator(entries ...Entry) *sliceIterator {
	return &sliceIterator{entries: entries, position: -1}
}

func (iterator *sliceIterator) Next() bool {
	iterator.position++
	return iterator.position < len(iterator.entries)
}
func (iterator *sliceIterator) Entry() Entry { return iterator.entries[iterator.position] }
func (iterator *sliceIterator) Err() error   { return nil }
func (iterator *sliceIterator) Close() error { return nil }

func deleteEntry(key string) Entry { return Entry{Key: []byte(key), Kind: KindDelete} }

func collect(iterator Iterator) ([]Entry, error) {
	var entries []Entry
	for iterator.Next() {
		entries = append(entries, iterator.Entry())
	}
	return entries, iterator.Err()
}
