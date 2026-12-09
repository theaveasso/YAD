// Package lsm is YAD's log-structured merge-tree storage engine (DDIA Ch 3).
//
// Write path: WAL (durability) → memtable (sorted, in memory) → SSTable (sorted, on disk).
// Read path:  memtable → SSTables, newest first. First hit wins.
package lsm

// Kind says whether an Entry sets a value or deletes the key.
type Kind uint8

const (
	KindPut    Kind = 1
	KindDelete Kind = 2 // a tombstone: "this key is deleted as of now"
)

// Entry is one key's latest state in a memtable, WAL or SSTable.
type Entry struct {
	Key   []byte
	Value []byte // empty for KindDelete
	Kind  Kind
}

// Iterator walks entries in ascending key order.
//
//	for iterator.Next() { use(iterator.Entry()) }
//	if err := iterator.Err(); err != nil { ... }
type Iterator interface {
	Next() bool   // advance; false when exhausted or on error
	Entry() Entry // the current entry; valid after Next returned true
	Err() error   // the error that stopped iteration, if any
	Close() error
}
