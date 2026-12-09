package lsm

type Kind uint8

const (
	KindPut    Kind = 1
	KindDelete Kind = 2
)

type Entry struct {
	Key   []byte
	Value []byte
	Kind  Kind
}

type Iterator interface {
	Next() bool
	Entry() Entry
	Err() error
	Close() error
}
