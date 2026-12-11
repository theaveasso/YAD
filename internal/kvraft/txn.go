package kvraft

// Isolation is how strictly a transaction's commit is checked.
type Isolation string

const (
	IsolationSnapshot     Isolation = "snapshot"
	IsolationSerializable Isolation = "serializable"
)

// TxnWrite is one buffered write of a transaction; Delete writes a tombstone.
type TxnWrite struct {
	Key    []byte
	Value  []byte
	Delete bool
}

// CommitOutcome is what a commit did; Reason says why it aborted.
type CommitOutcome struct {
	Sequence  uint64 `json:"-"`
	Committed bool   `json:"committed"`
	CommitTs  uint64 `json:"commitTs,omitempty"`
	Reason    string `json:"reason,omitempty"`
}
