package wire

import "errors"

const (
	ClientIDHeader      = "X-Client-Id"
	SequenceHeader      = "X-Sequence"
	LeaderHeader        = "X-Leader-HTTP"
	ForwardedHeader     = "X-YAD-Forwarded"
	ConfigHeader        = "X-YAD-Config"
	TxnOutcomeHeader    = "X-YAD-Txn-Outcome"
	InternalTokenHeader = "X-YAD-Internal-Token"
	FetchShardPath      = "/internal/shards/fetch"
	DeleteShardPath     = "/internal/shards/delete"
)

var (
	ErrNotLeader   = errors.New("kvraft: not the leader")
	ErrTimeout     = errors.New("kvraft: timed out waiting for commit")
	ErrBadReadMode = errors.New("kvraft: read must be log, readindex, lease or follower")
)

// Status is the body of GET /status: this replica's view of itself and its group.
type Status struct {
	ID        int   `json:"id"`
	Term      int   `json:"term"`
	Leader    bool  `json:"leader"`
	LeaderID  int   `json:"leaderId"`
	Group     int   `json:"group"`
	ConfigNum int   `json:"configNum"`
	Shards    []int `json:"shards"`
	Protocol  int   `json:"protocol"`
	// Moving maps each shard in the middle of a move to its status (pulling, handoff, confirming).
	Moving      map[int]string `json:"moving,omitempty"`
	Frozen      int            `json:"frozen,omitempty"`
	Incarnation string         `json:"incarnation,omitempty"`
}
