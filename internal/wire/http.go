package wire

import "errors"

const (
	ClientIDHeader = "X-Client-Id"
	SequenceHeader = "X-Sequence"
	LeaderHeader   = "X-Leader-HTTP"
)

var (
	ErrNotLeader   = errors.New("kvraft: not the leader")
	ErrTimeout     = errors.New("kvraft: timed out waiting for commit")
	ErrBadReadMode = errors.New("kvraft: read must be log, readindex, lease or follower")
)
