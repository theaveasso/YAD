package kvraft

import "testing"

func TestSnapshotDue(t *testing.T) {
	cases := []struct {
		name              string
		stateSize         int
		sizeAfterSnapshot int
		limit             int
		want              bool
	}{
		{"snapshots off", 5000, 0, 0, false},
		{"below the limit", 900, 0, 1000, false},
		{"first time over the limit", 1000, 0, 1000, true},
		{"a long unapplied tail, nothing new since the last snapshot", 3000, 3000, 1000, false},
		{"tail grew by less than half the limit", 3400, 3000, 1000, false},
		{"tail grew by half the limit", 3500, 3000, 1000, true},
		{"normal case: snapshot left a small log, it grew past the limit", 1000, 100, 1000, true},
	}
	for _, testCase := range cases {
		if got := snapshotDue(testCase.stateSize, testCase.sizeAfterSnapshot, testCase.limit); got != testCase.want {
			t.Errorf("%s: snapshotDue(%d, %d, %d) = %v, want %v", testCase.name, testCase.stateSize, testCase.sizeAfterSnapshot, testCase.limit, got, testCase.want)
		}
	}
}
