package kvraft

import (
	"errors"
	"strconv"
	"testing"
)

func bookings() KeyRange {
	return PrefixRange([]byte(tagged + "booking/"))
}

func TestRangeMustStayInsideOneTag(t *testing.T) {
	tagEnd := []byte("{ward~")
	cases := []struct {
		name      string
		keyRange  KeyRange
		wantValid bool
	}{
		{"prefix", bookings(), true},
		{"whole tag", PrefixRange([]byte(tagged)), true},
		{"start to the end of the tag", KeyRange{Start: []byte(tagged + "a"), End: tagEnd}, true},
		{"no tag", KeyRange{Start: []byte("booking/"), End: []byte("booking0")}, false},
		{"tag not at the start", KeyRange{Start: []byte("x{ward}a"), End: []byte("x{ward}b")}, false},
		{"empty tag", KeyRange{Start: []byte("{}a"), End: []byte("{}b")}, false},
		{"unclosed tag", KeyRange{Start: []byte("{ward"), End: []byte("{warz")}, false},
		{"end past the tag", KeyRange{Start: []byte(tagged + "a"), End: []byte("{x}")}, false},
		{"end before start", KeyRange{Start: []byte(tagged + "b"), End: []byte(tagged + "a")}, false},
		{"empty range", KeyRange{Start: []byte(tagged + "a"), End: []byte(tagged + "a")}, false},
		{"no end", KeyRange{Start: []byte(tagged + "a")}, false},
	}
	for _, testCase := range cases {
		if got := testCase.keyRange.valid(); got != testCase.wantValid {
			t.Errorf("%s: valid = %v, want %v", testCase.name, got, testCase.wantValid)
		}
	}
	server := newStandaloneBareServer()
	snapshot := begin(t, server)
	command := Command{Operation: OperationCommit, Shard: taggedShard(), Snapshot: snapshot, Isolation: IsolationSerializable, ClientID: 7, Sequence: 1,
		Writes: []TxnWrite{{Key: []byte(tagged + "x"), Value: []byte("1")}}, ReadRanges: []KeyRange{{Start: []byte("booking/"), End: []byte("booking0")}}}
	if err := checkSingleShard(command); !errors.Is(err, ErrBadCommit) {
		t.Fatalf("a commit with an untagged range: %v, want ErrBadCommit", err)
	}
	command.ReadRanges = []KeyRange{PrefixRange([]byte("{elsewhere}booking/"))}
	if err := checkSingleShard(command); !errors.Is(err, ErrCrossShard) {
		t.Fatalf("a commit with a range of another shard: %v, want ErrCrossShard", err)
	}
}

func TestPrefixRangeEnd(t *testing.T) {
	keyRange := PrefixRange([]byte("{ward}a\xff"))
	if string(keyRange.End) != "{ward}b" {
		t.Fatalf("end = %q, want {ward}b", keyRange.End)
	}
	for _, key := range []string{"{ward}a\xff", "{ward}a\xff\x00", "{ward}a\xff\xff\xff"} {
		if !keyRange.contains([]byte(key)) {
			t.Errorf("%q not contained", key)
		}
	}
	for _, key := range []string{"{ward}a", "{ward}b", "{ward}a\xfe"} {
		if keyRange.contains([]byte(key)) {
			t.Errorf("%q contained", key)
		}
	}
}

func serializableBooking(snapshot uint64, who string) txnSpec {
	return txnSpec{snapshot: snapshot, isolation: IsolationSerializable, ranges: []KeyRange{bookings()}, writes: map[string]string{"booking/" + who: "room 1 at 12:00"}}
}

func TestInsertIntoAReadRangeAborts(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, tagged+"other", "x", 0, 0)
	alice, bob := begin(t, server), begin(t, server)
	if outcome := commit(t, server, serializableBooking(alice, "alice")); !outcome.Committed {
		t.Fatalf("alice = %+v", outcome)
	}
	if outcome := commit(t, server, serializableBooking(bob, "bob")); outcome.Committed || outcome.Reason != AbortReadRangeConflict {
		t.Fatalf("bob = %+v, want %s", outcome, AbortReadRangeConflict)
	}
}

func TestDeleteInsideAReadRangeAborts(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, tagged+"booking/carol", "x", 0, 0)
	snapshot := begin(t, server)
	server.applyCommand(Command{Operation: OperationDelete, Key: []byte(tagged + "booking/carol")})
	if outcome := commit(t, server, serializableBooking(snapshot, "dave")); outcome.Reason != AbortReadRangeConflict {
		t.Fatalf("commit after a delete inside its range = %+v, want %s", outcome, AbortReadRangeConflict)
	}
}

func TestWritesOutsideTheRangeCommit(t *testing.T) {
	server := newStandaloneBareServer()
	snapshot := begin(t, server)
	put(server, tagged+"booking", "just before the range", 0, 0)
	put(server, tagged+"booking0", "just after the range", 0, 0)
	put(server, "{elsewhere}booking/x", "another shard", 0, 0)
	if outcome := commit(t, server, serializableBooking(snapshot, "erin")); !outcome.Committed {
		t.Fatalf("commit = %+v, want committed: nothing was written inside its range", outcome)
	}
}

func TestSnapshotIsolationIgnoresRanges(t *testing.T) {
	server := newStandaloneBareServer()
	alice, bob := begin(t, server), begin(t, server)
	commit(t, server, serializableBooking(alice, "alice"))
	spec := serializableBooking(bob, "bob")
	spec.isolation = IsolationSnapshot
	if outcome := commit(t, server, spec); !outcome.Committed {
		t.Fatalf("bob under snapshot isolation = %+v, want committed (the phantom)", outcome)
	}
}

func TestSkipRangeValidationLetsThePhantomIn(t *testing.T) {
	server := newStandaloneBareServer()
	server.options.skipRangeValidation = true
	alice, bob := begin(t, server), begin(t, server)
	commit(t, server, serializableBooking(alice, "alice"))
	if outcome := commit(t, server, serializableBooking(bob, "bob")); !outcome.Committed {
		t.Fatalf("bob with range validation off = %+v, want committed (M8's point-only check)", outcome)
	}
}

func TestRangeValidationFailsClosedOnAFeedHole(t *testing.T) {
	server := newStandaloneBareServer()
	snapshot := begin(t, server)
	put(server, tagged+"unrelated", "1", 0, 0)
	put(server, tagged+"unrelated", "2", 0, 0)
	if err := server.store.Delete(feedKey(taggedShard(), snapshot+1)); err != nil {
		t.Fatal(err)
	}
	command := Command{Operation: OperationCommit, Shard: taggedShard(), Snapshot: snapshot, Isolation: IsolationSerializable, ClientID: 9, Sequence: 1,
		Writes: []TxnWrite{{Key: []byte(tagged + "booking/frank"), Value: []byte("x")}}, ReadRanges: []KeyRange{bookings()}}
	command.Key = routingKey(command)
	result := server.applyCommand(command)
	if !errors.Is(result.err, errFeedHole) {
		t.Fatalf("commit over a feed hole = %s, %v; want errFeedHole", result.value, result.err)
	}
}

func TestValidationTooLong(t *testing.T) {
	server := newStandaloneBareServer()
	snapshot := begin(t, server)
	for count := range maxRangeCheckEvents + 1 {
		put(server, tagged+"busy", string(rune('a'+count%26)), 0, 0)
	}
	if outcome := commit(t, server, serializableBooking(snapshot, "gina")); outcome.Reason != AbortValidationTooLong {
		t.Fatalf("commit = %+v, want %s", outcome, AbortValidationTooLong)
	}
	pointOnly := txnSpec{snapshot: snapshot, isolation: IsolationSerializable, reads: []string{"quiet"}, writes: map[string]string{"quiet2": "x"}}
	if outcome := commit(t, server, pointOnly); !outcome.Committed {
		t.Fatalf("a commit without ranges = %+v, want committed", outcome)
	}
}

func TestRangedCommitAfterTrimAndVacuum(t *testing.T) {
	server := newStandaloneBareServer()
	for count := range 6 {
		put(server, tagged+"booking/old", string(rune('a'+count)), 0, 0)
	}
	tooOld := uint64(2)
	snapshot := begin(t, server)
	put(server, tagged+"booking/new", "inserted after the snapshot", 0, 0)
	advanceWatermark(server, taggedShard(), snapshot)
	var floors [len(server.state.Txn)]uint64
	floors[taggedShard()] = snapshot
	server.applyCommand(Command{Operation: OperationTrimFeed, FeedFloors: floors})
	if server.state.Txn[taggedShard()].FeedFloor != snapshot {
		t.Fatalf("feed floor %d, want %d", server.state.Txn[taggedShard()].FeedFloor, snapshot)
	}
	if outcome := commit(t, server, serializableBooking(tooOld, "harry")); outcome.Reason != AbortSnapshotTooOld {
		t.Fatalf("ranged commit below the watermark = %+v, want %s", outcome, AbortSnapshotTooOld)
	}
	if outcome := commit(t, server, serializableBooking(snapshot, "ida")); outcome.Reason != AbortReadRangeConflict {
		t.Fatalf("ranged commit at the watermark = %+v, want %s", outcome, AbortReadRangeConflict)
	}
	if outcome := commit(t, server, serializableBooking(snapshot+1, "jo")); !outcome.Committed {
		t.Fatalf("ranged commit after the insert = %+v, want committed", outcome)
	}
}

func TestOversizedCommitsAreRefusedBeforeTheLogAndAtApply(t *testing.T) {
	base := func() Command {
		command := Command{Operation: OperationCommit, Shard: taggedShard(), Isolation: IsolationSerializable, ClientID: 11, Sequence: 1,
			Writes: []TxnWrite{{Key: []byte(tagged + "x"), Value: []byte("1")}}}
		command.Key = routingKey(command)
		return command
	}
	tooManyRanges := base()
	for range maxCommitRanges + 1 {
		tooManyRanges.ReadRanges = append(tooManyRanges.ReadRanges, bookings())
	}
	tooManyReads := base()
	for range maxCommitReads + 1 {
		tooManyReads.Reads = append(tooManyReads.Reads, []byte(tagged+"r"))
	}
	tooManyWrites := base()
	for count := range maxCommitWrites {
		tooManyWrites.Writes = append(tooManyWrites.Writes, TxnWrite{Key: []byte(tagged + "w" + strconv.Itoa(count)), Value: []byte("1")})
	}
	for name, command := range map[string]Command{"ranges": tooManyRanges, "reads": tooManyReads, "writes": tooManyWrites} {
		if err := checkSingleShard(command); !errors.Is(err, ErrBadCommit) {
			t.Errorf("too many %s: %v before the log, want ErrBadCommit", name, err)
		}
		server := newStandaloneBareServer()
		if result := server.applyCommand(command); !errors.Is(result.err, ErrBadCommit) || server.state.Txn[taggedShard()].Clock != 0 {
			t.Errorf("too many %s at apply: %v, clock %d; want ErrBadCommit and nothing written", name, result.err, server.state.Txn[taggedShard()].Clock)
		}
	}
	atTheCaps := base()
	atTheCaps.ReadRanges = tooManyRanges.ReadRanges[:maxCommitRanges]
	atTheCaps.Reads = tooManyReads.Reads[:maxCommitReads]
	if err := checkSingleShard(atTheCaps); err != nil {
		t.Fatalf("a commit at the caps: %v", err)
	}
}
