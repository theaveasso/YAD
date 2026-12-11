package kvraft

import (
	"errors"
	"net/http/httptest"
	"testing"
)

func scanAt(server *Server, keyRange KeyRange, snapshot uint64, limit int) (SnapshotPage, error) {
	return server.snapshotScan(Command{Operation: OperationTxnScan, Shard: taggedShard(), Snapshot: snapshot, Key: keyRange.Start, End: keyRange.End, Limit: limit})
}

func pageKeys(page SnapshotPage) []string {
	keys := []string{}
	for _, pair := range page.Pairs {
		keys = append(keys, pair.Key+"="+pair.Value)
	}
	return keys
}

func TestSnapshotScanSeesTheSnapshot(t *testing.T) {
	server := newStandaloneBareServer()
	put(server, tagged+"booking/a", "1", 0, 0)
	put(server, tagged+"booking/b", "2", 0, 0)
	put(server, tagged+"booking/c", "3", 0, 0)
	put(server, tagged+"bookingz", "outside", 0, 0)
	snapshot := begin(t, server)
	put(server, tagged+"booking/a", "changed later", 0, 0)
	server.applyCommand(Command{Operation: OperationDelete, Key: []byte(tagged + "booking/b")})
	put(server, tagged+"booking/d", "inserted later", 0, 0)

	page, err := scanAt(server, bookings(), snapshot, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := pageKeys(page); len(got) != 3 || got[0] != tagged+"booking/a=1" || got[1] != tagged+"booking/b=2" || got[2] != tagged+"booking/c=3" || page.More {
		t.Fatalf("scan at the snapshot = %v (more %v), want a=1 b=2 c=3", got, page.More)
	}
	page, _ = scanAt(server, bookings(), server.state.Txn[taggedShard()].Clock, 0)
	if got := pageKeys(page); len(got) != 3 || got[0] != tagged+"booking/a=changed later" || got[1] != tagged+"booking/c=3" || got[2] != tagged+"booking/d=inserted later" {
		t.Fatalf("scan now = %v, want a, c, d (b deleted)", got)
	}
	page, _ = scanAt(server, bookings(), snapshot, 2)
	if got := pageKeys(page); len(got) != 2 || !page.More || got[1] != tagged+"booking/b=2" {
		t.Fatalf("scan with limit 2 = %v (more %v), want a, b and more", got, page.More)
	}
	if _, err := scanAt(server, bookings(), server.state.Txn[taggedShard()].Clock+1, 0); !errors.Is(err, ErrSnapshotAhead) {
		t.Fatalf("scan ahead of the clock: %v", err)
	}
	if _, err := scanAt(server, KeyRange{Start: []byte("booking/"), End: []byte("booking0")}, snapshot, 0); !errors.Is(err, ErrBadRange) {
		t.Fatalf("untagged scan: %v, want ErrBadRange", err)
	}
	if _, err := scanAt(server, PrefixRange([]byte("{elsewhere}")), snapshot, 0); !errors.Is(err, ErrCrossShard) {
		t.Fatalf("scan of another shard: %v, want ErrCrossShard", err)
	}
}

func TestScanRequestParsing(t *testing.T) {
	request := httptest.NewRequest("GET", "/txn/scan?shard=3&snapshot=9&start=%7Bw%7Da%00&end=%7Bw%7Db&limit=5", nil)
	command, err := commandFromRequest(request, OperationTxnScan, nil)
	if err != nil {
		t.Fatal(err)
	}
	if command.Shard != 3 || command.Snapshot != 9 || string(command.Key) != "{w}a\x00" || string(command.End) != "{w}b" || command.Limit != 5 {
		t.Fatalf("parsed %+v", command)
	}
	for _, query := range []string{"shard=x&snapshot=1&start=a&end=b", "shard=1&snapshot=1&start=a&end=b&limit=x", "shard=99&snapshot=1&start=a&end=b", "shard=-1&snapshot=1&start=a&end=b"} {
		if _, err := commandFromRequest(httptest.NewRequest("GET", "/txn/scan?"+query, nil), OperationTxnScan, nil); err == nil {
			t.Errorf("%s parsed without an error", query)
		}
	}
}
