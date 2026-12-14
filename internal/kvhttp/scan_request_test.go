package kvhttp

import (
	"net/http/httptest"
	"testing"

	"github.com/theaveasso/YAD/internal/kvraft"
)

func TestScanRequestParsing(t *testing.T) {
	request := httptest.NewRequest("GET", "/txn/scan?shard=3&snapshot=9&start=%7Bw%7Da%00&end=%7Bw%7Db&limit=5", nil)
	command, err := commandFromRequest(request, kvraft.OperationTxnScan, nil)
	if err != nil {
		t.Fatal(err)
	}
	if command.Shard != 3 || command.Snapshot != 9 || string(command.Key) != "{w}a\x00" || string(command.End) != "{w}b" || command.Limit != 5 {
		t.Fatalf("parsed %+v", command)
	}
	for _, query := range []string{"shard=x&snapshot=1&start=a&end=b", "shard=1&snapshot=1&start=a&end=b&limit=x", "shard=99&snapshot=1&start=a&end=b", "shard=-1&snapshot=1&start=a&end=b"} {
		if _, err := commandFromRequest(httptest.NewRequest("GET", "/txn/scan?"+query, nil), kvraft.OperationTxnScan, nil); err == nil {
			t.Errorf("%s parsed without an error", query)
		}
	}
}
