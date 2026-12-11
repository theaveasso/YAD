package kvraft

import (
	"testing"
)

func readOnlyAnomaly(t *testing.T, isolation Isolation) (reportedReceipts, receiptsAfterward int, receipt CommitOutcome) {
	t.Helper()
	server := newStandaloneBareServer()
	put(server, tagged+"batch", "1", 0, 0)
	batchOne := PrefixRange([]byte(tagged + "receipt/1/"))

	receiptSnapshot := begin(t, server)
	if batch, _ := readAt(server, "batch", receiptSnapshot); batch != "1" {
		t.Fatalf("receipt sees batch %q", batch)
	}

	closeSnapshot := begin(t, server)
	closing := commit(t, server, txnSpec{snapshot: closeSnapshot, isolation: isolation, reads: []string{"batch"}, writes: map[string]string{"batch": "2"}})
	if !closing.Committed {
		t.Fatalf("closing the batch = %+v", closing)
	}

	reportSnapshot := begin(t, server)
	if batch, _ := readAt(server, "batch", reportSnapshot); batch != "2" {
		t.Fatalf("report sees batch %q, want 2", batch)
	}
	report, err := scanAt(server, batchOne, reportSnapshot, 0)
	if err != nil {
		t.Fatal(err)
	}

	receipt = commit(t, server, txnSpec{snapshot: receiptSnapshot, isolation: isolation, reads: []string{"batch"}, writes: map[string]string{"receipt/1/coffee": "3.50"}})
	after, _ := scanAt(server, batchOne, server.state.Txn[taggedShard()].Clock, 0)
	return len(report.Pairs), len(after.Pairs), receipt
}

func TestReadOnlyAnomaly(t *testing.T) {
	reported, afterward, receipt := readOnlyAnomaly(t, IsolationSnapshot)
	if !receipt.Committed || reported != 0 || afterward != 1 {
		t.Fatalf("snapshot isolation: report saw %d receipts of the closed batch 1, %d afterwards, receipt %+v; want the anomaly (0, then 1)", reported, afterward, receipt)
	}
	t.Logf("snapshot isolation: the read-only report saw batch 1 closed with %d receipts, and afterwards it has %d", reported, afterward)

	reported, afterward, receipt = readOnlyAnomaly(t, IsolationSerializable)
	if receipt.Committed || receipt.Reason != AbortReadConflict || reported != afterward {
		t.Fatalf("serializable: report %d, afterwards %d, receipt %+v; want the receipt aborted with %s", reported, afterward, receipt, AbortReadConflict)
	}
}
