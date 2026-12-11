//go:build e2e

package e2e

import "testing"

func TestInjectedPartitionsCountsOnlyAppliedPartitions(t *testing.T) {
	list := []byte(`{"items": [
		{"spec": {"action": "partition"}, "status": {"experiment": {"containerRecords": [
			{"events": [{"operation": "Apply", "type": "Succeeded"}, {"operation": "Recover", "type": "Succeeded"}]}]}}},
		{"spec": {"action": "delay"}, "status": {"experiment": {"containerRecords": [
			{"events": [{"operation": "Apply", "type": "Succeeded"}]}]}}},
		{"spec": {"action": "partition"}, "status": {"experiment": {"containerRecords": [
			{"events": [{"operation": "Apply", "type": "Failed"}]}]}}},
		{"spec": {"action": "partition"}, "status": {}}
	]}`)
	count, err := injectedPartitions(list)
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("injectedPartitions = %d, want 1 (only the partition whose Apply succeeded)", count)
	}
}
