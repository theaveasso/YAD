package txnworkload

import (
	"fmt"
)

// BeginWith starts a transaction in key's shard, serializable or snapshot isolation.
type BeginWith func(key []byte, serializable bool) (Txn, error)

// WriteSkewResult is one run of the two-doctors scenario.
type WriteSkewResult struct {
	Serializable    bool
	Steps           []string
	AliceCommitted  bool
	BobCommitted    bool
	BobAbortReason  string
	OnCallAfterward int
}

// RuleHeld says whether at least one doctor is still on call.
func (result WriteSkewResult) RuleHeld() bool {
	return result.OnCallAfterward >= 1
}

func doctorKey(tag, doctor string) []byte {
	return []byte("{" + tag + "}" + doctor)
}

func countOnCall(txn Txn, tag string) (int, error) {
	count := 0
	for _, doctor := range []string{"alice", "bob"} {
		value, err := txn.Get(doctorKey(tag, doctor))
		if err != nil {
			return 0, err
		}
		if string(value) == "on" {
			count++
		}
	}
	return count, nil
}

func finish(txn Txn) (bool, string, error) {
	committed, reason, err := txn.Finish()
	if err == nil && !committed && reason == "" {
		reason = "unknown"
	}
	return committed, reason, err
}

// RunWriteSkew puts alice and bob on call, then both check "two on call" at their snapshots and take themselves off.
func RunWriteSkew(begin BeginWith, tag string, serializable bool) (WriteSkewResult, error) {
	result := WriteSkewResult{Serializable: serializable}
	step := func(format string, arguments ...any) {
		result.Steps = append(result.Steps, fmt.Sprintf(format, arguments...))
	}
	setup, err := begin(doctorKey(tag, "alice"), false)
	if err != nil {
		return result, err
	}
	setup.Put(doctorKey(tag, "alice"), []byte("on"))
	setup.Put(doctorKey(tag, "bob"), []byte("on"))
	if committed, reason, err := finish(setup); err != nil || !committed {
		return result, fmt.Errorf("setup: committed %v, %s, %v", committed, reason, err)
	}
	step("setup: alice and bob are both on call")

	alice, err := begin(doctorKey(tag, "alice"), serializable)
	if err != nil {
		return result, err
	}
	bob, err := begin(doctorKey(tag, "bob"), serializable)
	if err != nil {
		return result, err
	}
	for _, doctor := range []struct {
		name string
		txn  Txn
	}{{"alice", alice}, {"bob", bob}} {
		onCall, err := countOnCall(doctor.txn, tag)
		if err != nil {
			return result, err
		}
		step("%s: begin, sees %d on call, so they go off call", doctor.name, onCall)
		doctor.txn.Put(doctorKey(tag, doctor.name), []byte("off"))
	}
	if result.AliceCommitted, _, err = finish(alice); err != nil {
		return result, err
	}
	step("alice: commit -> %s", outcomeText(result.AliceCommitted, ""))
	if result.BobCommitted, result.BobAbortReason, err = finish(bob); err != nil {
		return result, err
	}
	step("bob: commit -> %s", outcomeText(result.BobCommitted, result.BobAbortReason))

	after, err := begin(doctorKey(tag, "alice"), false)
	if err != nil {
		return result, err
	}
	if result.OnCallAfterward, err = countOnCall(after, tag); err != nil {
		return result, err
	}
	verdict := "the rule \"at least one doctor on call\" held"
	if !result.RuleHeld() {
		verdict = "WRITE SKEW: nobody is on call, although each transaction checked the rule"
	}
	step("afterwards: %d on call; %s", result.OnCallAfterward, verdict)
	return result, nil
}

func outcomeText(committed bool, reason string) string {
	if committed {
		return "committed"
	}
	return "aborted (" + reason + ")"
}
