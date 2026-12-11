package txnworkload

import (
	"fmt"
)

// PhantomResult is one run of the meeting-room scenario.
type PhantomResult struct {
	Serializable   bool
	Steps          []string
	AliceCommitted bool
	BobCommitted   bool
	BobAbortReason string
	Bookings       int
}

// RuleHeld says whether room 1 at 12:00 is booked at most once.
func (result PhantomResult) RuleHeld() bool {
	return result.Bookings <= 1
}

func slotPrefix(tag string) []byte {
	return []byte("{" + tag + "}room-1/12:00/")
}

// RunPhantom lets alice and bob each check that room 1 is free at 12:00 (a scan that finds nothing) and book it.
func RunPhantom(begin BeginWith, tag string, serializable bool) (PhantomResult, error) {
	result := PhantomResult{Serializable: serializable}
	step := func(format string, arguments ...any) {
		result.Steps = append(result.Steps, fmt.Sprintf(format, arguments...))
	}
	people := []string{"alice", "bob"}
	txns := make([]Txn, len(people))
	for index := range people {
		txn, err := begin(slotPrefix(tag), serializable)
		if err != nil {
			return result, err
		}
		txns[index] = txn
	}
	for index, person := range people {
		bookings, err := txns[index].ScanPrefix(slotPrefix(tag), 0)
		if err != nil {
			return result, err
		}
		step("%s: begin, finds %d bookings for room 1 at 12:00, so books it", person, len(bookings))
		if err := txns[index].Put(append(slotPrefix(tag), person...), []byte(person)); err != nil {
			return result, err
		}
	}
	var err error
	if result.AliceCommitted, _, err = finish(txns[0]); err != nil {
		return result, err
	}
	step("alice: commit -> %s", outcomeText(result.AliceCommitted, ""))
	if result.BobCommitted, result.BobAbortReason, err = finish(txns[1]); err != nil {
		return result, err
	}
	step("bob: commit -> %s", outcomeText(result.BobCommitted, result.BobAbortReason))

	after, err := begin(slotPrefix(tag), false)
	if err != nil {
		return result, err
	}
	bookings, err := after.ScanPrefix(slotPrefix(tag), 0)
	if err != nil {
		return result, err
	}
	result.Bookings = len(bookings)
	verdict := "the rule \"one booking per room and hour\" held"
	if !result.RuleHeld() {
		verdict = "PHANTOM: the room is double-booked, although each transaction checked it was free"
	}
	step("afterwards: %d bookings; %s", result.Bookings, verdict)
	return result, nil
}
