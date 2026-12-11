package txnworkload

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
)

func (bank Bank) roomsPrefix() []byte {
	return []byte("{" + bank.Tag + "}room-")
}

func (bank Bank) slotPrefix(slot int) []byte {
	return append(bank.roomsPrefix(), []byte(strconv.Itoa(slot)+"/")...)
}

func (bank Bank) book(session Session, report *Report) {
	slot := rand.IntN(max(bank.Slots, 1))
	txn, err := session.Begin(bank.counter())
	if err != nil {
		return
	}
	bookings, err := txn.ScanPrefix(bank.slotPrefix(slot), 0)
	if err != nil {
		return
	}
	cancelling := len(bookings) > 0
	if cancelling {
		err = txn.Delete(bookings[0].Key)
	} else {
		err = txn.Put(append(bank.slotPrefix(slot), strconv.FormatUint(rand.Uint64(), 36)...), []byte("booked"))
	}
	if err != nil {
		return
	}
	committed, reason, err := txn.Finish()
	report.mu.Lock()
	defer report.mu.Unlock()
	report.recordCommit(committed, reason, err)
	switch {
	case err != nil || !committed:
	case cancelling:
		report.Cancellations++
	default:
		report.Bookings++
	}
}

func (bank Bank) doubleBookedSlots(txn Txn) ([]string, error) {
	bookings, err := txn.ScanPrefix(bank.roomsPrefix(), 0)
	if err != nil {
		return nil, err
	}
	perSlot := map[string]int{}
	var slots []string
	for _, booking := range bookings {
		slot, _, _ := strings.Cut(strings.TrimPrefix(string(booking.Key), string(bank.roomsPrefix())), "/")
		perSlot[slot]++
		if perSlot[slot] == 2 {
			slots = append(slots, fmt.Sprintf("slot %s booked more than once", slot))
		}
	}
	return slots, nil
}
