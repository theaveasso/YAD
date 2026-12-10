package linearizability

import (
	"hash/fnv"
	"math"
	"slices"
	"sort"
	"time"
)

const UnknownReturn = math.MaxInt64

type Operation struct {
	ClientID int
	Input    any
	Output   any
	Call     int64
	Return   int64
}

type Model struct {
	Partition func(history []Operation) [][]Operation
	Init      func() any
	Step      func(state, input, output any) (ok bool, newState any)
	Equal     func(stateA, stateB any) bool
}

type Result int

const (
	Ok Result = iota
	Illegal
	Unknown
)

func (result Result) String() string {
	return [...]string{"ok", "illegal", "unknown (timed out)"}[result]
}

func Check(model Model, history []Operation, timeout time.Duration) Result {
	partitions := [][]Operation{history}
	if model.Partition != nil {
		partitions = model.Partition(history)
	}
	deadline := time.Now().Add(timeout)
	for _, partition := range partitions {
		if result := checkPartition(model, partition, deadline); result != Ok {
			return result
		}
	}
	return Ok
}

type event struct {
	operationID int
	isCall      bool
	time        int64
	match       *event
	previous    *event
	next        *event
}

func buildEventList(history []Operation) *event {
	var events []*event
	for operationID, operation := range history {
		call := &event{operationID: operationID, isCall: true, time: operation.Call}
		ret := &event{operationID: operationID, isCall: false, time: operation.Return}
		call.match = ret
		events = append(events, call, ret)
	}
	sort.SliceStable(events, func(first, second int) bool {
		if events[first].time != events[second].time {
			return events[first].time < events[second].time
		}
		return events[first].isCall && !events[second].isCall
	})
	sentinel := &event{}
	cursor := sentinel
	for _, current := range events {
		cursor.next = current
		current.previous = cursor
		cursor = current
	}
	return sentinel
}

func lift(call *event) {
	call.previous.next = call.next
	if call.next != nil {
		call.next.previous = call.previous
	}
	ret := call.match
	ret.previous.next = ret.next
	if ret.next != nil {
		ret.next.previous = ret.previous
	}
}

func unlift(call *event) {
	ret := call.match
	ret.previous.next = ret
	if ret.next != nil {
		ret.next.previous = ret
	}
	call.previous.next = call
	if call.next != nil {
		call.next.previous = call
	}
}

type bitset []uint64

func newBitset(size int) bitset { return make(bitset, (size+63)/64) }

func (bits bitset) set(position int)   { bits[position/64] |= 1 << (position % 64) }
func (bits bitset) clear(position int) { bits[position/64] &^= 1 << (position % 64) }

func (bits bitset) hash() uint64 {
	hasher := fnv.New64a()
	for _, word := range bits {
		var buffer [8]byte
		for shift := range 8 {
			buffer[shift] = byte(word >> (8 * shift))
		}
		hasher.Write(buffer[:])
	}
	return hasher.Sum64()
}

type cacheEntry struct {
	linearized bitset
	state      any
}

type frame struct {
	call  *event
	state any
}

func checkPartition(model Model, history []Operation, deadline time.Time) Result {
	sentinel := buildEventList(history)
	linearized := newBitset(len(history))
	cache := map[uint64][]cacheEntry{}
	var stack []frame
	state := model.Init()
	current := sentinel.next
	steps := 0

	alreadySeen := func(candidate bitset, candidateState any) bool {
		for _, seen := range cache[candidate.hash()] {
			if slices.Equal(seen.linearized, candidate) && model.Equal(seen.state, candidateState) {
				return true
			}
		}
		return false
	}

	for sentinel.next != nil {
		steps++
		if steps%10000 == 0 && time.Now().After(deadline) {
			return Unknown
		}
		if current == nil {
			return Illegal
		}
		if current.isCall {
			operation := history[current.operationID]
			ok, nextState := model.Step(state, operation.Input, operation.Output)
			if ok {
				candidate := slices.Clone(linearized)
				candidate.set(current.operationID)
				if !alreadySeen(candidate, nextState) {
					cache[candidate.hash()] = append(cache[candidate.hash()], cacheEntry{linearized: candidate, state: nextState})
					stack = append(stack, frame{call: current, state: state})
					state = nextState
					linearized.set(current.operationID)
					lift(current)
					current = sentinel.next
					continue
				}
			}
			current = current.next
			continue
		}
		if len(stack) == 0 {
			return Illegal
		}
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		state = top.state
		linearized.clear(top.call.operationID)
		unlift(top.call)
		current = top.call.next
	}
	return Ok
}
