package linearizability

import (
	"math/rand/v2"
	"testing"
	"time"
)

func put(key, value string, call, ret int64) Operation {
	return Operation{Input: KVInput{Operation: "put", Key: key, Value: value}, Output: KVOutput{}, Call: call, Return: ret}
}

func deleteKey(key string, call, ret int64) Operation {
	return Operation{Input: KVInput{Operation: "delete", Key: key}, Output: KVOutput{}, Call: call, Return: ret}
}

func get(key, value string, found bool, call, ret int64) Operation {
	return Operation{Input: KVInput{Operation: "get", Key: key}, Output: KVOutput{Value: value, Found: found}, Call: call, Return: ret}
}

func expect(t *testing.T, want Result, history ...Operation) {
	t.Helper()
	if got := Check(KVModel, history, 5*time.Second); got != want {
		t.Fatalf("Check = %v, want %v", got, want)
	}
}

func TestCheckSequentialOk(t *testing.T) {
	expect(t, Ok,
		get("x", "", false, 0, 1),
		put("x", "1", 2, 3),
		get("x", "1", true, 4, 5),
		deleteKey("x", 6, 7),
		get("x", "", false, 8, 9),
	)
}

func TestCheckConcurrentOk(t *testing.T) {
	expect(t, Ok, put("x", "1", 0, 100), get("x", "", false, 10, 20))
	expect(t, Ok, put("x", "1", 0, 100), get("x", "1", true, 10, 20))
	expect(t, Ok, put("x", "1", 0, 100), get("x", "1", true, 10, 20), get("x", "1", true, 30, 40))
}

func TestCheckStaleReadIllegal(t *testing.T) {
	expect(t, Illegal, put("x", "1", 0, 10), get("x", "", false, 20, 30))
}

func TestCheckLostWriteIllegal(t *testing.T) {
	expect(t, Illegal, put("x", "1", 0, 10), put("x", "2", 20, 30), get("x", "1", true, 40, 50))
}

func TestCheckReadOfNeverWrittenValueIllegal(t *testing.T) {
	expect(t, Illegal, put("x", "1", 0, 10), get("x", "9", true, 20, 30))
}

func TestCheckValueCannotGoBackwards(t *testing.T) {
	expect(t, Illegal, put("x", "1", 0, 100), get("x", "1", true, 10, 20), get("x", "", false, 30, 40))
}

func TestCheckDeletedThenFoundIllegal(t *testing.T) {
	expect(t, Illegal, put("x", "1", 0, 10), deleteKey("x", 20, 30), get("x", "1", true, 40, 50))
}

func TestCheckUnknownPutMayOrMayNotHappen(t *testing.T) {
	expect(t, Ok, put("x", "1", 0, UnknownReturn), get("x", "", false, 10, 20))
	expect(t, Ok, put("x", "1", 0, UnknownReturn), get("x", "", false, 10, 20), get("x", "1", true, 30, 40))
	expect(t, Illegal, put("x", "1", 0, UnknownReturn), get("x", "1", true, 10, 20), get("x", "", false, 30, 40))
}

func TestCheckKeysAreIndependent(t *testing.T) {
	expect(t, Ok, put("x", "1", 0, 10), get("y", "", false, 20, 30), get("x", "1", true, 40, 50))
}

func linearizableHistory(clients, operationsPerClient, keys int, random *rand.Rand) []Operation {
	values := map[string]kvState{}
	var history []Operation
	var clock int64
	for range clients * operationsPerClient {
		clock += 10
		key := string(rune('a' + random.IntN(keys)))
		call := clock - random.Int64N(30)
		ret := clock + random.Int64N(30)
		switch random.IntN(3) {
		case 0:
			value := string(rune('A' + random.IntN(26)))
			values[key] = kvState{Value: value, Found: true}
			history = append(history, put(key, value, call, ret))
		case 1:
			values[key] = kvState{}
			history = append(history, deleteKey(key, call, ret))
		default:
			current := values[key]
			history = append(history, get(key, current.Value, current.Found, call, ret))
		}
	}
	random.Shuffle(len(history), func(first, second int) { history[first], history[second] = history[second], history[first] })
	return history
}

func TestCheckLargeHistoryFast(t *testing.T) {
	history := linearizableHistory(5, 200, 10, rand.New(rand.NewPCG(1, 2)))
	started := time.Now()
	if result := Check(KVModel, history, 10*time.Second); result != Ok {
		t.Fatalf("Check = %v on a history built to be linearizable", result)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("1000 operations took %v, want under 2s", elapsed)
	}
}

func TestCheckLargeHistoryWithOneStaleRead(t *testing.T) {
	history := linearizableHistory(5, 200, 10, rand.New(rand.NewPCG(3, 4)))
	history = append(history,
		put("z", "fresh", 1_000_000, 1_000_010),
		get("z", "", false, 1_000_020, 1_000_030),
	)
	if result := Check(KVModel, history, 10*time.Second); result != Illegal {
		t.Fatalf("Check = %v, want illegal: one stale read hidden in 1000 good operations", result)
	}
}
