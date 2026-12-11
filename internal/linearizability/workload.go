package linearizability

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
)

// KVClient is anything that can get, put and delete keys: an in-process clerk or a client of the real cluster.
type KVClient interface {
	Get(key []byte) ([]byte, error)
	Put(key, value []byte) error
	Delete(key []byte) error
}

type KVWorkload struct {
	Keys      int
	KeyPrefix string
	Pause     time.Duration
}

// RunKVWorkload sends random puts, deletes and gets until ctx ends and records each one.
func RunKVWorkload(ctx context.Context, clientNumber int, client KVClient, workload KVWorkload, recorder *Recorder) {
	for operationNumber := 0; ctx.Err() == nil; operationNumber++ {
		key := fmt.Sprintf("%skey%d", workload.KeyPrefix, rand.IntN(workload.Keys))
		operation := Operation{ClientID: clientNumber, Call: recorder.Now()}
		switch roll := rand.IntN(10); {
		case roll < 4:
			value := fmt.Sprintf("client%d-%d", clientNumber, operationNumber)
			operation.Input = KVInput{Operation: "put", Key: key, Value: value}
			operation.Return = writeReturn(recorder, client.Put([]byte(key), []byte(value)))
			recorder.Add(operation)
		case roll < 5:
			operation.Input = KVInput{Operation: "delete", Key: key}
			operation.Return = writeReturn(recorder, client.Delete([]byte(key)))
			recorder.Add(operation)
		default:
			operation.Input = KVInput{Operation: "get", Key: key}
			value, err := client.Get([]byte(key))
			if err == nil || errors.Is(err, kv.ErrNotFound) {
				operation.Output = KVOutput{Value: string(value), Found: err == nil}
				operation.Return = recorder.Now()
				recorder.Add(operation)
			}
		}
		if workload.Pause > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(workload.Pause):
			}
		}
	}
}

func writeReturn(recorder *Recorder, err error) int64 {
	if err != nil {
		return UnknownReturn
	}
	return recorder.Now()
}
