package linearizability

import (
	"sync"
	"time"
)

// Recorder collects operations from many concurrent clients on one clock.
type Recorder struct {
	started time.Time

	mu         sync.Mutex
	operations []Operation
}

func NewRecorder() *Recorder {
	return &Recorder{started: time.Now()}
}

func (recorder *Recorder) Now() int64 {
	return time.Since(recorder.started).Nanoseconds()
}

func (recorder *Recorder) Add(operation Operation) {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	recorder.operations = append(recorder.operations, operation)
}

func (recorder *Recorder) History() []Operation {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	return append([]Operation(nil), recorder.operations...)
}
