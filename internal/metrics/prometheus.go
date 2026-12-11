package metrics

import (
	"fmt"
	"io"
	"slices"
	"sync"
	"time"
)

type LatencyHistogram struct {
	mu           sync.Mutex
	bounds       []float64
	bucketCounts []uint64
	sumSeconds   float64
	count        uint64
}

func NewLatencyHistogram(boundsSeconds ...float64) *LatencyHistogram {
	return &LatencyHistogram{bounds: boundsSeconds, bucketCounts: make([]uint64, len(boundsSeconds))}
}

func (histogram *LatencyHistogram) Observe(duration time.Duration) {
	histogram.mu.Lock()
	defer histogram.mu.Unlock()

	seconds := duration.Seconds()
	histogram.count++
	histogram.sumSeconds += seconds
	for index, bound := range histogram.bounds {
		if seconds <= bound {
			histogram.bucketCounts[index]++
		}
	}
}

func (histogram *LatencyHistogram) WritePrometheus(writer io.Writer, name, labels string) {
	histogram.mu.Lock()
	defer histogram.mu.Unlock()
	for index, bound := range histogram.bounds {
		fmt.Fprintf(writer, "%s_bucket{%s,le=\"%v\"} %d\n", name, labels, bound, histogram.bucketCounts[index])
	}
	fmt.Fprintf(writer, "%s_bucket{%s,le=\"+Inf\"} %d\n", name, labels, histogram.count)
	fmt.Fprintf(writer, "%s_sum{%s} %v\n", name, labels, histogram.sumSeconds)
	fmt.Fprintf(writer, "%s_count{%s} %d\n", name, labels, histogram.count)
}

func WriteHistogramHeader(writer io.Writer, name, help string) {
	fmt.Fprintf(writer, "# HELP %s %s\n# TYPE %s histogram\n", name, help, name)
}

func WriteGauge(writer io.Writer, name, help string, value float64) {
	fmt.Fprintf(writer, "# HELP %s %s\n# TYPE %s gauge\n%s %v\n", name, help, name, name, value)
}

type CounterVec struct {
	mu     sync.Mutex
	counts map[string]uint64
}

func NewCounterVec() *CounterVec {
	return &CounterVec{counts: map[string]uint64{}}
}

func (counter *CounterVec) Add(labels string) {
	counter.mu.Lock()
	defer counter.mu.Unlock()
	counter.counts[labels]++
}

func (counter *CounterVec) WritePrometheus(writer io.Writer, name, help string) {
	counter.mu.Lock()
	defer counter.mu.Unlock()
	fmt.Fprintf(writer, "# HELP %s %s\n# TYPE %s counter\n", name, help, name)
	labelSets := make([]string, 0, len(counter.counts))
	for labels := range counter.counts {
		labelSets = append(labelSets, labels)
	}
	slices.Sort(labelSets)
	for _, labels := range labelSets {
		fmt.Fprintf(writer, "%s{%s} %d\n", name, labels, counter.counts[labels])
	}
}

func WriteGaugeHeader(writer io.Writer, name, help string) {
	fmt.Fprintf(writer, "# HELP %s %s\n# TYPE %s gauge\n", name, help, name)
}

func WriteSample(writer io.Writer, name, labels string, value float64) {
	fmt.Fprintf(writer, "%s{%s} %v\n", name, labels, value)
}

func WriteLabelledGauge(writer io.Writer, name, help, labels string, value float64) {
	WriteGaugeHeader(writer, name, help)
	WriteSample(writer, name, labels, value)
}

// WriteRaftGauges writes term, leadership, commit index and last applied index of one Raft node.
func WriteRaftGauges(writer io.Writer, labels string, term int, isLeader bool, commitIndex, lastApplied int) {
	leaderValue := 0.0
	if isLeader {
		leaderValue = 1
	}
	WriteLabelledGauge(writer, "yad_raft_term", "Current Raft term of this node.", labels, float64(term))
	WriteLabelledGauge(writer, "yad_raft_is_leader", "1 if this node is the leader, otherwise 0.", labels, leaderValue)
	WriteLabelledGauge(writer, "yad_raft_commit_index", "Highest log index known to be committed.", labels, float64(commitIndex))
	WriteLabelledGauge(writer, "yad_raft_last_applied", "Highest log index applied to the store.", labels, float64(lastApplied))
}

func WriteCounterHeader(writer io.Writer, name, help string) {
	fmt.Fprintf(writer, "# HELP %s %s\n# TYPE %s counter\n", name, help, name)
}
