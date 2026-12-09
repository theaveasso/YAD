// Package metrics records operation latencies.
//
// DDIA Ch 1: describe performance with percentiles (p50, p99), not averages.
// The average hides the slow requests your users actually notice.
package metrics

import "time"

// Histogram collects latency samples.
type Histogram struct {
	// TODO(you): choose how to store samples. A []time.Duration is fine for M0.
}

// Record adds one latency sample.
func (h *Histogram) Record(d time.Duration) {
	// TODO(you)
}

// Count returns how many samples were recorded.
func (h *Histogram) Count() int {
	return 0 // TODO(you)
}

// Percentile returns the p-th percentile (p in [0, 100]) using the
// nearest-rank method: rank = ceil(p/100 * n), clamped to [1, n], and the
// result is the rank-th smallest sample. Returns 0 when empty.
func (h *Histogram) Percentile(p float64) time.Duration {
	return 0 // TODO(you)
}
