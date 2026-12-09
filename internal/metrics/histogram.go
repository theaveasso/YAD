package metrics

import (
	"math"
	"slices"
	"time"
)

type Histogram struct {
	samples []time.Duration
}

func (h *Histogram) Record(duration time.Duration) {
	h.samples = append(h.samples, duration)
}

func (h *Histogram) Count() int {
	return len(h.samples)
}

func (h *Histogram) Percentile(percentile float64) time.Duration {
	sampleCount := h.Count()
	if sampleCount == 0 {
		return 0
	}

	sortedSamples := slices.Clone(h.samples)
	slices.Sort(sortedSamples)

	rank := int(math.Ceil(percentile / 100 * float64(sampleCount)))
	rank = max(1, min(rank, sampleCount))
	return sortedSamples[rank-1]
}
