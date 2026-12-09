package metrics

import (
	"testing"
	"time"
)

func TestPercentile(t *testing.T) {
	const ms = time.Millisecond
	var h Histogram
	if got := h.Percentile(50); got != 0 {
		t.Fatalf("empty Percentile(50) = %v, want 0", got)
	}
	for i := 100; i >= 1; i-- { // unsorted input on purpose
		h.Record(time.Duration(i) * ms)
	}
	if h.Count() != 100 {
		t.Fatalf("Count() = %d, want 100", h.Count())
	}
	cases := []struct {
		p    float64
		want time.Duration
	}{
		{0, 1 * ms},
		{50, 50 * ms},
		{99, 99 * ms},
		{100, 100 * ms},
	}
	for _, c := range cases {
		if got := h.Percentile(c.p); got != c.want {
			t.Errorf("Percentile(%v) = %v, want %v", c.p, got, c.want)
		}
	}
}
