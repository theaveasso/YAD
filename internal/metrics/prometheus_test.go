package metrics

import (
	"strings"
	"testing"
	"time"
)

func expectLinesInOrder(t *testing.T, output string, wantLines ...string) {
	t.Helper()
	remaining := output
	for _, line := range wantLines {
		position := strings.Index(remaining, line+"\n")
		if position < 0 {
			t.Fatalf("missing (or out of order) line %q in:\n%s", line, output)
		}
		remaining = remaining[position+len(line):]
	}
}

func TestHistogramBucketsAreCumulative(t *testing.T) {
	histogram := NewLatencyHistogram(0.01, 0.1)
	histogram.Observe(5 * time.Millisecond)
	histogram.Observe(50 * time.Millisecond)
	histogram.Observe(2 * time.Second)
	var output strings.Builder
	histogram.WritePrometheus(&output, "yad_test_seconds", `op="get"`)
	expectLinesInOrder(t, output.String(),
		`yad_test_seconds_bucket{op="get",le="0.01"} 1`,
		`yad_test_seconds_bucket{op="get",le="0.1"} 2`,
		`yad_test_seconds_bucket{op="get",le="+Inf"} 3`,
		`yad_test_seconds_sum{op="get"} 2.055`,
		`yad_test_seconds_count{op="get"} 3`,
	)
}

func TestHistogramEmpty(t *testing.T) {
	histogram := NewLatencyHistogram(0.01, 0.1)
	var output strings.Builder
	histogram.WritePrometheus(&output, "yad_test_seconds", `op="get"`)
	expectLinesInOrder(t, output.String(),
		`yad_test_seconds_bucket{op="get",le="0.01"} 0`,
		`yad_test_seconds_bucket{op="get",le="0.1"} 0`,
		`yad_test_seconds_bucket{op="get",le="+Inf"} 0`,
		`yad_test_seconds_sum{op="get"} 0`,
		`yad_test_seconds_count{op="get"} 0`,
	)
}

func TestWriteGauge(t *testing.T) {
	var output strings.Builder
	WriteGauge(&output, "x", "h", 3)
	expectLinesInOrder(t, output.String(), "# HELP x h", "# TYPE x gauge", "x 3")
}

func TestCounterVec(t *testing.T) {
	counter := NewCounterVec()
	counter.Add(`operation="put",outcome="ok"`)
	counter.Add(`operation="put",outcome="ok"`)
	var output strings.Builder
	counter.WritePrometheus(&output, "yad_requests_total", "requests")
	expectLinesInOrder(t, output.String(), "# TYPE yad_requests_total counter", `yad_requests_total{operation="put",outcome="ok"} 2`)
}
