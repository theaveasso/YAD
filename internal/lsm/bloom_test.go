package lsm

import (
	"fmt"
	"testing"
)

func TestBloomSizing(t *testing.T) {
	filter := NewBloom(10000, 0.01)
	// m = ceil(-10000 * ln(0.01) / ln(2)^2) = 95851, k = round(95851/10000 * ln 2) = 7
	if filter.bitCount != 95851 || filter.hashCount != 7 {
		t.Fatalf("NewBloom(10000, 0.01): bitCount=%d hashCount=%d, want 95851 and 7",
			filter.bitCount, filter.hashCount)
	}
	if len(filter.bits) != (95851+7)/8 {
		t.Fatalf("len(bits) = %d, want %d", len(filter.bits), (95851+7)/8)
	}
}

func TestBloomNoFalseNegatives(t *testing.T) {
	filter := NewBloom(10000, 0.01)
	for number := range 10000 {
		filter.Add([]byte(fmt.Sprintf("k%d", number)))
	}
	for number := range 10000 {
		if key := fmt.Sprintf("k%d", number); !filter.MayContain([]byte(key)) {
			t.Fatalf("MayContain(%q) = false for an added key", key)
		}
	}
}

func TestBloomFalsePositiveRate(t *testing.T) {
	filter := NewBloom(10000, 0.01)
	for number := range 10000 {
		filter.Add([]byte(fmt.Sprintf("k%d", number)))
	}
	falsePositives := 0
	for number := range 10000 {
		if filter.MayContain([]byte(fmt.Sprintf("x%d", number))) {
			falsePositives++
		}
	}
	if falsePositives >= 200 { // target 1% = 100; allow 2x slack
		t.Fatalf("false positives = %d / 10000, want < 200", falsePositives)
	}
	t.Logf("false positives: %d / 10000 (target ~100)", falsePositives)
}

func TestBloomRoundTrip(t *testing.T) {
	filter := NewBloom(100, 0.01)
	for number := range 100 {
		filter.Add([]byte(fmt.Sprintf("k%d", number)))
	}
	decoded, err := UnmarshalBloom(filter.MarshalBinary())
	if err != nil {
		t.Fatal(err)
	}
	for number := range 200 {
		key := []byte(fmt.Sprintf("k%d", number))
		if filter.MayContain(key) != decoded.MayContain(key) {
			t.Fatalf("decoded filter disagrees on %q", key)
		}
	}
}
