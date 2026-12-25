package obs

import (
	"math"
	"testing"
)

func approx(a, b float64) bool {
	return math.Abs(a-b) < 1e-9
}

func TestHistogramQuantiles(t *testing.T) {
	h := NewHistogram(0.1, 0.2, 0.5, 1.0)
	h.Observe(0.05) // bucket 0
	h.Observe(0.15) // bucket 1
	h.Observe(0.15) // bucket 1
	h.Observe(0.3)  // bucket 2
	h.Observe(2.0)  // above the last bound, absorbed by bucket 3

	if h.Count() != 5 {
		t.Fatalf("count %d", h.Count())
	}
	if !approx(h.Quantile(0.0), 0) {
		t.Fatalf("q0 %v", h.Quantile(0.0))
	}
	if !approx(h.Quantile(0.5), 0.175) {
		t.Fatalf("q50 %v", h.Quantile(0.5))
	}
	if !approx(h.Quantile(1.0), 1.0) {
		t.Fatalf("q100 %v", h.Quantile(1.0))
	}
}

func TestHistogramEmptyAndNegative(t *testing.T) {
	h := NewHistogram(1)
	if h.Count() != 0 || h.Quantile(0.95) != 0 {
		t.Fatalf("empty histogram should report 0")
	}
	h.Observe(-1) // clamps to zero, landing in the [0,1] bucket
	if h.Count() != 1 {
		t.Fatalf("count %d", h.Count())
	}
	if !approx(h.Quantile(0.5), 0.5) {
		t.Fatalf("clamped zero sits mid-bucket, got %v", h.Quantile(0.5))
	}
}
