package prefetcher

import (
	"fmt"
	"testing"
	"time"
)

func TestDriftWatcherFullCoverage(t *testing.T) {
	now := time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)
	w := NewDriftWatcher(0.40, 0.55)

	// < 20 samples guard
	if d := w.Evaluate("t1", WindowStats{HitsPrefetch: 1, ExpiredUnused: 5, PrefetchPrecision: 0.16}, 0, 0, false, now); d.State != StateHealthy {
		t.Fatalf("expected healthy under min samples, got %+v", d)
	}

	// Floor trigger -> StateThrottled
	d1 := w.Evaluate("t1", WindowStats{HitsPrefetch: 4, ExpiredUnused: 16, PrefetchPrecision: 0.20}, 0, 0, false, now)
	if d1.State != StateThrottled || d1.ActiveBudget != 5 || d1.HalfLifeDays != 2.0 {
		t.Fatalf("expected StateThrottled, got %+v", d1)
	}

	// Backpressure pause & resume
	dp := w.Evaluate("t1", WindowStats{}, 0, 0, true, now.Add(time.Second))
	if dp.State != StatePausedBackpressure || dp.ActiveBudget != 0 {
		t.Fatalf("expected StatePausedBackpressure, got %+v", dp)
	}
	dr := w.Evaluate("t1", WindowStats{}, 0, 0, false, now.Add(2*time.Second))
	if dr.State != StateThrottled {
		t.Fatalf("expected resume to StateThrottled, got %+v", dr)
	}

	// Refit -> ShadowRecovery -> fail -> refit -> pass x2 -> Healthy
	w.MarkRefitComplete("t1", "v2", now.Add(time.Minute))
	df := w.Evaluate("t1", WindowStats{}, 0.25, 8, false, now.Add(16*time.Minute))
	if df.State != StateThrottled {
		t.Fatalf("expected failed shadow to re-throttle, got %+v", df)
	}
	w.MarkRefitComplete("t1", "v3", now.Add(17*time.Minute))
	_ = w.Evaluate("t1", WindowStats{}, 0.60, 10, false, now.Add(32*time.Minute))
	d3 := w.Evaluate("t1", WindowStats{}, 0.65, 10, false, now.Add(47*time.Minute))
	if d3.State != StateHealthy || d3.ActiveBudget != 20 {
		t.Fatalf("expected recovery to StateHealthy, got %+v", d3)
	}

	// Baseline drop (>15pp from 0.85 -> 0.60)
	_ = w.Evaluate("t2", WindowStats{HitsPrefetch: 17, ExpiredUnused: 3, PrefetchPrecision: 0.85}, 0, 0, false, now)
	dd := w.Evaluate("t2", WindowStats{HitsPrefetch: 12, ExpiredUnused: 8, PrefetchPrecision: 0.60}, 0, 0, false, now.Add(5*time.Minute))
	if dd.State != StateThrottled || dd.Reason != "hit_rate_drop_from_baseline" {
		t.Fatalf("expected baseline drop trigger, got %+v", dd)
	}

	for i := 0; i < 12; i++ {
		w.RecordMiss("t2", []string{fmt.Sprintf("p%d", i)}, []string{"a"}, now)
	}
	if snap := w.Snapshot("t2"); len(snap.RecentMisses) != 10 {
		t.Fatalf("expected 10 recent misses, got %d", len(snap.RecentMisses))
	}
	if global := w.Snapshot(""); global.State == "" {
		t.Fatal("expected non-empty global snapshot")
	}
}
