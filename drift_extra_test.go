package prefetcher

import (
	"testing"
	"time"
)

func TestDriftDefaultsAndNilReceivers(t *testing.T) {
	w := NewDriftWatcherWithObserver(0, 0, nil)
	if w.minHitRate != defaultDriftMinHitRate || w.recoveryHitRate != defaultShadowRecoveryHitRate {
		t.Fatalf("expected default thresholds, got %+v", w)
	}
	if w.obs == nil {
		t.Fatal("expected default observer")
	}

	var nw *DriftWatcher
	if d := nw.Evaluate("t", WindowStats{}, 0, 0, false, time.Time{}); d.State != StateHealthy {
		t.Fatalf("nil evaluate: %+v", d)
	}
	nw.MarkRefitComplete("t", "v1", time.Time{})
	nw.RecordMiss("t", nil, nil, time.Time{})
	if s := nw.Snapshot("t"); s.State != StateHealthy || s.ActiveBudget != defaultNormalPrefetchBudget {
		t.Fatalf("nil snapshot: %+v", s)
	}
}

func TestDriftEmptyTenantAndZeroTime(t *testing.T) {
	w := NewDriftWatcher(0.4, 0.55)

	// Empty tenant and zero timestamp both fall back to defaults.
	d := w.Evaluate("", WindowStats{}, 0, 0, false, time.Time{})
	if d.State != StateHealthy {
		t.Fatalf("expected healthy default tenant, got %+v", d)
	}
	w.mu.Lock()
	e := w.getOrInitLocked("")
	w.mu.Unlock()
	if e != w.tenants["default"] {
		t.Fatal("expected empty tenant to initialize the default entry")
	}

	w.MarkRefitComplete("", "rev", time.Time{})
	w.RecordMiss("", []string{"p"}, []string{"a"}, time.Time{})
	snap := w.Snapshot("default")
	if snap.ModelRevision != "rev" || len(snap.RecentMisses) != 1 {
		t.Fatalf("unexpected default tenant snapshot: %+v", snap)
	}
}

func TestDriftResumeWithoutPrePauseState(t *testing.T) {
	w := NewDriftWatcher(0.4, 0.55)
	now := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)

	// Simulate a paused tenant that never recorded a prior state.
	w.mu.Lock()
	w.tenants["t1"] = &tenantDrift{state: StatePausedBackpressure, halfLifeDays: 2, activeBudget: 5}
	w.mu.Unlock()

	d := w.Evaluate("t1", WindowStats{}, 0, 0, false, now)
	if d.State != StateHealthy || !d.Transitioned || d.Reason != "backpressure_cleared" {
		t.Fatalf("expected resume to healthy, got %+v", d)
	}
}

func TestDriftSnapshotUnknownAndEmptyCaches(t *testing.T) {
	w := NewDriftWatcher(0.4, 0.55)
	snap := w.Snapshot("unknown")
	if snap.State != StateHealthy || snap.RecentEvents == nil || snap.RecentMisses == nil {
		t.Fatalf("unexpected unknown-tenant snapshot: %+v", snap)
	}

	// A freshly initialized tenant has nil slices; the copy must normalize them.
	w.mu.Lock()
	w.getOrInitLocked("fresh")
	w.mu.Unlock()
	fresh := w.Snapshot("fresh")
	if fresh.RecentEvents == nil || fresh.RecentMisses == nil {
		t.Fatalf("expected non-nil empty slices, got %+v", fresh)
	}
	if len(fresh.RecentEvents) != 0 || len(fresh.RecentMisses) != 0 {
		t.Fatalf("expected empty slices, got %+v", fresh)
	}
}

func TestDriftEventTrimming(t *testing.T) {
	w := NewDriftWatcher(0.4, 0.55)
	now := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)

	// Toggle backpressure repeatedly for two tenants to exceed both the
	// per-tenant and the global event caps.
	for i := 0; i < 12; i++ {
		now = now.Add(time.Minute)
		for _, tenant := range []string{"a", "b"} {
			w.Evaluate(tenant, WindowStats{}, 0, 0, true, now)
			w.Evaluate(tenant, WindowStats{}, 0, 0, false, now)
		}
	}

	w.mu.Lock()
	if got := len(w.tenants["a"].recentEvents); got != maxTrackedDriftEvents {
		w.mu.Unlock()
		t.Fatalf("expected per-tenant events capped at %d, got %d", maxTrackedDriftEvents, got)
	}
	w.mu.Unlock()

	global := w.Snapshot("")
	if len(global.RecentEvents) != maxTrackedDriftEvents {
		t.Fatalf("expected global events capped at %d, got %d", maxTrackedDriftEvents, len(global.RecentEvents))
	}
}

func TestDriftRecoveryTransitionAndShadowFailure(t *testing.T) {
	w := NewDriftWatcher(0.4, 0.55)
	now := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)

	// Drive into throttled, then complete a refit to enter shadow recovery.
	d := w.Evaluate("t1", WindowStats{HitsPrefetch: 1, ExpiredUnused: 19, PrefetchPrecision: 0.05}, 0, 0, false, now)
	if d.State != StateThrottled || !d.TriggerRefit {
		t.Fatalf("expected throttled, got %+v", d)
	}
	w.MarkRefitComplete("t1", "v2", now.Add(time.Minute))
	if snap := w.Snapshot("t1"); snap.State != StateShadowRecovery || snap.ModelRevision != "v2" {
		t.Fatalf("expected shadow recovery, got %+v", snap)
	}
}
