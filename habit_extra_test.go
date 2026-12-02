package prefetcher

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestMemoryStateStoreLifecycle(t *testing.T) {
	ctx := context.Background()
	ms := NewMemoryStateStore()

	if _, _, err := ms.Load(ctx, "missing"); err == nil {
		t.Fatal("expected load error for missing key")
	}

	rev, err := ms.Save(ctx, "tenant", []byte("one"))
	if err != nil || rev != "v1" {
		t.Fatalf("first save: rev=%q err=%v", rev, err)
	}
	if rev, err = ms.Save(ctx, "tenant", []byte("two")); err != nil || rev != "v2" {
		t.Fatalf("second save: rev=%q err=%v", rev, err)
	}

	data, rev, err := ms.Load(ctx, "tenant")
	if err != nil || rev != "v2" || string(data) != "two" {
		t.Fatalf("load current: data=%q rev=%q err=%v", data, rev, err)
	}

	// Rollback returns the previous revision and subsequent loads see it.
	if rev, err = ms.Rollback(ctx, "tenant"); err != nil || rev != "v1" {
		t.Fatalf("rollback: rev=%q err=%v", rev, err)
	}
	data, rev, err = ms.Load(ctx, "tenant")
	if err != nil || rev != "v1" || string(data) != "one" {
		t.Fatalf("load after rollback: data=%q rev=%q err=%v", data, rev, err)
	}

	// Saving after a rollback truncates the abandoned future revision.
	if rev, err = ms.Save(ctx, "tenant", []byte("three")); err != nil || rev != "v2" {
		t.Fatalf("save after rollback: rev=%q err=%v", rev, err)
	}
	if data, _, _ = ms.Load(ctx, "tenant"); string(data) != "three" {
		t.Fatalf("expected truncated current revision, got %q", data)
	}

	if _, err = ms.Rollback(ctx, "unknown"); err == nil {
		t.Fatal("expected rollback error for unknown key")
	}
	if _, err = ms.Rollback(ctx, "tenant"); err != nil {
		t.Fatalf("second rollback to v1: %v", err)
	}
	if _, err = ms.Rollback(ctx, "tenant"); err == nil {
		t.Fatal("expected rollback error at first revision")
	}
}

func TestDiskStateStoreLifecycleAndErrors(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	ds := NewDiskStateStore(dir)

	if _, _, err := ds.Load(ctx, "missing"); err == nil {
		t.Fatal("expected load error for missing revision")
	}
	if _, err := ds.Rollback(ctx, "missing"); err == nil {
		t.Fatal("expected rollback error for missing revision")
	}

	// Empty key falls back to the "default" directory.
	rev, err := ds.Save(ctx, "", []byte("zero"))
	if err != nil || rev != "v1" {
		t.Fatalf("save empty key: rev=%q err=%v", rev, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "default", "v1.json")); err != nil {
		t.Fatalf("expected default key directory: %v", err)
	}

	// Keys with separators are sanitized into a single directory component.
	if rev, err = ds.Save(ctx, "team/scope", []byte("a")); err != nil || rev != "v1" {
		t.Fatalf("save sanitized key: rev=%q err=%v", rev, err)
	}
	if _, err := os.Stat(filepath.Join(dir, "team_scope", "v1.json")); err != nil {
		t.Fatalf("expected sanitized key directory: %v", err)
	}

	if rev, err = ds.Save(ctx, "team/scope", []byte("b")); err != nil || rev != "v2" {
		t.Fatalf("second save: rev=%q err=%v", rev, err)
	}
	data, rev, err := ds.Load(ctx, "team/scope")
	if err != nil || rev != "v2" || string(data) != "b" {
		t.Fatalf("load current: data=%q rev=%q err=%v", data, rev, err)
	}
	if rev, err = ds.Rollback(ctx, "team/scope"); err != nil || rev != "v1" {
		t.Fatalf("rollback: rev=%q err=%v", rev, err)
	}
	if _, err = ds.Rollback(ctx, "team/scope"); err == nil {
		t.Fatal("expected rollback error at first revision")
	}

	// Load fails when the referenced revision file is gone.
	if rev, err = ds.Save(ctx, "loaderr", []byte("x")); err != nil {
		t.Fatalf("save loaderr: %v", err)
	}
	if err := os.Remove(filepath.Join(dir, "loaderr", rev+".json")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ds.Load(ctx, "loaderr"); err == nil {
		t.Fatal("expected load error for missing revision payload")
	}

	// Rollback fails when the previous revision file is gone.
	if _, err = ds.Save(ctx, "rollbackerr", []byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err = ds.Save(ctx, "rollbackerr", []byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "rollbackerr", "v1.json")); err != nil {
		t.Fatal(err)
	}
	if _, err = ds.Rollback(ctx, "rollbackerr"); err == nil {
		t.Fatal("expected rollback error for missing previous revision")
	}

	// Save fails when the root path is a regular file (MkdirAll error).
	rootFile := filepath.Join(t.TempDir(), "root")
	if err := os.WriteFile(rootFile, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewDiskStateStore(rootFile).Save(ctx, "k", []byte("x")); err == nil {
		t.Fatal("expected save error when root is a file")
	}

	// Save fails when the current pointer cannot be written.
	if _, err = ds.Save(ctx, "currenterr", []byte("a")); err != nil {
		t.Fatal(err)
	}
	kdir := filepath.Join(dir, "currenterr")
	if err := os.Remove(filepath.Join(kdir, "current")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(kdir, "current"), 0o750); err != nil {
		t.Fatal(err)
	}
	if _, err := ds.Save(ctx, "currenterr", []byte("b")); err == nil {
		t.Fatal("expected save error writing current pointer")
	}

	// maxVersionLocked tolerates an unreadable directory.
	missing := filepath.Join(dir, "does-not-exist")
	if got := ds.maxVersionLocked(missing); got != 0 {
		t.Fatalf("expected 0 for unreadable dir, got %d", got)
	}
}

func TestDiskStateStorePermissionErrors(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission errors are bypassed by root")
	}
	ctx := context.Background()
	dir := t.TempDir()
	ds := NewDiskStateStore(dir)

	// A read-only key directory makes the revision write fail.
	if _, err := ds.Save(ctx, "revwrite", []byte("a")); err != nil {
		t.Fatal(err)
	}
	kdir := filepath.Join(dir, "revwrite")
	if err := os.Chmod(kdir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(kdir, 0o750) })
	if _, err := ds.Save(ctx, "revwrite", []byte("b")); err == nil {
		t.Fatal("expected revision write permission error")
	}

	// A read-only current pointer makes rollback fail on write.
	if _, err := ds.Save(ctx, "curwrite", []byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, err := ds.Save(ctx, "curwrite", []byte("b")); err != nil {
		t.Fatal(err)
	}
	current := filepath.Join(dir, "curwrite", "current")
	if err := os.Chmod(current, 0o400); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(current, 0o600) })
	if _, err := ds.Rollback(ctx, "curwrite"); err == nil {
		t.Fatal("expected current pointer write permission error")
	}
}

type errorStore struct {
	aggErr error
	trErr  error
}

func (e *errorStore) BackendName() string { return "error" }
func (e *errorStore) QueryHistoryAggregates(context.Context, string, string, time.Time, time.Time) ([]BucketStat, error) {
	return nil, e.aggErr
}
func (e *errorStore) QuerySessionTransitions(context.Context, string, string, time.Time, time.Time, time.Duration) ([]Transition, error) {
	return nil, e.trErr
}
func (e *errorStore) ListTopTemplates(context.Context, string, string, time.Time, int) ([]TemplateSummary, error) {
	return nil, nil
}
func (e *errorStore) WritePrefetchOutcome(context.Context, Outcome) error { return nil }
func (e *errorStore) ReadPrefetchOutcomes(context.Context, string, time.Time, time.Time) ([]OutcomeStat, error) {
	return nil, nil
}

func TestHabitFitEdgeCases(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	eng := &HabitEngine{}

	if _, err := eng.Fit(ctx, nil, "t", "s", now, 0); err == nil {
		t.Fatal("expected error for nil store")
	}
	if _, err := eng.Fit(ctx, &errorStore{aggErr: errors.New("agg")}, "t", "s", now, 0); err == nil {
		t.Fatal("expected aggregate query error")
	}
	if _, err := eng.Fit(ctx, &errorStore{trErr: errors.New("tr")}, "t", "s", now, 0); err == nil {
		t.Fatal("expected transition query error")
	}

	// Defaults for half-life and zero timestamp.
	if _, err := eng.Fit(ctx, &stubStore{}, "t", "s", time.Time{}, 0); err != nil {
		t.Fatalf("defaults fit failed: %v", err)
	}

	future := now.Add(48 * time.Hour)
	st := &stubStore{
		aggs: []BucketStat{
			{TemplateHash: "", Hits: 10},
			{TemplateHash: "zero-hits", Hits: 0},
			{TemplateHash: "no-last-seen", QueryTemplate: "q", Endpoint: "/e", DayOfWeek: 1, HourOfDay: 10, Hits: 5, AvgDurationMs: 100},
			{TemplateHash: "future", QueryTemplate: "q2", Endpoint: "/e", DayOfWeek: 1, HourOfDay: 10, Hits: 5, AvgDurationMs: 100, LastSeen: future},
		},
		trs: []Transition{
			{FromTemplateHash: "", ToTemplateHash: "x", Count: 5},
			{FromTemplateHash: "f", ToTemplateHash: "", Count: 5},
			{FromTemplateHash: "g", ToTemplateHash: "h", Count: 0},
			{FromTemplateHash: "tie", ToTemplateHash: "a", Count: 5},
			{FromTemplateHash: "tie", ToTemplateHash: "b", Count: 5},
			{FromTemplateHash: "diff", ToTemplateHash: "hi", Count: 8},
			{FromTemplateHash: "diff", ToTemplateHash: "lo", Count: 2},
		},
	}
	state, err := eng.Fit(ctx, st, "t", "s", now, 14)
	if err != nil {
		t.Fatalf("fit: %v", err)
	}
	if _, ok := state.Templates["future"]; !ok {
		t.Fatal("expected future last-seen template to be clamped and kept")
	}
	if len(state.Transitions["tie"]) != 2 {
		t.Fatalf("expected two tied transitions, got %+v", state.Transitions["tie"])
	}
	if state.Transitions["tie"][0].ToTemplateHash != "a" {
		t.Fatalf("expected deterministic hash tie-break, got %+v", state.Transitions["tie"])
	}
	if state.Transitions["diff"][0].ToTemplateHash != "hi" {
		t.Fatalf("expected probability-descending order, got %+v", state.Transitions["diff"])
	}
}

func TestHabitPredictScheduledEdgeCases(t *testing.T) {
	eng := &HabitEngine{}
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)

	if got := eng.PredictScheduled(HabitModelState{}, now, 5, 1, 0.1); got != nil {
		t.Fatalf("expected nil for empty state, got %+v", got)
	}
	if got := eng.PredictScheduled(HabitModelState{Templates: map[string]HabitTemplateEntry{"a": {}}}, now, 0, 1, 0.1); got != nil {
		t.Fatalf("expected nil for non-positive topK, got %+v", got)
	}

	state := HabitModelState{
		Tenant:      "t",
		ScopeHash:   "s",
		TotalWeight: 100,
		Templates: map[string]HabitTemplateEntry{
			"a": {
				TemplateHash: "a", QueryTemplate: "qa", Endpoint: "/a", AvgDurationMs: 500,
				TotalWeight: 40, WindowSec: 60, SlotWeights: map[string]float64{"1:10": 40},
				CalendarCounts: map[string]float64{"monday": 40},
			},
			"b": {
				TemplateHash: "b", QueryTemplate: "qb", Endpoint: "/b", AvgDurationMs: 500,
				TotalWeight: 40, WindowSec: 60, SlotWeights: map[string]float64{"1:10": 40},
				CalendarCounts: map[string]float64{"monday": 40},
			},
			"big": {
				TemplateHash: "big", QueryTemplate: "qbig", Endpoint: "/big", AvgDurationMs: 1000,
				TotalWeight: 20, WindowSec: 86401, SlotWeights: map[string]float64{"1:10": 20},
			},
		},
	}

	// Defaults for latency/probability and zero now (real clock) still yield candidates.
	if got := eng.PredictScheduled(state, time.Time{}, 5, 0, 0); len(got) == 0 {
		t.Fatal("expected candidates with default thresholds")
	}

	// Equal scores exercise the hash tie-break; topK truncates the result.
	got := eng.PredictScheduled(state, now, 2, 1, 0.01)
	if len(got) != 2 {
		t.Fatalf("expected topK truncation to 2, got %d: %+v", len(got), got)
	}
	if got[0].TemplateHash != "a" || got[1].TemplateHash != "b" {
		t.Fatalf("expected hash tie-break ordering, got %+v", got)
	}

	// A probability floor above every candidate filters all of them out.
	if got := eng.PredictScheduled(state, now, 5, 1, 0.99); len(got) != 0 {
		t.Fatalf("expected min probability filter, got %+v", got)
	}

	// A latency floor above every candidate filters all of them out.
	if got := eng.PredictScheduled(state, now, 5, 10000, 0.01); len(got) != 0 {
		t.Fatalf("expected min latency filter, got %+v", got)
	}
}

func TestHabitPredictNextClickEdgeCases(t *testing.T) {
	eng := &HabitEngine{}
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)

	state := HabitModelState{
		Tenant:    "t",
		ScopeHash: "s",
		Templates: map[string]HabitTemplateEntry{
			"known": {TemplateHash: "known", AvgDurationMs: 250},
		},
		Transitions: map[string][]HabitTransitionEntry{
			"from": {
				{ToTemplateHash: "known", ToEndpoint: "/k", ToQueryTemplate: "qk", Probability: 0.8},
				{ToTemplateHash: "unknown", ToEndpoint: "/u", ToQueryTemplate: "qu", Probability: 0.7},
				{ToTemplateHash: "low", ToEndpoint: "/l", ToQueryTemplate: "ql", Probability: 0.1},
			},
		},
	}
	_ = now

	if got := eng.PredictNextClick(state, "", 3, 0.5); got != nil {
		t.Fatalf("expected nil for empty current template, got %+v", got)
	}
	if got := eng.PredictNextClick(state, "from", 0, 0.5); got != nil {
		t.Fatalf("expected nil for non-positive topK, got %+v", got)
	}
	if got := eng.PredictNextClick(state, "missing", 3, 0.5); got != nil {
		t.Fatalf("expected nil for missing transition list, got %+v", got)
	}

	// minProb <= 0 defaults to 0.35, filtering the 0.1 edge.
	got := eng.PredictNextClick(state, "from", 5, 0)
	if len(got) != 2 {
		t.Fatalf("expected two predictions above default min probability, got %+v", got)
	}
	if got[0].Score != 0.8*250 {
		t.Fatalf("expected known template duration to be used, got %+v", got[0])
	}
	if got[1].Score != 0.7*100 {
		t.Fatalf("expected fallback duration for unknown template, got %+v", got[1])
	}

	// topK break stops after the first matching transition.
	got = eng.PredictNextClick(state, "from", 1, 0.5)
	if len(got) != 1 || got[0].TemplateHash != "known" {
		t.Fatalf("expected single top prediction, got %+v", got)
	}
}

func TestCalendarFlagsForBoundaries(t *testing.T) {
	cases := []struct {
		name string
		t    time.Time
		want string
	}{
		{"monday", time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC), "monday"},
		{"month_start", time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC), "month_start"},
		{"month_end", time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC), "month_end"},
		{"weekend", time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC), "weekend"},
	}
	for _, tc := range cases {
		flags := CalendarFlagsFor(tc.t)
		found := false
		for _, f := range flags {
			if f == tc.want {
				found = true
			}
		}
		if !found {
			t.Fatalf("%s: expected flag %q in %v", tc.name, tc.want, flags)
		}
	}
}

type failingStateStore struct{ err error }

func (f failingStateStore) Save(context.Context, string, []byte) (string, error) { return "", f.err }
func (f failingStateStore) Load(context.Context, string) ([]byte, string, error) {
	return nil, "", f.err
}
func (f failingStateStore) Rollback(context.Context, string) (string, error) { return "", f.err }

func TestSaveHabitStateEdgeCases(t *testing.T) {
	ctx := context.Background()
	state := &HabitModelState{Revision: "old"}

	if rev, err := SaveHabitState(ctx, nil, "k", state); err != nil || rev != "" {
		t.Fatalf("nil store: rev=%q err=%v", rev, err)
	}
	if rev, err := SaveHabitState(ctx, NewMemoryStateStore(), "k", nil); err != nil || rev != "" {
		t.Fatalf("nil state: rev=%q err=%v", rev, err)
	}
	if _, err := SaveHabitState(ctx, failingStateStore{err: errors.New("boom")}, "k", state); err == nil {
		t.Fatal("expected save error to propagate")
	}

	ms := NewMemoryStateStore()
	rev, err := SaveHabitState(ctx, ms, "k", state)
	if err != nil || rev != "v1" || state.Revision != "v1" {
		t.Fatalf("save habit state: rev=%q stateRev=%q err=%v", rev, state.Revision, err)
	}
}
