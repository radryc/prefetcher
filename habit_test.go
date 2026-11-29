package prefetcher

import (
	"context"
	"testing"
	"time"
)

type stubStore struct {
	aggs []BucketStat
	trs  []Transition
}

func (s *stubStore) BackendName() string { return "stub" }
func (s *stubStore) QueryHistoryAggregates(context.Context, string, string, time.Time, time.Time) ([]BucketStat, error) {
	return s.aggs, nil
}
func (s *stubStore) QuerySessionTransitions(context.Context, string, string, time.Time, time.Time, time.Duration) ([]Transition, error) {
	return s.trs, nil
}
func (s *stubStore) ListTopTemplates(context.Context, string, string, time.Time, int) ([]TemplateSummary, error) {
	return nil, nil
}
func (s *stubStore) WritePrefetchOutcome(context.Context, Outcome) error { return nil }
func (s *stubStore) ReadPrefetchOutcomes(context.Context, string, time.Time, time.Time) ([]OutcomeStat, error) {
	return nil, nil
}

func TestHabitEngineAndStateRollback(t *testing.T) {
	now := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	st := &stubStore{
		aggs: []BucketStat{
			{TemplateHash: "slow-fresh", QueryTemplate: "q1", Endpoint: "/q", WindowSec: 3600, DayOfWeek: 1, HourOfDay: 9, Hits: 20, AvgDurationMs: 500, LastSeen: now.Add(-time.Hour)},
			{TemplateHash: "fast", QueryTemplate: "up", Endpoint: "/q", DayOfWeek: 1, HourOfDay: 9, Hits: 200, AvgDurationMs: 5, LastSeen: now},
		},
		trs: []Transition{
			{FromTemplateHash: "slow-fresh", ToTemplateHash: "next-1", ToQueryTemplate: "q2", ToEndpoint: "/q", Count: 9},
		},
	}

	eng := &HabitEngine{}
	model, err := eng.Fit(context.Background(), st, "t1", "s1", now, 14.0)
	if err != nil {
		t.Fatal(err)
	}
	preds := eng.PredictScheduled(model, now, 5, 50.0, 0.01)
	if len(preds) != 1 || preds[0].TemplateHash != "slow-fresh" {
		t.Fatalf("unexpected scheduled predictions: %+v", preds)
	}
	next := eng.PredictNextClick(model, "slow-fresh", 3, 0.5)
	if len(next) != 1 || next[0].TemplateHash != "next-1" {
		t.Fatalf("unexpected next-click predictions: %+v", next)
	}

	ms := NewDiskStateStore(t.TempDir())
	if rev, err := SaveHabitState(context.Background(), ms, "t1", &model); err != nil || rev != "v1" {
		t.Fatalf("save v1: rev=%q err=%v", rev, err)
	}
	if rev, err := SaveHabitState(context.Background(), ms, "t1", &model); err != nil || rev != "v2" {
		t.Fatalf("save v2: rev=%q err=%v", rev, err)
	}
	if rev, err := ms.Rollback(context.Background(), "t1"); err != nil || rev != "v1" {
		t.Fatalf("rollback: rev=%q err=%v", rev, err)
	}
}
