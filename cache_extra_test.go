package prefetcher

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestL1ConstructorAndCloneEdges(t *testing.T) {
	if CloneCachedEntry(nil) != nil {
		t.Fatal("expected nil clone for nil entry")
	}
	if c := NewL1Cache(0, 100, nil, nil); c != nil {
		t.Fatalf("expected nil cache for non-positive maxBytes, got %+v", c)
	}
	c := NewL1Cache(1000, 0, nil, nil)
	if c == nil {
		t.Fatal("expected non-nil cache")
	}
	if c.maxEntryBytes != c.maxBytes {
		t.Fatalf("expected maxEntryBytes clamp, got %d vs %d", c.maxEntryBytes, c.maxBytes)
	}

	var nilCache *L1Cache
	if got, hit, err := nilCache.Get(context.Background(), "k"); got != nil || hit || err != nil {
		t.Fatalf("nil get: got=%+v hit=%v err=%v", got, hit, err)
	}
	if err := nilCache.Set(context.Background(), "k", &CachedEntry{}, time.Second); err != nil {
		t.Fatalf("nil set: %v", err)
	}
	nilCache.RecordMiss("t")
	if got := nilCache.PruneExpired(); got != 0 {
		t.Fatalf("nil prune: %d", got)
	}
	if s := nilCache.StatsForTenant("t"); s.Tiers[TierL1].Enabled {
		t.Fatalf("expected disabled nil tier, got %+v", s)
	}

	if NonEmptyBrain("") != BrainHabit {
		t.Fatalf("expected empty brain default, got %q", NonEmptyBrain(""))
	}
	if NonEmptyBrain("  event_llm  ") != BrainEventLLM {
		t.Fatalf("expected trimmed brain, got %q", NonEmptyBrain("  event_llm  "))
	}
}

func TestL1SetGuardsAndBypass(t *testing.T) {
	c := NewL1Cache(500, 500, nil, nil)
	if err := c.Set(context.Background(), "k", nil, time.Second); err != nil {
		t.Fatalf("nil entry: %v", err)
	}
	if err := c.Set(context.Background(), "k", &CachedEntry{}, 0); err != nil {
		t.Fatalf("zero ttl: %v", err)
	}
	if c.lru.Len() != 0 {
		t.Fatalf("expected no stored entries, got %d", c.lru.Len())
	}
}

func TestL1LRUEvictionAndPruneOutcomes(t *testing.T) {
	now := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)
	var outcomes []Outcome
	c := NewL1Cache(300, 300, func(o Outcome) { outcomes = append(outcomes, o) }, nil)
	c.Now = func() time.Time { return now }

	// First entry fits; the second overflows and evicts the unused prefetch.
	_ = c.Set(context.Background(), "a", &CachedEntry{
		Payload:        make([]byte, 100),
		Prefetched:     true,
		Brain:          BrainHabit,
		ExecDurationMs: 250,
		Tenant:         "t1",
		TemplateHash:   "tpl-a",
	}, time.Minute)
	_ = c.Set(context.Background(), "b", &CachedEntry{
		Payload: make([]byte, 50),
		Tenant:  "t1",
	}, time.Minute)

	if len(outcomes) == 0 {
		t.Fatal("expected an eviction outcome")
	}
	last := outcomes[len(outcomes)-1]
	if last.Outcome != "expired" || last.TriggerReason != "lru" || last.ExecDurationMs != 250 {
		t.Fatalf("unexpected eviction outcome: %+v", last)
	}

	// PruneExpired emits outcomes through the callback too.
	outcomes = nil
	c2 := NewL1Cache(10000, 10000, func(o Outcome) { outcomes = append(outcomes, o) }, nil)
	c2.Now = func() time.Time { return now }
	_ = c2.Set(context.Background(), "ttl", &CachedEntry{
		Payload:        make([]byte, 10),
		Prefetched:     true,
		Brain:          BrainShadow,
		ExecDurationMs: 120,
		Tenant:         "t2",
		TemplateHash:   "tpl-ttl",
	}, 10*time.Second)
	now = now.Add(11 * time.Second)
	if removed := c2.PruneExpired(); removed != 1 {
		t.Fatalf("expected one pruned entry, got %d", removed)
	}
	if len(outcomes) != 2 || outcomes[0].Outcome != "issued" || outcomes[1].Outcome != "expired" {
		t.Fatalf("unexpected prune outcomes: %+v", outcomes)
	}
	if outcomes[1].Brain != BrainShadow || outcomes[1].TriggerReason != "ttl" {
		t.Fatalf("unexpected prune outcome: %+v", outcomes[1])
	}
	if c2.StatsForTenant("t2").Tiers[TierL1].Entries != 0 {
		t.Fatal("expected empty cache after prune")
	}
}

func TestL1RecordEventTrimmingAndStaleStats(t *testing.T) {
	now := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)
	c := NewL1Cache(10000, 10000, nil, nil)
	c.Now = func() time.Time { return now }

	for i := 0; i < 4; i++ {
		c.RecordMiss("t1")
	}
	// Moving past the 15m window trims the old events on the next record.
	now = now.Add(16 * time.Minute)
	c.RecordMiss("t1")
	if got := c.StatsForTenant("t1").Window15m.Misses; got != 1 {
		t.Fatalf("expected only the fresh miss, got %d", got)
	}

	// Stale events are ignored by StatsForTenant.
	c.recordForTest(eventRec{at: now.Add(-time.Hour), tenant: "t1", kind: ResultHitNormal})
	if got := c.StatsForTenant("t1").Window15m.HitsNormal; got != 0 {
		t.Fatalf("expected stale hit to be ignored, got %d", got)
	}
}

func (c *L1Cache) recordForTest(ev eventRec) {
	c.mu.Lock()
	c.recordEventLocked(ev)
	c.mu.Unlock()
}

func TestL1StatsPrecisionClampAndTopTemplates(t *testing.T) {
	now := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)
	c := NewL1Cache(1<<20, 1<<20, nil, nil)
	c.Now = func() time.Time { return now }

	rec := func(kind, tenant, brain, hash string, ms int64) {
		c.recordForTest(eventRec{
			at: now, tenant: tenant, brain: brain, kind: kind,
			durationMs: ms, templateHash: hash, queryTemplate: "q-" + hash,
		})
	}
	// One issued job but two hits -> precision above 1 must be clamped.
	rec("issued", "t1", BrainHabit, "issued-1", 0)
	rec(ResultHitPrefetch, "t1", BrainHabit, "cmp-a", 100)
	rec(ResultHitPrefetch, "t1", BrainHabit, "cmp-a", 100) // saved=200, hits=2
	rec(ResultHitPrefetch, "t1", BrainHabit, "cmp-b", 200) // saved=200, hits=1
	rec(ResultHitPrefetch, "t1", BrainHabit, "cmp-c", 150) // saved=150, hits=1
	rec(ResultHitPrefetch, "t1", BrainHabit, "cmp-d", 150) // saved=150, hits=1
	rec("expired", "t1", BrainHabit, "cmp-e", 0)

	// Enough distinct templates to exceed the tracked cap and trigger truncation.
	for i := 0; i < 22; i++ {
		rec(ResultHitPrefetch, "t1", BrainHabit, "bulk-"+string(rune('a'+i)), int64(i+1))
	}

	s := c.StatsForTenant("t1")
	if s.Brains[BrainHabit].Precision != 1 {
		t.Fatalf("expected clamped precision of 1, got %+v", s.Brains[BrainHabit])
	}
	if len(s.TopTemplates) != maxTrackedTopTemplates {
		t.Fatalf("expected top templates capped at %d, got %d", maxTrackedTopTemplates, len(s.TopTemplates))
	}
	// cmp-a outranks cmp-b on hits when saved latency ties.
	if s.TopTemplates[0].TemplateHash != "cmp-a" {
		t.Fatalf("expected cmp-a first (saved tie, more hits), got %+v", s.TopTemplates[:2])
	}

	// Tenant filtering excludes other tenants' events.
	c.recordForTest(eventRec{at: now, tenant: "t2", kind: ResultMiss})
	if got := c.StatsForTenant("t1").Window15m.Misses; got != 0 {
		t.Fatalf("expected tenant-scoped stats, got %d misses", got)
	}
	if got := c.StatsForTenant("").Window15m.Misses; got != 1 {
		t.Fatalf("expected global stats to include t2, got %d", got)
	}
}

func TestL1EvictUsedBytesClamp(t *testing.T) {
	c := NewL1Cache(1000, 1000, nil, nil)
	node := &l1Node{key: "x", entry: &CachedEntry{}, sizeBytes: 100}
	elem := c.lru.PushFront(node)
	c.entries["x"] = elem
	c.usedBytes = 10

	if ev := c.evictElementLocked(elem, "lru", time.Now()); ev != nil {
		t.Fatalf("expected no outcome for non-prefetch entry, got %+v", ev)
	}
	if c.usedBytes != 0 {
		t.Fatalf("expected usedBytes clamped to zero, got %d", c.usedBytes)
	}
	if len(c.entries) != 0 || c.lru.Len() != 0 {
		t.Fatal("expected element fully removed")
	}
}

func TestL1StatsSortTieBreaks(t *testing.T) {
	now := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)
	c := NewL1Cache(1<<20, 1<<20, nil, nil)
	c.Now = func() time.Time { return now }

	// Same saved latency and same hit count -> hash tie-break.
	for _, hash := range []string{"bbb", "aaa"} {
		c.recordForTest(eventRec{at: now, tenant: "t1", brain: BrainHabit, kind: ResultHitPrefetch, durationMs: 50, templateHash: hash, queryTemplate: "q"})
	}
	top := c.StatsForTenant("t1").TopTemplates
	if len(top) != 2 || top[0].TemplateHash != "aaa" {
		t.Fatalf("expected hash tie-break ordering, got %+v", top)
	}
	if !strings.Contains(top[0].QueryTemplate, "q") {
		t.Fatalf("expected query template carried through, got %+v", top[0])
	}
}
