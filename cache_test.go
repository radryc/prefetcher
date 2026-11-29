package prefetcher

import (
	"context"
	"testing"
	"time"
)

func TestL1CachePrefetchHitEvictionAndTenantStats(t *testing.T) {
	now := time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)
	var outcomes []Outcome
	c := NewL1Cache(500, 350, func(o Outcome) { outcomes = append(outcomes, o) }, nil)
	c.Now = func() time.Time { return now }

	c.RecordMiss("t1")
	if _, hit, _ := c.Get(context.Background(), "missing"); hit {
		t.Fatal("expected miss")
	}

	_ = c.Set(context.Background(), "k1", &CachedEntry{
		Payload:        []byte(`{"ok":true}`),
		StatusCode:     200,
		Prefetched:     true,
		Brain:          BrainHabit,
		TemplateHash:   "tpl1",
		QueryTemplate:  "up",
		ExecDurationMs: 400,
		Tenant:         "t1",
	}, 30*time.Second)

	got, hit, err := c.Get(context.Background(), "k1")
	if err != nil || !hit || got.ExecDurationMs != 400 {
		t.Fatalf("expected hit, got hit=%v err=%v", hit, err)
	}
	// Second read -> hit_normal
	_, hit2, _ := c.Get(context.Background(), "k1")
	if !hit2 {
		t.Fatal("expected second hit")
	}

	// Replace existing key + unused TTL expiration
	_ = c.Set(context.Background(), "k-ttl", &CachedEntry{
		Payload:        []byte("12345"),
		Prefetched:     true,
		Brain:          BrainEventLLM,
		TemplateHash:   "tpl-ttl",
		ExecDurationMs: 150,
		Tenant:         "t1",
	}, 10*time.Second)

	now = now.Add(11 * time.Second)
	if _, hit, _ := c.Get(context.Background(), "k-ttl"); hit {
		t.Fatal("expected expired entry to miss")
	}
	now = now.Add(25 * time.Second)
	_ = c.PruneExpired()

	// LRU byte-cap eviction of unused prefetched entry
	_ = c.Set(context.Background(), "lru-1", &CachedEntry{
		Payload:        make([]byte, 180),
		Prefetched:     true,
		Brain:          BrainHabit,
		ExecDurationMs: 120,
		Tenant:         "t2",
	}, 60*time.Second)
	_ = c.Set(context.Background(), "lru-2", &CachedEntry{
		Payload: make([]byte, 180),
		Tenant:  "t2",
	}, 60*time.Second)

	// Oversized entry bypasses cache
	_ = c.Set(context.Background(), "huge", &CachedEntry{Payload: make([]byte, 300)}, 30*time.Second)
	if _, hit, _ := c.Get(context.Background(), "huge"); hit {
		t.Fatal("expected oversized entry to bypass")
	}

	sAll := c.Stats()
	sT1 := c.StatsForTenant("t1")
	sT2 := c.StatsForTenant("t2")
	if sT1.Window15m.SavedLatencyMs != 400 || sT1.Window15m.WastedLatencyMs != 150 {
		t.Fatalf("unexpected t1 stats: %+v", sT1.Window15m)
	}
	if sT2.Window15m.WastedLatencyMs != 120 || sAll.Window15m.HitsPrefetch != 1 {
		t.Fatalf("unexpected t2/all stats: t2=%+v all=%+v", sT2.Window15m, sAll.Window15m)
	}

	var nilCache *L1Cache
	_ = nilCache.Stats()
}
