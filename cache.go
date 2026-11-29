package prefetcher

import (
	"container/list"
	"context"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	defaultOutcomeWindow   = 15 * time.Minute
	maxTrackedTopTemplates = 20
)

// CachedEntry stores an evaluated query response with provenance and scoring metadata.
type CachedEntry struct {
	Payload        []byte
	StatusCode     int
	SeriesCount    int
	Prefetched     bool
	Brain          string
	TemplateHash   string
	QueryTemplate  string
	Endpoint       string
	WindowSec      int64
	StepSec        int64
	PredictedScore float32
	ExecDurationMs int64
	CreatedAt      time.Time
	HitCount       uint32
	Tenant         string
	ScopeHash      string
}

// CloneCachedEntry returns a defensive deep copy of in.
func CloneCachedEntry(in *CachedEntry) *CachedEntry {
	if in == nil {
		return nil
	}
	cp := *in
	if in.Payload != nil {
		cp.Payload = make([]byte, len(in.Payload))
		copy(cp.Payload, in.Payload)
	}
	return &cp
}

// WindowStats holds rolling request and prefetch counters for a 15m window.
type WindowStats struct {
	OverallHitRate    float64 `json:"overallHitRate"`
	PrefetchPrecision float64 `json:"prefetchPrecision"`
	SavedLatencyMs    int64   `json:"savedLatencyMs"`
	WastedLatencyMs   int64   `json:"wastedLatencyMs"`
	HitsNormal        int64   `json:"hitsNormal"`
	HitsPrefetch      int64   `json:"hitsPrefetch"`
	Misses            int64   `json:"misses"`
	ExpiredUnused     int64   `json:"expiredUnused"`
}

// TierStats summarizes capacity and utilization for one cache tier.
type TierStats struct {
	Enabled   bool    `json:"enabled"`
	Backend   string  `json:"backend,omitempty"`
	Connected bool    `json:"connected,omitempty"`
	LatencyMs float64 `json:"latencyMs,omitempty"`
	Entries   int     `json:"entries"`
	UsedBytes int64   `json:"usedBytes"`
	MaxBytes  int64   `json:"maxBytes"`
	Evictions int64   `json:"evictions"`
}

// BrainStats summarizes issued, hit, and precision metrics for one predictor brain.
type BrainStats struct {
	Issued    int64   `json:"issued"`
	Hits      int64   `json:"hits"`
	Precision float64 `json:"precision"`
}

// TopTemplate summarizes one frequently-hit prefetched query template.
type TopTemplate struct {
	TemplateHash  string `json:"templateHash"`
	QueryTemplate string `json:"queryTemplate"`
	Brain         string `json:"brain"`
	HitsPrefetch  int64  `json:"hitsPrefetch"`
	AvgDurationMs int64  `json:"avgDurationMs"`
	SavedMs       int64  `json:"savedMs"`
}

// StatsSnapshot is the structured telemetry snapshot returned by L1Cache.
type StatsSnapshot struct {
	Window15m    WindowStats          `json:"window15m"`
	Tiers        map[string]TierStats `json:"tiers"`
	Brains       map[string]BrainStats `json:"brains"`
	TopTemplates []TopTemplate        `json:"topTemplates"`
}

type l1Node struct {
	key       string
	entry     *CachedEntry
	sizeBytes int64
	expiresAt time.Time
}

type eventRec struct {
	at            time.Time
	tenant        string
	brain         string
	kind          string
	durationMs    int64
	templateHash  string
	queryTemplate string
}

// L1Cache is a thread-safe, byte-bounded in-memory LRU cache with prefetch
// hit/expired lifecycle accounting.
type L1Cache struct {
	mu            sync.Mutex
	entries       map[string]*list.Element
	lru           *list.List
	usedBytes     int64
	maxBytes      int64
	maxEntryBytes int64
	evictions     int64
	Now           func() time.Time
	onOutcome     func(Outcome)
	obs           Observer
	events        []eventRec
}

// NewL1Cache constructs an L1Cache capped at maxBytes and maxEntryBytes.
func NewL1Cache(maxBytes, maxEntryBytes int64, onOutcome func(Outcome), obs Observer) *L1Cache {
	if maxBytes <= 0 {
		return nil
	}
	if maxEntryBytes <= 0 || maxEntryBytes > maxBytes {
		maxEntryBytes = maxBytes
	}
	if obs == nil {
		obs = NoopObserver{}
	}
	return &L1Cache{
		entries:       make(map[string]*list.Element),
		lru:           list.New(),
		maxBytes:      maxBytes,
		maxEntryBytes: maxEntryBytes,
		Now:           time.Now,
		onOutcome:     onOutcome,
		obs:           obs,
	}
}

func (c *L1Cache) Get(_ context.Context, key string) (*CachedEntry, bool, error) {
	if c == nil {
		return nil, false, nil
	}
	start := time.Now()
	defer func() {
		c.obs.OnCacheOpDuration(TierL1, "get", time.Since(start))
	}()

	var expiredOutcome *Outcome
	var hitOutcome *Outcome

	c.mu.Lock()
	now := c.Now()
	elem, ok := c.entries[key]
	if !ok {
		c.mu.Unlock()
		c.obs.OnCacheRequest(TierL1, ResultMiss)
		return nil, false, nil
	}

	node := elem.Value.(*l1Node)
	if !now.Before(node.expiresAt) {
		expiredOutcome = c.evictElementLocked(elem, "ttl", now)
		c.obs.OnCacheGauge(TierL1, c.lru.Len(), c.usedBytes)
		c.mu.Unlock()
		if expiredOutcome != nil && c.onOutcome != nil {
			c.onOutcome(*expiredOutcome)
		}
		c.obs.OnCacheRequest(TierL1, ResultMiss)
		return nil, false, nil
	}

	c.lru.MoveToFront(elem)
	resultKind := ResultHitNormal
	if node.entry.Prefetched && node.entry.HitCount == 0 {
		resultKind = ResultHitPrefetch
		brain := NonEmptyBrain(node.entry.Brain)
		c.obs.OnPrefetchJob(brain, "hit", "cache_read")
		if node.entry.ExecDurationMs > 0 {
			c.obs.OnPrefetchSavedLatency(brain, float64(node.entry.ExecDurationMs)/1000.0)
		}
		c.recordEventLocked(eventRec{
			at:            now,
			tenant:        node.entry.Tenant,
			brain:         brain,
			kind:          ResultHitPrefetch,
			durationMs:    node.entry.ExecDurationMs,
			templateHash:  node.entry.TemplateHash,
			queryTemplate: node.entry.QueryTemplate,
		})
		c.updateHitRateLocked(node.entry.Tenant, brain, now)
		hitOutcome = &Outcome{
			Timestamp:      now.UTC(),
			Tenant:         node.entry.Tenant,
			ScopeHash:      node.entry.ScopeHash,
			Brain:          brain,
			TemplateHash:   node.entry.TemplateHash,
			Endpoint:       node.entry.Endpoint,
			WindowSec:      node.entry.WindowSec,
			StepSec:        node.entry.StepSec,
			PredictedScore: node.entry.PredictedScore,
			Outcome:        "hit",
			ExecDurationMs: node.entry.ExecDurationMs,
			SavedMs:        node.entry.ExecDurationMs,
			TriggerReason:  "cache_read",
		}
	} else {
		c.recordEventLocked(eventRec{
			at:         now,
			tenant:     node.entry.Tenant,
			kind:       ResultHitNormal,
			durationMs: node.entry.ExecDurationMs,
		})
	}
	node.entry.HitCount++
	out := CloneCachedEntry(node.entry)
	c.mu.Unlock()

	c.obs.OnCacheRequest(TierL1, resultKind)
	if hitOutcome != nil && c.onOutcome != nil {
		c.onOutcome(*hitOutcome)
	}
	return out, true, nil
}

// RecordMiss records a cache miss into the rolling 15-minute window statistics.
func (c *L1Cache) RecordMiss(tenant string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.recordEventLocked(eventRec{
		at:     c.Now(),
		tenant: tenant,
		kind:   ResultMiss,
	})
	c.mu.Unlock()
}

func (c *L1Cache) Set(_ context.Context, key string, entry *CachedEntry, ttl time.Duration) error {
	if c == nil || entry == nil || ttl <= 0 {
		return nil
	}
	start := time.Now()
	defer func() {
		c.obs.OnCacheOpDuration(TierL1, "set", time.Since(start))
	}()

	size := int64(len(entry.Payload)) + int64(len(key)) + 128
	if size > c.maxEntryBytes {
		c.obs.OnCacheRequest(TierL1, ResultBypass)
		c.obs.OnCacheEviction(TierL1, "size_cap", false)
		return nil
	}

	var evictedOutcomes []Outcome
	var issuedOutcome *Outcome

	c.mu.Lock()
	now := c.Now()
	if existing, ok := c.entries[key]; ok {
		if ev := c.evictElementLocked(existing, "replace", now); ev != nil {
			evictedOutcomes = append(evictedOutcomes, *ev)
		}
	}
	c.pruneExpiredLocked(now, &evictedOutcomes)

	for c.usedBytes+size > c.maxBytes && c.lru.Len() > 0 {
		oldest := c.lru.Back()
		if oldest == nil {
			break
		}
		if ev := c.evictElementLocked(oldest, "lru", now); ev != nil {
			evictedOutcomes = append(evictedOutcomes, *ev)
		}
	}

	stored := CloneCachedEntry(entry)
	if stored.CreatedAt.IsZero() {
		stored.CreatedAt = now.UTC()
	}
	if stored.Prefetched {
		brain := NonEmptyBrain(stored.Brain)
		stored.Brain = brain
		c.obs.OnPrefetchJob(brain, "issued", "cache_warm")
		c.recordEventLocked(eventRec{
			at:            now,
			tenant:        stored.Tenant,
			brain:         brain,
			kind:          "issued",
			durationMs:    stored.ExecDurationMs,
			templateHash:  stored.TemplateHash,
			queryTemplate: stored.QueryTemplate,
		})
		issuedOutcome = &Outcome{
			Timestamp:      now.UTC(),
			Tenant:         stored.Tenant,
			ScopeHash:      stored.ScopeHash,
			Brain:          brain,
			TemplateHash:   stored.TemplateHash,
			Endpoint:       stored.Endpoint,
			WindowSec:      stored.WindowSec,
			StepSec:        stored.StepSec,
			PredictedScore: stored.PredictedScore,
			Outcome:        "issued",
			ExecDurationMs: stored.ExecDurationMs,
			TriggerReason:  "cache_warm",
		}
	}

	node := &l1Node{
		key:       key,
		entry:     stored,
		sizeBytes: size,
		expiresAt: now.Add(ttl),
	}
	elem := c.lru.PushFront(node)
	c.entries[key] = elem
	c.usedBytes += size
	c.obs.OnCacheGauge(TierL1, c.lru.Len(), c.usedBytes)
	c.mu.Unlock()

	if c.onOutcome != nil {
		if issuedOutcome != nil {
			c.onOutcome(*issuedOutcome)
		}
		for _, ev := range evictedOutcomes {
			c.onOutcome(ev)
		}
	}
	return nil
}

// PruneExpired evicts all expired entries and emits outcomes for unused prefetches.
func (c *L1Cache) PruneExpired() int {
	if c == nil {
		return 0
	}
	var outcomes []Outcome
	c.mu.Lock()
	removed := c.pruneExpiredLocked(c.Now(), &outcomes)
	c.obs.OnCacheGauge(TierL1, c.lru.Len(), c.usedBytes)
	c.mu.Unlock()

	if c.onOutcome != nil {
		for _, ev := range outcomes {
			c.onOutcome(ev)
		}
	}
	return removed
}

func (c *L1Cache) pruneExpiredLocked(now time.Time, outcomes *[]Outcome) int {
	removed := 0
	for elem := c.lru.Back(); elem != nil; {
		prev := elem.Prev()
		node := elem.Value.(*l1Node)
		if !now.Before(node.expiresAt) {
			if ev := c.evictElementLocked(elem, "ttl", now); ev != nil {
				*outcomes = append(*outcomes, *ev)
			}
			removed++
		}
		elem = prev
	}
	return removed
}

func (c *L1Cache) evictElementLocked(elem *list.Element, reason string, now time.Time) *Outcome {
	node := elem.Value.(*l1Node)
	c.lru.Remove(elem)
	delete(c.entries, node.key)
	c.usedBytes -= node.sizeBytes
	if c.usedBytes < 0 {
		c.usedBytes = 0
	}

	if reason != "replace" {
		c.evictions++
		c.obs.OnCacheEviction(TierL1, reason, node.entry.HitCount > 0)
	}

	if reason != "replace" && node.entry.Prefetched && node.entry.HitCount == 0 {
		brain := NonEmptyBrain(node.entry.Brain)
		c.obs.OnPrefetchJob(brain, "expired", reason)
		if node.entry.ExecDurationMs > 0 {
			c.obs.OnPrefetchWastedLatency(brain, float64(node.entry.ExecDurationMs)/1000.0)
		}
		c.recordEventLocked(eventRec{
			at:         now,
			tenant:     node.entry.Tenant,
			brain:      brain,
			kind:       "expired",
			durationMs: node.entry.ExecDurationMs,
		})
		c.updateHitRateLocked(node.entry.Tenant, brain, now)
		return &Outcome{
			Timestamp:      now.UTC(),
			Tenant:         node.entry.Tenant,
			ScopeHash:      node.entry.ScopeHash,
			Brain:          brain,
			TemplateHash:   node.entry.TemplateHash,
			Endpoint:       node.entry.Endpoint,
			WindowSec:      node.entry.WindowSec,
			StepSec:        node.entry.StepSec,
			PredictedScore: node.entry.PredictedScore,
			Outcome:        "expired",
			ExecDurationMs: node.entry.ExecDurationMs,
			TriggerReason:  reason,
		}
	}
	return nil
}

func (c *L1Cache) recordEventLocked(ev eventRec) {
	cutoff := ev.at.Add(-defaultOutcomeWindow)
	keep := 0
	for keep < len(c.events) && c.events[keep].at.Before(cutoff) {
		keep++
	}
	if keep > 0 {
		copy(c.events, c.events[keep:])
		c.events = c.events[:len(c.events)-keep]
	}
	c.events = append(c.events, ev)
}

func (c *L1Cache) updateHitRateLocked(tenant, brain string, now time.Time) {
	cutoff := now.Add(-defaultOutcomeWindow)
	var hits, expired int64
	for _, ev := range c.events {
		if ev.at.Before(cutoff) || ev.tenant != tenant || ev.brain != brain {
			continue
		}
		switch ev.kind {
		case ResultHitPrefetch:
			hits++
		case "expired":
			expired++
		}
	}
	if hits+expired > 0 {
		c.obs.OnPrefetchHitRate(tenant, brain, "15m", float64(hits)/float64(hits+expired))
	}
}

// NonEmptyBrain defaults an empty brain label to BrainHabit.
func NonEmptyBrain(brain string) string {
	b := strings.TrimSpace(brain)
	if b == "" {
		return BrainHabit
	}
	return b
}

func (c *L1Cache) Stats() StatsSnapshot {
	return c.StatsForTenant("")
}

func (c *L1Cache) StatsForTenant(tenant string) StatsSnapshot {
	if c == nil {
		return StatsSnapshot{
			Tiers:        map[string]TierStats{TierL1: {Enabled: false}},
			Brains:       map[string]BrainStats{},
			TopTemplates: []TopTemplate{},
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.Now()
	cutoff := now.Add(-defaultOutcomeWindow)
	var win WindowStats
	brains := map[string]BrainStats{
		BrainHabit:    {},
		BrainEventLLM: {},
	}
	tplMap := make(map[string]*TopTemplate)

	for _, ev := range c.events {
		if ev.at.Before(cutoff) {
			continue
		}
		if tenant != "" && ev.tenant != tenant {
			continue
		}
		switch ev.kind {
		case ResultHitNormal:
			win.HitsNormal++
		case ResultHitPrefetch:
			win.HitsPrefetch++
			win.SavedLatencyMs += ev.durationMs
			b := brains[ev.brain]
			b.Hits++
			brains[ev.brain] = b
			if ev.templateHash != "" {
				tpl, ok := tplMap[ev.templateHash]
				if !ok {
					tpl = &TopTemplate{
						TemplateHash:  ev.templateHash,
						QueryTemplate: ev.queryTemplate,
						Brain:         ev.brain,
					}
					tplMap[ev.templateHash] = tpl
				}
				tpl.HitsPrefetch++
				tpl.SavedMs += ev.durationMs
				if tpl.HitsPrefetch > 0 {
					tpl.AvgDurationMs = tpl.SavedMs / tpl.HitsPrefetch
				}
			}
		case ResultMiss:
			win.Misses++
		case "expired":
			win.ExpiredUnused++
			win.WastedLatencyMs += ev.durationMs
		case "issued":
			b := brains[ev.brain]
			b.Issued++
			brains[ev.brain] = b
		}
	}

	totalLookups := win.HitsNormal + win.HitsPrefetch + win.Misses
	if totalLookups > 0 {
		win.OverallHitRate = float64(win.HitsNormal+win.HitsPrefetch) / float64(totalLookups)
	}
	if win.HitsPrefetch+win.ExpiredUnused > 0 {
		win.PrefetchPrecision = float64(win.HitsPrefetch) / float64(win.HitsPrefetch+win.ExpiredUnused)
	}
	for name, b := range brains {
		if b.Issued > 0 {
			b.Precision = float64(b.Hits) / float64(b.Issued)
			if b.Precision > 1 {
				b.Precision = 1
			}
			brains[name] = b
		}
	}

	top := make([]TopTemplate, 0, len(tplMap))
	for _, tpl := range tplMap {
		top = append(top, *tpl)
	}
	sort.Slice(top, func(i, j int) bool {
		if top[i].SavedMs != top[j].SavedMs {
			return top[i].SavedMs > top[j].SavedMs
		}
		if top[i].HitsPrefetch != top[j].HitsPrefetch {
			return top[i].HitsPrefetch > top[j].HitsPrefetch
		}
		return top[i].TemplateHash < top[j].TemplateHash
	})
	if len(top) > maxTrackedTopTemplates {
		top = top[:maxTrackedTopTemplates]
	}

	entriesCount := c.lru.Len()
	usedBytes := c.usedBytes
	if tenant != "" {
		entriesCount = 0
		usedBytes = 0
		for elem := c.lru.Front(); elem != nil; elem = elem.Next() {
			node := elem.Value.(*l1Node)
			if node.entry.Tenant == tenant {
				entriesCount++
				usedBytes += node.sizeBytes
			}
		}
	}

	return StatsSnapshot{
		Window15m: win,
		Tiers: map[string]TierStats{
			TierL1: {
				Enabled:   true,
				Entries:   entriesCount,
				UsedBytes: usedBytes,
				MaxBytes:  c.maxBytes,
				Evictions: c.evictions,
			},
			TierL2: {
				Enabled: false,
				Backend: "valkey",
			},
		},
		Brains:       brains,
		TopTemplates: top,
	}
}
