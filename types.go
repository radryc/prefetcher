package prefetcher

import (
	"context"
	"time"
)

const (
	BrainHabit    = "habit"
	BrainEventLLM = "event_llm"
	BrainShadow   = "shadow"

	TierL1 = "l1"
	TierL2 = "l2"

	ResultHitNormal   = "hit_normal"
	ResultHitPrefetch = "hit_prefetch"
	ResultMiss        = "miss"
	ResultBypass      = "bypass"
)

// Candidate describes a query template predicted to be needed soon.
type Candidate struct {
	Tenant        string  `json:"tenant"`
	Partition     string  `json:"partition,omitempty"`
	Intent        string  `json:"intent,omitempty"`
	Asset         string  `json:"asset,omitempty"`
	ScopeKey      string  `json:"scopeKey"`
	ScopeHash     string  `json:"scopeHash"`
	Endpoint      string  `json:"endpoint"`
	QueryTemplate string  `json:"queryTemplate"`
	TemplateHash  string  `json:"templateHash"`
	WindowSec     int64   `json:"windowSec"`
	StepSec       int64   `json:"stepSec"`
	Brain         string  `json:"brain"`
	Score         float64 `json:"score"`
	Confidence    float64 `json:"confidence"`
	Reason        string  `json:"reason"`
}

// BucketStat captures aggregated query template frequency and cost grouped by
// day-of-week and hour-of-day.
type BucketStat struct {
	TemplateHash  string    `json:"templateHash"`
	QueryTemplate string    `json:"queryTemplate"`
	Endpoint      string    `json:"endpoint"`
	WindowSec     int64     `json:"windowSec"`
	StepSec       int64     `json:"stepSec"`
	DayOfWeek     int       `json:"dayOfWeek"`
	HourOfDay     int       `json:"hourOfDay"`
	Hits          int64     `json:"hits"`
	AvgDurationMs float64   `json:"avgDurationMs"`
	LastSeen      time.Time `json:"lastSeen"`
}

// Transition captures an observed ordered pair (prev -> next) within a single
// investigation session window.
type Transition struct {
	FromTemplateHash string `json:"fromTemplateHash"`
	ToTemplateHash   string `json:"toTemplateHash"`
	ToQueryTemplate  string `json:"toQueryTemplate"`
	ToEndpoint       string `json:"toEndpoint"`
	ToWindowSec      int64  `json:"toWindowSec"`
	ToStepSec        int64  `json:"toStepSec"`
	Count            int64  `json:"count"`
}

// TemplateSummary describes a candidate template in Brain 2's closed menu.
type TemplateSummary struct {
	TemplateHash  string  `json:"templateHash"`
	QueryTemplate string  `json:"queryTemplate"`
	Endpoint      string  `json:"endpoint"`
	WindowSec     int64   `json:"windowSec"`
	StepSec       int64   `json:"stepSec"`
	Hits          int64   `json:"hits"`
	AvgDurationMs float64 `json:"avgDurationMs"`
}

// Outcome records a single issued, hit, expired, or skipped prefetch event.
type Outcome struct {
	Timestamp      time.Time `json:"timestamp"`
	Tenant         string    `json:"tenant"`
	ScopeHash      string    `json:"scopeHash"`
	Brain          string    `json:"brain"`
	TemplateHash   string    `json:"templateHash"`
	Endpoint       string    `json:"endpoint"`
	WindowSec      int64     `json:"windowSec"`
	StepSec        int64     `json:"stepSec"`
	PredictedScore float32   `json:"predictedScore"`
	Outcome        string    `json:"outcome"`
	ExecDurationMs int64     `json:"execDurationMs"`
	SavedMs        int64     `json:"savedMs"`
	TriggerReason  string    `json:"triggerReason"`
}

// OutcomeStat aggregates prefetch outcomes per brain and outcome kind.
type OutcomeStat struct {
	Brain        string `json:"brain"`
	Outcome      string `json:"outcome"`
	Count        int64  `json:"count"`
	TotalExecMs  int64  `json:"totalExecMs"`
	TotalSavedMs int64  `json:"totalSavedMs"`
}

// Store abstracts query-history analytics and prefetch outcome storage across
// backends (e.g., DuckDB/LogEngine, ClickHouse, Postgres).
type Store interface {
	BackendName() string
	QueryHistoryAggregates(ctx context.Context, tenant, scopeHash string, from, to time.Time) ([]BucketStat, error)
	QuerySessionTransitions(ctx context.Context, tenant, scopeHash string, from, to time.Time, maxGap time.Duration) ([]Transition, error)
	ListTopTemplates(ctx context.Context, tenant, scopeHash string, since time.Time, limit int) ([]TemplateSummary, error)
	WritePrefetchOutcome(ctx context.Context, outcome Outcome) error
	ReadPrefetchOutcomes(ctx context.Context, tenant string, from, to time.Time) ([]OutcomeStat, error)
}

// Observer receives telemetry callbacks from L1Cache, ValkeyCache, and
// DriftWatcher so callers can wire Prometheus or OpenTelemetry collectors
// without forcing external metric dependencies on this module.
type Observer interface {
	OnCacheRequest(tier, result string)
	OnCacheGauge(tier string, entries int, usedBytes int64)
	OnCacheEviction(tier, reason string, used bool)
	OnCacheOpDuration(tier, op string, d time.Duration)
	OnPrefetchJob(brain, outcome, reason string)
	OnPrefetchSavedLatency(brain string, seconds float64)
	OnPrefetchWastedLatency(brain string, seconds float64)
	OnPrefetchHitRate(tenant, brain, window string, rate float64)
	OnDriftState(tenant string, stateValue float64)
}

// NoopObserver is a default Observer that discards all telemetry callbacks.
type NoopObserver struct{}

func (NoopObserver) OnCacheRequest(string, string)                  {}
func (NoopObserver) OnCacheGauge(string, int, int64)                {}
func (NoopObserver) OnCacheEviction(string, string, bool)           {}
func (NoopObserver) OnCacheOpDuration(string, string, time.Duration) {}
func (NoopObserver) OnPrefetchJob(string, string, string)           {}
func (NoopObserver) OnPrefetchSavedLatency(string, float64)         {}
func (NoopObserver) OnPrefetchWastedLatency(string, float64)        {}
func (NoopObserver) OnPrefetchHitRate(string, string, string, float64) {}
func (NoopObserver) OnDriftState(string, float64)                   {}
