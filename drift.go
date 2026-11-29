package prefetcher

import (
	"sync"
	"time"
)

const (
	StateHealthy            = "HEALTHY"
	StateThrottled          = "DRIFT_THROTTLED"
	StateShadowRecovery     = "SHADOW_RECOVERY"
	StatePausedBackpressure = "PAUSED_BACKPRESSURE"

	defaultDriftMinHitRate         = 0.40
	defaultShadowRecoveryHitRate   = 0.55
	defaultNormalPrefetchBudget    = 20
	defaultThrottledPrefetchBudget = 5
	defaultDriftMinSamples         = 20
	defaultShadowMinSamples        = 5
	defaultBaselineDropDelta       = 0.15
	maxTrackedDriftEvents          = 20
	maxTrackedRecentMisses         = 10
)

// DriftEvent records a transition in the self-learning drift state machine.
type DriftEvent struct {
	Timestamp     time.Time `json:"timestamp"`
	Tenant        string    `json:"tenant"`
	FromState     string    `json:"fromState"`
	ToState       string    `json:"toState"`
	Reason        string    `json:"reason"`
	HitRate       float64   `json:"hitRate"`
	ModelRevision string    `json:"modelRevision,omitempty"`
}

// RecentMissRecord captures wrong predictions vs actual queries for Brain 2.
type RecentMissRecord struct {
	Timestamp time.Time `json:"timestamp"`
	Tenant    string    `json:"tenant"`
	Predicted []string  `json:"predicted"`
	Actual    []string  `json:"actual"`
}

// DriftSnapshot is a read-only snapshot of a tenant's drift and adaptation state.
type DriftSnapshot struct {
	State           string             `json:"state"`
	HalfLifeDays    float64            `json:"halfLifeDays"`
	ActiveBudget    int                `json:"activeBudget"`
	BaselineHitRate float64            `json:"baselineHitRate"`
	ModelRevision   string             `json:"modelRevision"`
	ShadowPassCount int                `json:"shadowPassCount"`
	RecentEvents    []DriftEvent       `json:"recentEvents"`
	RecentMisses    []RecentMissRecord `json:"recentMisses"`
}

// DriftDecision returns the current adaptive knobs and whether Brain 1/2 should refit.
type DriftDecision struct {
	State         string
	PreviousState string
	ActiveBudget  int
	HalfLifeDays  float64
	TriggerRefit  bool
	ShadowOnly    bool
	Transitioned  bool
	Reason        string
}

type tenantDrift struct {
	state           string
	prePauseState   string
	halfLifeDays    float64
	activeBudget    int
	baselineHitRate float64
	modelRevision   string
	shadowPassCount int
	recentEvents    []DriftEvent
	recentMisses    []RecentMissRecord
}

// DriftWatcher monitors rolling prefetch precision and manages automatic
// throttling, fast re-learning, and shadow-mode recovery per tenant.
type DriftWatcher struct {
	mu              sync.Mutex
	minHitRate      float64
	recoveryHitRate float64
	obs             Observer
	tenants         map[string]*tenantDrift
}

// NewDriftWatcher constructs a DriftWatcher with explicit hit-rate thresholds.
func NewDriftWatcher(minHitRate, recoveryHitRate float64) *DriftWatcher {
	return NewDriftWatcherWithObserver(minHitRate, recoveryHitRate, nil)
}

// NewDriftWatcherWithObserver constructs a DriftWatcher with an optional Observer.
func NewDriftWatcherWithObserver(minHitRate, recoveryHitRate float64, obs Observer) *DriftWatcher {
	if minHitRate <= 0 {
		minHitRate = defaultDriftMinHitRate
	}
	if recoveryHitRate <= 0 {
		recoveryHitRate = defaultShadowRecoveryHitRate
	}
	if obs == nil {
		obs = NoopObserver{}
	}
	return &DriftWatcher{
		minHitRate:      minHitRate,
		recoveryHitRate: recoveryHitRate,
		obs:             obs,
		tenants:         make(map[string]*tenantDrift),
	}
}

func (w *DriftWatcher) getOrInitLocked(tenant string) *tenantDrift {
	if tenant == "" {
		tenant = "default"
	}
	e, ok := w.tenants[tenant]
	if !ok {
		e = &tenantDrift{
			state:        StateHealthy,
			halfLifeDays: DefaultHabitHalfLifeDays,
			activeBudget: defaultNormalPrefetchBudget,
		}
		w.tenants[tenant] = e
	}
	return e
}

// DriftStateValue encodes a drift state string as a numeric gauge value.
func DriftStateValue(state string) float64 {
	switch state {
	case StateThrottled:
		return 1
	case StateShadowRecovery:
		return 2
	case StatePausedBackpressure:
		return 3
	default:
		return 0
	}
}

func (w *DriftWatcher) Evaluate(tenant string, win WindowStats, shadowHitRate float64, shadowSamples int, backpressure bool, now time.Time) DriftDecision {
	if w == nil {
		return DriftDecision{
			State:        StateHealthy,
			ActiveBudget: defaultNormalPrefetchBudget,
			HalfLifeDays: DefaultHabitHalfLifeDays,
		}
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if tenant == "" {
		tenant = "default"
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	e := w.getOrInitLocked(tenant)
	prev := e.state
	decision := DriftDecision{
		PreviousState: prev,
		State:         prev,
		ActiveBudget:  e.activeBudget,
		HalfLifeDays:  e.halfLifeDays,
	}

	if backpressure {
		if e.state != StatePausedBackpressure {
			e.prePauseState = e.state
			e.state = StatePausedBackpressure
			decision.State = e.state
			decision.Transitioned = true
			decision.Reason = "backpressure"
			w.appendEventLocked(e, tenant, prev, e.state, "backend backpressure tripped", win.PrefetchPrecision, now)
		}
		decision.ActiveBudget = 0
		w.obs.OnDriftState(tenant, DriftStateValue(e.state))
		return decision
	}

	if e.state == StatePausedBackpressure {
		restore := e.prePauseState
		if restore == "" || restore == StatePausedBackpressure {
			restore = StateHealthy
		}
		e.state = restore
		e.prePauseState = ""
		decision.State = e.state
		decision.Transitioned = true
		decision.Reason = "backpressure_cleared"
		w.appendEventLocked(e, tenant, prev, e.state, "backend load normalized", win.PrefetchPrecision, now)
		prev = e.state
	}

	totalOutcomes := win.HitsPrefetch + win.ExpiredUnused
	switch e.state {
	case StateHealthy:
		if totalOutcomes >= defaultDriftMinSamples {
			if e.baselineHitRate == 0 {
				e.baselineHitRate = win.PrefetchPrecision
			} else if win.PrefetchPrecision >= w.minHitRate {
				e.baselineHitRate = 0.8*e.baselineHitRate + 0.2*win.PrefetchPrecision
			}
			dropExceeded := e.baselineHitRate > 0 && (e.baselineHitRate-win.PrefetchPrecision) > defaultBaselineDropDelta
			if win.PrefetchPrecision < w.minHitRate || dropExceeded {
				reason := "hit_rate_below_floor"
				if dropExceeded && win.PrefetchPrecision >= w.minHitRate {
					reason = "hit_rate_drop_from_baseline"
				}
				e.state = StateThrottled
				e.activeBudget = defaultThrottledPrefetchBudget
				e.halfLifeDays = 2.0
				e.shadowPassCount = 0
				decision.State = e.state
				decision.ActiveBudget = e.activeBudget
				decision.HalfLifeDays = e.halfLifeDays
				decision.TriggerRefit = true
				decision.Transitioned = true
				decision.Reason = reason
				w.appendEventLocked(e, tenant, prev, e.state, reason, win.PrefetchPrecision, now)
			}
		}

	case StateThrottled:
		decision.TriggerRefit = true
		decision.ActiveBudget = e.activeBudget
		decision.HalfLifeDays = e.halfLifeDays

	case StateShadowRecovery:
		decision.ShadowOnly = true
		if shadowSamples >= defaultShadowMinSamples {
			if shadowHitRate >= w.recoveryHitRate {
				e.shadowPassCount++
				if e.shadowPassCount >= 2 {
					e.state = StateHealthy
					e.activeBudget = defaultNormalPrefetchBudget
					e.halfLifeDays = DefaultHabitHalfLifeDays
					e.baselineHitRate = shadowHitRate
					e.shadowPassCount = 0
					decision.State = e.state
					decision.ActiveBudget = e.activeBudget
					decision.HalfLifeDays = e.halfLifeDays
					decision.ShadowOnly = false
					decision.Transitioned = true
					decision.Reason = "shadow_recovery_passed"
					w.appendEventLocked(e, tenant, prev, e.state, "shadow recovery passed (2 consecutive windows)", shadowHitRate, now)
				}
			} else {
				e.shadowPassCount = 0
				e.state = StateThrottled
				e.activeBudget = defaultThrottledPrefetchBudget
				e.halfLifeDays = 2.0
				decision.State = e.state
				decision.ActiveBudget = e.activeBudget
				decision.HalfLifeDays = e.halfLifeDays
				decision.TriggerRefit = true
				decision.ShadowOnly = false
				decision.Transitioned = true
				decision.Reason = "shadow_recovery_failed"
				w.appendEventLocked(e, tenant, prev, e.state, "shadow recovery below threshold", shadowHitRate, now)
			}
		}
	}

	w.obs.OnDriftState(tenant, DriftStateValue(e.state))
	return decision
}

func (w *DriftWatcher) MarkRefitComplete(tenant, modelRevision string, now time.Time) {
	if w == nil {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if tenant == "" {
		tenant = "default"
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	e := w.getOrInitLocked(tenant)
	if modelRevision != "" {
		e.modelRevision = modelRevision
	}
	if e.state == StateThrottled {
		prev := e.state
		e.state = StateShadowRecovery
		e.shadowPassCount = 0
		w.appendEventLocked(e, tenant, prev, e.state, "refit complete; entering shadow recovery", 0, now)
		w.obs.OnDriftState(tenant, DriftStateValue(e.state))
	}
}

func (w *DriftWatcher) RecordMiss(tenant string, predicted, actual []string, now time.Time) {
	if w == nil {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if tenant == "" {
		tenant = "default"
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	e := w.getOrInitLocked(tenant)
	rec := RecentMissRecord{
		Timestamp: now.UTC(),
		Tenant:    tenant,
		Predicted: append([]string(nil), predicted...),
		Actual:    append([]string(nil), actual...),
	}
	e.recentMisses = append(e.recentMisses, rec)
	if len(e.recentMisses) > maxTrackedRecentMisses {
		e.recentMisses = e.recentMisses[len(e.recentMisses)-maxTrackedRecentMisses:]
	}
}

func (w *DriftWatcher) Snapshot(tenant string) DriftSnapshot {
	if w == nil {
		return DriftSnapshot{
			State:        StateHealthy,
			HalfLifeDays: DefaultHabitHalfLifeDays,
			ActiveBudget: defaultNormalPrefetchBudget,
			RecentEvents: []DriftEvent{},
			RecentMisses: []RecentMissRecord{},
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	if tenant != "" {
		e, ok := w.tenants[tenant]
		if !ok {
			return DriftSnapshot{
				State:        StateHealthy,
				HalfLifeDays: DefaultHabitHalfLifeDays,
				ActiveBudget: defaultNormalPrefetchBudget,
				RecentEvents: []DriftEvent{},
				RecentMisses: []RecentMissRecord{},
			}
		}
		return copyDriftSnapshot(e)
	}

	out := DriftSnapshot{
		State:        StateHealthy,
		HalfLifeDays: DefaultHabitHalfLifeDays,
		ActiveBudget: defaultNormalPrefetchBudget,
		RecentEvents: []DriftEvent{},
		RecentMisses: []RecentMissRecord{},
	}
	worstScore := -1.0
	for _, e := range w.tenants {
		s := DriftStateValue(e.state)
		if s > worstScore {
			worstScore = s
			out.State = e.state
			out.HalfLifeDays = e.halfLifeDays
			out.ActiveBudget = e.activeBudget
			out.BaselineHitRate = e.baselineHitRate
			out.ModelRevision = e.modelRevision
			out.ShadowPassCount = e.shadowPassCount
		}
		out.RecentEvents = append(out.RecentEvents, e.recentEvents...)
	}
	if len(out.RecentEvents) > maxTrackedDriftEvents {
		out.RecentEvents = out.RecentEvents[len(out.RecentEvents)-maxTrackedDriftEvents:]
	}
	return out
}

func copyDriftSnapshot(e *tenantDrift) DriftSnapshot {
	events := append([]DriftEvent(nil), e.recentEvents...)
	misses := append([]RecentMissRecord(nil), e.recentMisses...)
	if events == nil {
		events = []DriftEvent{}
	}
	if misses == nil {
		misses = []RecentMissRecord{}
	}
	return DriftSnapshot{
		State:           e.state,
		HalfLifeDays:    e.halfLifeDays,
		ActiveBudget:    e.activeBudget,
		BaselineHitRate: e.baselineHitRate,
		ModelRevision:   e.modelRevision,
		ShadowPassCount: e.shadowPassCount,
		RecentEvents:    events,
		RecentMisses:    misses,
	}
}

func (w *DriftWatcher) appendEventLocked(e *tenantDrift, tenant, fromState, toState, reason string, hitRate float64, now time.Time) {
	e.recentEvents = append(e.recentEvents, DriftEvent{
		Timestamp:     now.UTC(),
		Tenant:        tenant,
		FromState:     fromState,
		ToState:       toState,
		Reason:        reason,
		HitRate:       hitRate,
		ModelRevision: e.modelRevision,
	})
	if len(e.recentEvents) > maxTrackedDriftEvents {
		e.recentEvents = e.recentEvents[len(e.recentEvents)-maxTrackedDriftEvents:]
	}
}
