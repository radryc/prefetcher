package prefetcher

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	DefaultHabitHalfLifeDays = 14.0
	defaultHabitLookback     = 30 * 24 * time.Hour
	defaultTransitionWindow  = 14 * 24 * time.Hour
	defaultTransitionMaxGap  = 60 * time.Second
	defaultMinLatencyMs      = 50.0
	defaultMinProbability    = 0.05
)

// HabitTemplateEntry stores learned temporal weights for one query template.
type HabitTemplateEntry struct {
	TemplateHash   string             `json:"templateHash"`
	QueryTemplate  string             `json:"queryTemplate"`
	Endpoint       string             `json:"endpoint"`
	WindowSec      int64              `json:"windowSec"`
	StepSec        int64              `json:"stepSec"`
	AvgDurationMs  float64            `json:"avgDurationMs"`
	TotalWeight    float64            `json:"totalWeight"`
	SlotWeights    map[string]float64 `json:"slotWeights"`
	CalendarCounts map[string]float64 `json:"calendarCounts"`
	LastSeen       time.Time          `json:"lastSeen"`
}

// HabitTransitionEntry stores a 1st-order Markov transition P(to | from).
type HabitTransitionEntry struct {
	ToTemplateHash  string  `json:"toTemplateHash"`
	ToQueryTemplate string  `json:"toQueryTemplate"`
	ToEndpoint      string  `json:"toEndpoint"`
	ToWindowSec     int64   `json:"toWindowSec"`
	ToStepSec       int64   `json:"toStepSec"`
	Count           int64   `json:"count"`
	Probability     float64 `json:"probability"`
}

// HabitModelState is the serializable snapshot of Brain 1's fitted weights.
type HabitModelState struct {
	Revision     string                            `json:"revision"`
	UpdatedAt    time.Time                         `json:"updatedAt"`
	HalfLifeDays float64                           `json:"halfLifeDays"`
	Tenant       string                            `json:"tenant"`
	ScopeHash    string                            `json:"scopeHash"`
	TotalWeight  float64                           `json:"totalWeight"`
	Templates    map[string]HabitTemplateEntry     `json:"templates"`
	Transitions  map[string][]HabitTransitionEntry `json:"transitions"`
}

// ModelStateStore persists versioned predictor state snapshots with rollback.
type ModelStateStore interface {
	Save(ctx context.Context, key string, data []byte) (revision string, err error)
	Load(ctx context.Context, key string) (data []byte, revision string, err error)
	Rollback(ctx context.Context, key string) (revision string, err error)
}

// MemoryStateStore is an in-memory versioned ModelStateStore.
type MemoryStateStore struct {
	mu       sync.Mutex
	versions map[string][][]byte
	current  map[string]int
}

// NewMemoryStateStore creates an empty MemoryStateStore.
func NewMemoryStateStore() *MemoryStateStore {
	return &MemoryStateStore{
		versions: make(map[string][][]byte),
		current:  make(map[string]int),
	}
}

func (m *MemoryStateStore) Save(_ context.Context, key string, data []byte) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]byte, len(data))
	copy(cp, data)
	list := m.versions[key]
	if cur, ok := m.current[key]; ok && cur < len(list) {
		list = list[:cur]
	}
	list = append(list, cp)
	m.versions[key] = list
	m.current[key] = len(list)
	return fmt.Sprintf("v%d", len(list)), nil
}

func (m *MemoryStateStore) Load(_ context.Context, key string) ([]byte, string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.current[key]
	list := m.versions[key]
	if cur <= 0 || cur > len(list) {
		return nil, "", os.ErrNotExist
	}
	cp := make([]byte, len(list[cur-1]))
	copy(cp, list[cur-1])
	return cp, fmt.Sprintf("v%d", cur), nil
}

func (m *MemoryStateStore) Rollback(_ context.Context, key string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur := m.current[key]
	if cur <= 1 {
		return "", fmt.Errorf("model state %q has no previous revision to roll back to", key)
	}
	cur--
	m.current[key] = cur
	return fmt.Sprintf("v%d", cur), nil
}

// DiskStateStore stores versioned JSON revisions on disk with rollback support.
type DiskStateStore struct {
	mu  sync.Mutex
	dir string
}

// NewDiskStateStore creates a DiskStateStore rooted at dir.
func NewDiskStateStore(dir string) *DiskStateStore {
	return &DiskStateStore{dir: dir}
}

func (d *DiskStateStore) keyDir(key string) string {
	safe := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, key)
	if safe == "" {
		safe = "default"
	}
	return filepath.Join(d.dir, safe)
}

func (d *DiskStateStore) Save(_ context.Context, key string, data []byte) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	kdir := d.keyDir(key)
	if err := os.MkdirAll(kdir, 0o750); err != nil {
		return "", err
	}
	nextVer := d.maxVersionLocked(kdir) + 1
	rev := fmt.Sprintf("v%d", nextVer)
	if err := os.WriteFile(filepath.Join(kdir, rev+".json"), data, 0o600); err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(kdir, "current"), []byte(rev), 0o600); err != nil {
		return "", err
	}
	return rev, nil
}

func (d *DiskStateStore) Load(_ context.Context, key string) ([]byte, string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	kdir := d.keyDir(key)
	rawRev, err := os.ReadFile(filepath.Join(kdir, "current"))
	if err != nil {
		return nil, "", err
	}
	rev := strings.TrimSpace(string(rawRev))
	data, err := os.ReadFile(filepath.Join(kdir, rev+".json"))
	if err != nil {
		return nil, "", err
	}
	return data, rev, nil
}

func (d *DiskStateStore) Rollback(_ context.Context, key string) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	kdir := d.keyDir(key)
	rawRev, err := os.ReadFile(filepath.Join(kdir, "current"))
	if err != nil {
		return "", err
	}
	curStr := strings.TrimPrefix(strings.TrimSpace(string(rawRev)), "v")
	curNum, err := strconv.Atoi(curStr)
	if err != nil || curNum <= 1 {
		return "", fmt.Errorf("model state %q has no previous revision to roll back to", key)
	}
	prevRev := fmt.Sprintf("v%d", curNum-1)
	if _, err := os.Stat(filepath.Join(kdir, prevRev+".json")); err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(kdir, "current"), []byte(prevRev), 0o600); err != nil {
		return "", err
	}
	return prevRev, nil
}

func (d *DiskStateStore) maxVersionLocked(kdir string) int {
	entries, err := os.ReadDir(kdir)
	if err != nil {
		return 0
	}
	maxV := 0
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "v") || !strings.HasSuffix(name, ".json") {
			continue
		}
		numStr := strings.TrimSuffix(strings.TrimPrefix(name, "v"), ".json")
		if v, err := strconv.Atoi(numStr); err == nil && v > maxV {
			maxV = v
		}
	}
	return maxV
}

// HabitEngine is Brain 1: fast online habit and next-click predictor.
type HabitEngine struct{}

func (e *HabitEngine) Fit(ctx context.Context, store Store, tenant, scopeHash string, now time.Time, halfLifeDays float64) (HabitModelState, error) {
	if store == nil {
		return HabitModelState{}, fmt.Errorf("habit engine: store is nil")
	}
	if halfLifeDays <= 0 {
		halfLifeDays = DefaultHabitHalfLifeDays
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	aggs, err := store.QueryHistoryAggregates(ctx, tenant, scopeHash, now.Add(-defaultHabitLookback), now)
	if err != nil {
		return HabitModelState{}, err
	}
	trs, err := store.QuerySessionTransitions(ctx, tenant, scopeHash, now.Add(-defaultTransitionWindow), now, defaultTransitionMaxGap)
	if err != nil {
		return HabitModelState{}, err
	}

	state := HabitModelState{
		UpdatedAt:    now.UTC(),
		HalfLifeDays: halfLifeDays,
		Tenant:       tenant,
		ScopeHash:    scopeHash,
		Templates:    make(map[string]HabitTemplateEntry),
		Transitions:  make(map[string][]HabitTransitionEntry),
	}

	for _, agg := range aggs {
		if agg.TemplateHash == "" || agg.Hits <= 0 {
			continue
		}
		lastSeen := agg.LastSeen
		if lastSeen.IsZero() {
			lastSeen = now
		}
		ageDays := now.Sub(lastSeen).Hours() / 24.0
		if ageDays < 0 {
			ageDays = 0
		}
		decay := math.Pow(2.0, -ageDays/halfLifeDays)
		weight := float64(agg.Hits) * decay

		entry, ok := state.Templates[agg.TemplateHash]
		if !ok {
			entry = HabitTemplateEntry{
				TemplateHash:   agg.TemplateHash,
				QueryTemplate:  agg.QueryTemplate,
				Endpoint:       agg.Endpoint,
				WindowSec:      agg.WindowSec,
				StepSec:        agg.StepSec,
				SlotWeights:    make(map[string]float64),
				CalendarCounts: make(map[string]float64),
			}
		}

		prevW := entry.TotalWeight
		entry.TotalWeight = prevW + weight
		if entry.TotalWeight > 0 {
			entry.AvgDurationMs = (entry.AvgDurationMs*prevW + agg.AvgDurationMs*weight) / entry.TotalWeight
		}
		if lastSeen.After(entry.LastSeen) {
			entry.LastSeen = lastSeen
		}

		slotKey := fmt.Sprintf("%d:%d", agg.DayOfWeek, agg.HourOfDay)
		entry.SlotWeights[slotKey] += weight
		for _, flag := range CalendarFlagsFor(lastSeen) {
			entry.CalendarCounts[flag] += weight
		}

		state.Templates[agg.TemplateHash] = entry
		state.TotalWeight += weight
	}

	fromTotals := make(map[string]int64)
	for _, tr := range trs {
		if tr.FromTemplateHash == "" || tr.ToTemplateHash == "" || tr.Count <= 0 {
			continue
		}
		fromTotals[tr.FromTemplateHash] += tr.Count
	}
	for _, tr := range trs {
		total := fromTotals[tr.FromTemplateHash]
		if total <= 0 || tr.Count <= 0 {
			continue
		}
		state.Transitions[tr.FromTemplateHash] = append(state.Transitions[tr.FromTemplateHash], HabitTransitionEntry{
			ToTemplateHash:  tr.ToTemplateHash,
			ToQueryTemplate: tr.ToQueryTemplate,
			ToEndpoint:      tr.ToEndpoint,
			ToWindowSec:     tr.ToWindowSec,
			ToStepSec:       tr.ToStepSec,
			Count:           tr.Count,
			Probability:     float64(tr.Count) / float64(total),
		})
	}
	for from, list := range state.Transitions {
		sort.Slice(list, func(i, j int) bool {
			if list[i].Probability != list[j].Probability {
				return list[i].Probability > list[j].Probability
			}
			return list[i].ToTemplateHash < list[j].ToTemplateHash
		})
		state.Transitions[from] = list
	}
	return state, nil
}

func (e *HabitEngine) PredictScheduled(state HabitModelState, now time.Time, topK int, minLatencyMs, minProb float64) []Candidate {
	if len(state.Templates) == 0 || state.TotalWeight <= 0 || topK <= 0 {
		return nil
	}
	if minLatencyMs <= 0 {
		minLatencyMs = defaultMinLatencyMs
	}
	if minProb <= 0 {
		minProb = defaultMinProbability
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	slotKey := fmt.Sprintf("%d:%d", int(now.UTC().Weekday()), now.UTC().Hour())
	flags := CalendarFlagsFor(now.UTC())

	var totalSlotWeight float64
	for _, tpl := range state.Templates {
		totalSlotWeight += tpl.SlotWeights[slotKey]
	}

	candidates := make([]Candidate, 0, len(state.Templates))
	for _, tpl := range state.Templates {
		if tpl.AvgDurationMs < minLatencyMs {
			continue
		}
		baseProb := tpl.TotalWeight / state.TotalWeight
		slotProb := baseProb
		if totalSlotWeight > 0 {
			slotProb = tpl.SlotWeights[slotKey] / totalSlotWeight
		}
		prob := 0.7*slotProb + 0.3*baseProb

		calBoost := 1.0
		for _, f := range flags {
			if tpl.CalendarCounts[f] > 0 && tpl.TotalWeight > 0 {
				calBoost += 0.25 * (tpl.CalendarCounts[f] / tpl.TotalWeight)
			}
		}
		prob = math.Min(1.0, prob*calBoost)
		if prob < minProb {
			continue
		}

		costPenalty := 1.0
		if tpl.WindowSec > 86400 {
			costPenalty = 0.75
		}
		score := prob * tpl.AvgDurationMs * costPenalty

		reason := "habit_slot"
		if len(flags) > 0 && tpl.CalendarCounts[flags[0]] > 0 {
			reason = "habit_" + flags[0]
		}
		candidates = append(candidates, Candidate{
			Tenant:        state.Tenant,
			ScopeHash:     state.ScopeHash,
			Endpoint:      tpl.Endpoint,
			QueryTemplate: tpl.QueryTemplate,
			TemplateHash:  tpl.TemplateHash,
			WindowSec:     tpl.WindowSec,
			StepSec:       tpl.StepSec,
			Brain:         BrainHabit,
			Score:         score,
			Confidence:    prob,
			Reason:        reason,
		})
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Score != candidates[j].Score {
			return candidates[i].Score > candidates[j].Score
		}
		return candidates[i].TemplateHash < candidates[j].TemplateHash
	})
	if len(candidates) > topK {
		candidates = candidates[:topK]
	}
	return candidates
}

func (e *HabitEngine) PredictNextClick(state HabitModelState, currentTemplateHash string, topK int, minProb float64) []Candidate {
	if currentTemplateHash == "" || topK <= 0 {
		return nil
	}
	if minProb <= 0 {
		minProb = 0.35
	}
	list := state.Transitions[currentTemplateHash]
	if len(list) == 0 {
		return nil
	}
	out := make([]Candidate, 0, len(list))
	for _, tr := range list {
		if tr.Probability < minProb {
			continue
		}
		avgMs := 100.0
		if tpl, ok := state.Templates[tr.ToTemplateHash]; ok && tpl.AvgDurationMs > 0 {
			avgMs = tpl.AvgDurationMs
		}
		out = append(out, Candidate{
			Tenant:        state.Tenant,
			ScopeHash:     state.ScopeHash,
			Endpoint:      tr.ToEndpoint,
			QueryTemplate: tr.ToQueryTemplate,
			TemplateHash:  tr.ToTemplateHash,
			WindowSec:     tr.ToWindowSec,
			StepSec:       tr.ToStepSec,
			Brain:         BrainHabit,
			Score:         tr.Probability * avgMs,
			Confidence:    tr.Probability,
			Reason:        "next_click",
		})
		if len(out) >= topK {
			break
		}
	}
	return out
}

// CalendarFlagsFor returns active calendar boundary labels for t in UTC.
func CalendarFlagsFor(t time.Time) []string {
	u := t.UTC()
	var flags []string
	switch u.Weekday() {
	case time.Monday:
		flags = append(flags, "monday")
	case time.Saturday, time.Sunday:
		flags = append(flags, "weekend")
	}
	day := u.Day()
	if day <= 3 {
		flags = append(flags, "month_start")
	}
	lastDay := time.Date(u.Year(), u.Month()+1, 0, 0, 0, 0, 0, time.UTC).Day()
	if day >= lastDay-2 {
		flags = append(flags, "month_end")
	}
	return flags
}

// SaveHabitState serializes and saves state into store, setting state.Revision.
func SaveHabitState(ctx context.Context, store ModelStateStore, key string, state *HabitModelState) (string, error) {
	if store == nil || state == nil {
		return "", nil
	}
	raw, err := json.Marshal(state)
	if err != nil {
		return "", err
	}
	rev, err := store.Save(ctx, key, raw)
	if err != nil {
		return "", err
	}
	state.Revision = rev
	return rev, nil
}
