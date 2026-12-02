package prefetcher

import (
	"testing"
	"time"
)

func TestNoopObserverIsCallable(t *testing.T) {
	var obs Observer = NoopObserver{}
	obs.OnCacheRequest(TierL1, ResultHitNormal)
	obs.OnCacheGauge(TierL1, 1, 2)
	obs.OnCacheEviction(TierL1, "lru", true)
	obs.OnCacheOpDuration(TierL1, "get", time.Millisecond)
	obs.OnPrefetchJob(BrainHabit, "issued", "test")
	obs.OnPrefetchSavedLatency(BrainHabit, 1.5)
	obs.OnPrefetchWastedLatency(BrainHabit, 2.5)
	obs.OnPrefetchHitRate("t1", BrainHabit, "15m", 0.9)
	obs.OnDriftState("t1", 0)
}
