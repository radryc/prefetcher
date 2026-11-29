# prefetcher — Self-Learning Two-Brain Predictive Query Cache

> Standalone zero-dependency Go library + lightweight Python Event-LLM planner for predictive query caching (used by **Strata**, and drop-in usable with any PromQL, SQL, ClickHouse, DuckDB, or analytics proxy).

`prefetcher` turns query audit logs into a drift-aware, closed-loop predictive cache:

- **Brain 1 — Fast Habit Engine (`HabitEngine`, pure Go, $0 token cost)**: learns time-of-day, day-of-week, month-boundary (`month_start` / `month_end`), exponential recency decay ($w = 2^{-\Delta t / H}$), and 1st-order Markov "next-click" transitions, ranking by `P(needed) * avg_duration_ms`.
- **Brain 2 — Event LLM (`python/prefetcher`, pluggable local/external/hybrid)**: wakes up on alerts, deployments, and drift events using **closed-menu grounding** so the model selects only observed template IDs and can never hallucinate broken or unbounded queries.
- **Closed-Loop Drift Watcher (`DriftWatcher`)**: tracks rolling precision and saved vs. wasted latency, driving `HEALTHY -> DRIFT_THROTTLED -> SHADOW_RECOVERY -> HEALTHY` (plus `PAUSED_BACKPRESSURE`).
- **Tiered Cache (`L1Cache` + `ValkeyCache`)**: byte-bounded in-memory LRU L1 plus a zero-dependency RESP2 Valkey (or Redis-compatible) L2 client that fails open on network errors.
- **Versioned Model State (`MemoryStateStore` / `DiskStateStore`)**: snapshot and roll back learned weights across restarts.

## Quickstart (Go)

```bash
go test -race ./...
```

```go
package main

import (
	"context"
	"time"

	"github.com/radryc/prefetcher"
)

func main() {
	l1 := prefetcher.NewL1Cache(256<<20, 512<<10, nil, nil)
	watcher := prefetcher.NewDriftWatcher(0.40, 0.55)
	engine := &prefetcher.HabitEngine{}

	_ = l1
	_ = watcher
	_ = engine
	_ = context.Background()
	_ = time.Now()
}
```

## Quickstart (Python — Brain 2 Closed-Menu Event LLM)

```bash
PYTHONPATH=python pytest -q python/tests
```

## License

Apache License 2.0 — see [LICENSE](LICENSE).
