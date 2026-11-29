package prefetcher

import (
	"strings"
	"testing"
	"time"
)

func TestCollapseAndRedactAndBuckets(t *testing.T) {
	got := CollapseAndRedact("  SELECT * FROM events WHERE id=123e4567-e89b-12d3-a456-426614174000 AND token=secret123 AND owner=alice@example.com ")
	for _, leak := range []string{"123e4567", "secret123", "alice@example.com"} {
		if strings.Contains(got, leak) {
			t.Fatalf("leaked %q in %q", leak, got)
		}
	}
	if SnapWindowSec(55*time.Minute) != 3600 {
		t.Fatalf("expected 3600s snap")
	}
	b, ttl := BucketAndTTL(86400)
	if b != 60*time.Second || ttl != 120*time.Second {
		t.Fatalf("unexpected bucket/ttl: %v / %v", b, ttl)
	}
	t1 := time.Date(2026, 11, 29, 9, 0, 2, 0, time.UTC)
	t2 := time.Date(2026, 11, 29, 9, 0, 11, 0, time.UTC)
	k1 := BuildCacheKey("metrics", "t1", "/api/v1/query_range", ComputeTemplateHash("/api/v1/query_range", "up", 3600, 60), t1, t1.Add(time.Hour), 3600, 60, "s1")
	k2 := BuildCacheKey("metrics", "t1", "/api/v1/query_range", ComputeTemplateHash("/api/v1/query_range", "up", 3600, 60), t2, t2.Add(time.Hour), 3600, 60, "s1")
	if k1 != k2 {
		t.Fatalf("expected identical aligned keys: %q vs %q", k1, k2)
	}
}
