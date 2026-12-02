package prefetcher

import (
	"strings"
	"testing"
	"time"
)

func TestTemplateEdgeCases(t *testing.T) {
	if got := CollapseAndRedact("   \t\n "); got != "" {
		t.Fatalf("expected empty collapse, got %q", got)
	}

	if got := SnapWindowSec(0); got != 0 {
		t.Fatalf("expected 0 for zero window, got %d", got)
	}
	if got := SnapWindowSec(-time.Minute); got != 0 {
		t.Fatalf("expected 0 for negative window, got %d", got)
	}
	// A positive duration that rounds below one second snaps to the first bucket.
	if got := SnapWindowSec(100 * time.Millisecond); got != canonicalWindowBuckets[0] {
		t.Fatalf("expected first canonical bucket, got %d", got)
	}

	bucket, ttl := BucketAndTTL(86401)
	if bucket != 300*time.Second || ttl != 300*time.Second {
		t.Fatalf("expected long-window bucket/ttl, got %v / %v", bucket, ttl)
	}

	if got := HashScope("tenant/scope"); len(got) != 16 {
		t.Fatalf("expected 16-hex-character scope hash, got %q", got)
	}
	if HashScope("a") == HashScope("b") {
		t.Fatal("expected distinct scope hashes")
	}

	from := time.Date(2026, 12, 7, 9, 0, 0, 0, time.UTC)
	key := BuildCacheKey("", "t1", "/api", "h1", from, time.Time{}, 3600, 60, "s1")
	if !strings.HasPrefix(key, "metrics\x00") {
		t.Fatalf("expected default metrics prefix, got %q", key)
	}
	if !strings.HasSuffix(key, "\x00s1") {
		t.Fatalf("expected scope suffix, got %q", key)
	}
	if strings.Count(key, "\x00") != 7 {
		t.Fatalf("expected seven separators, got %q", key)
	}
}
