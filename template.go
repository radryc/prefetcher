package prefetcher

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var canonicalWindowBuckets = []int64{60, 300, 900, 3600, 21600, 86400, 604800}

var (
	uuidLiteralPattern  = regexp.MustCompile(`(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b`)
	hexLiteralPattern   = regexp.MustCompile(`(?i)\b[0-9a-f]{16,}\b`)
	emailLiteralPattern = regexp.MustCompile(`[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}`)
	bearerSecretPattern = regexp.MustCompile(`(?i)(bearer\s+|token=|password=|secret=|api_key=)([^\s"'&,;]+)`)
	whitespacePattern   = regexp.MustCompile(`\s+`)
)

// RedactLiterals scrubs secrets, emails, UUIDs, and long hex tokens from a
// query string or matcher literal.
func RedactLiterals(value string) string {
	out := bearerSecretPattern.ReplaceAllString(value, "${1}<REDACTED>")
	out = emailLiteralPattern.ReplaceAllString(out, "<EMAIL>")
	out = uuidLiteralPattern.ReplaceAllString(out, "<ID>")
	out = hexLiteralPattern.ReplaceAllString(out, "<ID>")
	return out
}

// CollapseAndRedact trims, collapses whitespace, and scrubs high-cardinality
// and sensitive literals.
func CollapseAndRedact(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	return RedactLiterals(whitespacePattern.ReplaceAllString(trimmed, " "))
}

// SnapWindowSec snaps a query range duration to the nearest canonical bucket
// in seconds. Non-positive durations return 0 (instant queries).
func SnapWindowSec(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	sec := int64(d.Round(time.Second) / time.Second)
	if sec <= 0 {
		return canonicalWindowBuckets[0]
	}
	best := canonicalWindowBuckets[0]
	bestDist := absInt64(sec - best)
	for _, candidate := range canonicalWindowBuckets[1:] {
		dist := absInt64(sec - candidate)
		if dist < bestDist {
			best = candidate
			bestDist = dist
		}
	}
	return best
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

// BucketAndTTL returns the timestamp-alignment grid and cache TTL for a
// canonicalized query window duration.
func BucketAndTTL(windowSec int64) (bucket time.Duration, ttl time.Duration) {
	switch {
	case windowSec <= 3600:
		return 15 * time.Second, 30 * time.Second
	case windowSec <= 86400:
		return 60 * time.Second, 120 * time.Second
	default:
		return 300 * time.Second, 300 * time.Second
	}
}

// ComputeTemplateHash returns a 16-hex-character deterministic hash for a
// normalized query template, endpoint, window bucket, and evaluation step.
func ComputeTemplateHash(endpoint, template string, windowSec, stepSec int64) string {
	sum := sha256.Sum256([]byte(
		endpoint + "\x00" +
			template + "\x00" +
			strconv.FormatInt(windowSec, 10) + "\x00" +
			strconv.FormatInt(stepSec, 10),
	))
	return hex.EncodeToString(sum[:8])
}

// HashScope returns a 16-hex-character deterministic hash of scopeKey.
func HashScope(scopeKey string) string {
	sum := sha256.Sum256([]byte(scopeKey))
	return hex.EncodeToString(sum[:8])
}

// BuildCacheKey constructs a bucket-aligned, tenant-and-scope-isolated cache
// key for evaluated query responses.
func BuildCacheKey(prefix, tenant, endpoint, templateHash string, from, to time.Time, windowSec, stepSec int64, scopeKey string) string {
	if prefix == "" {
		prefix = "metrics"
	}
	bucket, _ := BucketAndTTL(windowSec)
	fromBucket := from.UTC().Truncate(bucket).Format(time.RFC3339)
	toBucket := ""
	if !to.IsZero() {
		toBucket = to.UTC().Truncate(bucket).Format(time.RFC3339)
	}
	return prefix + "\x00" + tenant + "\x00" + endpoint + "\x00" + templateHash + "\x00" +
		fromBucket + "\x00" + toBucket + "\x00" + strconv.FormatInt(stepSec, 10) + "\x00" + scopeKey
}
