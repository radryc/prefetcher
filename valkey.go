package prefetcher

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultValkeyPort       = "6379"
	defaultValkeyTimeout    = 750 * time.Millisecond
	defaultValkeyL2MaxBytes = 256 * 1024 * 1024
)

type valkeyEnvelope struct {
	Entry           *CachedEntry `json:"entry"`
	ExpiresAtUnixMs int64        `json:"expiresAtUnixMs"`
}

// ValkeyCache is a zero-dependency RESP2 Valkey (or Redis-compatible) L2 cache.
// Network errors fail open so callers fall back to storage without blocking.
type ValkeyCache struct {
	addr          string
	password      string
	Timeout       time.Duration
	maxEntryBytes int
	maxBytes      int64
	obs           Observer

	mu          sync.Mutex
	connected   bool
	lastLatency float64
}

// ParseValkeyAddress parses valkey://[:pass@]host[:port], redis://..., or host[:port].
func ParseValkeyAddress(rawURL, fallbackPass string) (addr, password string, err error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return "", "", errors.New("empty valkey url")
	}
	password = strings.TrimSpace(fallbackPass)
	if strings.Contains(trimmed, "://") {
		u, parseErr := url.Parse(trimmed)
		if parseErr != nil {
			return "", "", fmt.Errorf("parse valkey url: %w", parseErr)
		}
		if u.User != nil {
			if p, ok := u.User.Password(); ok && p != "" {
				password = p
			}
		}
		host := u.Hostname()
		if host == "" {
			return "", "", errors.New("valkey url missing host")
		}
		port := u.Port()
		if port == "" {
			port = defaultValkeyPort
		}
		return net.JoinHostPort(host, port), password, nil
	}
	if _, _, splitErr := net.SplitHostPort(trimmed); splitErr == nil {
		return trimmed, password, nil
	}
	return net.JoinHostPort(trimmed, defaultValkeyPort), password, nil
}

// NewValkeyCache constructs a ValkeyCache from URL, optional password, maxEntryBytes, and Observer.
func NewValkeyCache(rawURL, fallbackPass string, maxEntryBytes int, obs Observer) (*ValkeyCache, error) {
	addr, pass, err := ParseValkeyAddress(rawURL, fallbackPass)
	if err != nil {
		return nil, err
	}
	if maxEntryBytes <= 0 {
		maxEntryBytes = 512 * 1024
	}
	if obs == nil {
		obs = NoopObserver{}
	}
	return &ValkeyCache{
		addr:          addr,
		password:      pass,
		Timeout:       defaultValkeyTimeout,
		maxEntryBytes: maxEntryBytes,
		maxBytes:      defaultValkeyL2MaxBytes,
		obs:           obs,
	}, nil
}

func (c *ValkeyCache) doCommand(ctx context.Context, args ...string) (any, time.Duration, error) {
	if c == nil || c.addr == "" {
		return nil, 0, errors.New("valkey l2 not configured")
	}
	start := time.Now()
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = defaultValkeyTimeout
	}
	dialer := net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, "tcp", c.addr)
	if err != nil {
		c.setStatus(false, 0)
		return nil, 0, err
	}
	defer conn.Close()

	deadline := time.Now().Add(timeout)
	if dl, ok := ctx.Deadline(); ok && dl.Before(deadline) {
		deadline = dl
	}
	_ = conn.SetDeadline(deadline)

	rw := bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(conn))
	if c.password != "" {
		if err := WriteRESPCommand(rw.Writer, "AUTH", c.password); err != nil {
			c.setStatus(false, 0)
			return nil, 0, err
		}
		if err := rw.Writer.Flush(); err != nil {
			c.setStatus(false, 0)
			return nil, 0, err
		}
		if _, err := ReadRESPValue(rw.Reader); err != nil {
			c.setStatus(false, 0)
			return nil, 0, err
		}
	}

	if err := WriteRESPCommand(rw.Writer, args...); err != nil {
		c.setStatus(false, 0)
		return nil, 0, err
	}
	if err := rw.Writer.Flush(); err != nil {
		c.setStatus(false, 0)
		return nil, 0, err
	}
	val, err := ReadRESPValue(rw.Reader)
	dur := time.Since(start)
	if err != nil {
		c.setStatus(false, 0)
		return nil, dur, err
	}
	c.setStatus(true, float64(dur.Microseconds())/1000.0)
	return val, dur, nil
}

func (c *ValkeyCache) setStatus(connected bool, latencyMs float64) {
	c.mu.Lock()
	c.connected = connected
	if connected {
		c.lastLatency = latencyMs
	}
	c.mu.Unlock()
}

// Ping checks Valkey reachability and updates latency telemetry.
func (c *ValkeyCache) Ping(ctx context.Context) (time.Duration, error) {
	val, dur, err := c.doCommand(ctx, "PING")
	if err != nil {
		return dur, err
	}
	if s, ok := val.(string); !ok || !strings.EqualFold(s, "PONG") {
		return dur, fmt.Errorf("unexpected PING response: %v", val)
	}
	return dur, nil
}

// Get fetches a CachedEntry and its remaining TTL from Valkey L2.
func (c *ValkeyCache) Get(ctx context.Context, key string) (*CachedEntry, time.Duration, bool, error) {
	if c == nil {
		return nil, 0, false, nil
	}
	val, dur, err := c.doCommand(ctx, "GET", key)
	c.obs.OnCacheOpDuration(TierL2, "get", dur)
	if err != nil {
		return nil, 0, false, err
	}
	if val == nil {
		c.obs.OnCacheRequest(TierL2, ResultMiss)
		return nil, 0, false, nil
	}
	raw, ok := val.([]byte)
	if !ok || len(raw) == 0 {
		c.obs.OnCacheRequest(TierL2, ResultMiss)
		return nil, 0, false, nil
	}
	var rec valkeyEnvelope
	if err := json.Unmarshal(raw, &rec); err != nil || rec.Entry == nil {
		c.obs.OnCacheRequest(TierL2, ResultMiss)
		return nil, 0, false, nil
	}
	remTTL := time.Until(time.UnixMilli(rec.ExpiresAtUnixMs))
	if remTTL <= 0 {
		c.obs.OnCacheRequest(TierL2, ResultMiss)
		return nil, 0, false, nil
	}
	resKind := ResultHitNormal
	if rec.Entry.Prefetched {
		resKind = ResultHitPrefetch
	}
	c.obs.OnCacheRequest(TierL2, resKind)
	return CloneCachedEntry(rec.Entry), remTTL, true, nil
}

// Set writes a CachedEntry to Valkey L2 with EX TTL.
func (c *ValkeyCache) Set(ctx context.Context, key string, entry *CachedEntry, ttl time.Duration) error {
	if c == nil || entry == nil || ttl <= 0 {
		return nil
	}
	rec := valkeyEnvelope{
		Entry:           CloneCachedEntry(entry),
		ExpiresAtUnixMs: time.Now().Add(ttl).UnixMilli(),
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	if len(raw) > c.maxEntryBytes {
		c.obs.OnCacheRequest(TierL2, ResultBypass)
		return nil
	}
	ttlSec := int(ttl.Seconds())
	if ttlSec < 1 {
		ttlSec = 1
	}
	_, dur, err := c.doCommand(ctx, "SET", key, string(raw), "EX", strconv.Itoa(ttlSec))
	c.obs.OnCacheOpDuration(TierL2, "set", dur)
	return err
}

// TierStats probes Valkey reachability and returns L2 TierStats.
func (c *ValkeyCache) TierStats(ctx context.Context) TierStats {
	if c == nil {
		return TierStats{Enabled: false, Backend: "valkey"}
	}
	_, _ = c.Ping(ctx)
	c.mu.Lock()
	connected := c.connected
	latencyMs := c.lastLatency
	c.mu.Unlock()
	return TierStats{
		Enabled:   true,
		Backend:   "valkey",
		Connected: connected,
		LatencyMs: latencyMs,
		MaxBytes:  c.maxBytes,
	}
}

// WriteRESPCommand writes an array of bulk strings in RESP2 wire format.
func WriteRESPCommand(w *bufio.Writer, args ...string) error {
	if _, err := fmt.Fprintf(w, "*%d\r\n", len(args)); err != nil {
		return err
	}
	for _, arg := range args {
		if _, err := fmt.Fprintf(w, "$%d\r\n%s\r\n", len(arg), arg); err != nil {
			return err
		}
	}
	return nil
}

// ReadRESPValue reads a single RESP2 reply (+simple, -error, :int, $bulk).
func ReadRESPValue(r *bufio.Reader) (any, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 3 {
		return nil, fmt.Errorf("invalid RESP line %q", line)
	}
	prefix := line[0]
	payload := strings.TrimSuffix(strings.TrimSuffix(line[1:], "\n"), "\r")
	switch prefix {
	case '+':
		return payload, nil
	case '-':
		return nil, errors.New("valkey error: " + payload)
	case ':':
		return strconv.ParseInt(payload, 10, 64)
	case '$':
		n, err := strconv.Atoi(payload)
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		return buf[:n], nil
	default:
		return nil, fmt.Errorf("unsupported RESP type %q", prefix)
	}
}
