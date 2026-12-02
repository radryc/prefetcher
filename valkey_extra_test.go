package prefetcher

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

// startRESPTestServer runs a minimal RESP2 server whose replies are produced by
// handler. It is torn down with the test.
func startRESPTestServer(t *testing.T, handler func(args []string) string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				r := bufio.NewReader(c)
				w := bufio.NewWriter(c)
				for {
					line, err := r.ReadString('\n')
					if err != nil || !strings.HasPrefix(line, "*") {
						return
					}
					var n int
					if _, err := fmt.Sscanf(line, "*%d", &n); err != nil {
						return
					}
					args := make([]string, 0, n)
					for i := 0; i < n; i++ {
						v, err := ReadRESPValue(r)
						if err != nil {
							return
						}
						b, _ := v.([]byte)
						args = append(args, string(b))
					}
					reply := handler(args)
					if reply != "" {
						_, _ = w.WriteString(reply)
						_ = w.Flush()
					}
				}
			}(conn)
		}
	}()
	return "valkey://" + ln.Addr().String()
}

// startClosingServer accepts a connection and immediately resets it.
func startClosingServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			if tc, ok := conn.(*net.TCPConn); ok {
				_ = tc.SetLinger(0)
			}
			_ = conn.Close()
		}
	}()
	return "valkey://" + ln.Addr().String()
}

func TestParseValkeyAddressEdges(t *testing.T) {
	if _, _, err := ParseValkeyAddress("   ", ""); err == nil {
		t.Fatal("expected error for blank url")
	}
	if _, _, err := ParseValkeyAddress("://bad", ""); err == nil {
		t.Fatal("expected error for invalid url")
	}
	if _, _, err := ParseValkeyAddress("redis://", ""); err == nil {
		t.Fatal("expected error for missing host")
	}
	addr, pw, err := ParseValkeyAddress("cache.local", "fallback")
	if err != nil || addr != "cache.local:6379" || pw != "fallback" {
		t.Fatalf("bare host parse: addr=%q pw=%q err=%v", addr, pw, err)
	}
	addr, pw, err = ParseValkeyAddress("redis://user:secret@host:1234", "fallback")
	if err != nil || addr != "host:1234" || pw != "secret" {
		t.Fatalf("url credentials parse: addr=%q pw=%q err=%v", addr, pw, err)
	}

	if _, err := NewValkeyCache("://bad", "", 0, nil); err == nil {
		t.Fatal("expected NewValkeyCache error for invalid url")
	}
	c, err := NewValkeyCache("127.0.0.1:1", "", 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if c.maxEntryBytes != 512*1024 {
		t.Fatalf("expected default maxEntryBytes, got %d", c.maxEntryBytes)
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }

func TestRESPHelpers(t *testing.T) {
	var buf bytes.Buffer
	bw := bufio.NewWriter(&buf)
	if err := WriteRESPCommand(bw, "SET", "k", "v"); err != nil {
		t.Fatal(err)
	}
	if err := bw.Flush(); err != nil {
		t.Fatal(err)
	}
	want := "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"
	if got := buf.String(); got != want {
		t.Fatalf("unexpected RESP command: %q", got)
	}

	// Pre-filled buffer forces the next write to flush into a failing writer.
	bw2 := bufio.NewWriterSize(failingWriter{}, 8)
	if _, err := bw2.Write(make([]byte, 8)); err != nil {
		t.Fatal(err)
	}
	if err := WriteRESPCommand(bw2, "PING"); err == nil {
		t.Fatal("expected error writing command header")
	}

	// A large argument exceeds the buffer and fails while writing the bulk payload.
	bw3 := bufio.NewWriterSize(failingWriter{}, 8)
	if err := WriteRESPCommand(bw3, strings.Repeat("x", 20)); err == nil {
		t.Fatal("expected error writing bulk argument")
	}

	readCases := []struct {
		name    string
		input   string
		want    any
		wantErr bool
	}{
		{"eof", "", nil, true},
		{"short", "\r\n", nil, true},
		{"simple", "+OK\r\n", "OK", false},
		{"error", "-boom\r\n", nil, true},
		{"integer", ":42\r\n", int64(42), false},
		{"bad integer", ":xx\r\n", nil, true},
		{"bad bulk length", "$x\r\n", nil, true},
		{"null bulk", "$-1\r\n", nil, false},
		{"truncated bulk", "$5\r\nab", nil, true},
		{"unsupported", "?z\r\n", nil, true},
	}
	for _, tc := range readCases {
		got, err := ReadRESPValue(bufio.NewReader(strings.NewReader(tc.input)))
		if tc.wantErr {
			if err == nil {
				t.Fatalf("%s: expected error, got %v", tc.name, got)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.name, err)
		}
		switch want := tc.want.(type) {
		case int64:
			if got != want {
				t.Fatalf("%s: got %v want %v", tc.name, got, want)
			}
		case string:
			if got != want {
				t.Fatalf("%s: got %v want %v", tc.name, got, want)
			}
		default:
			if got != nil {
				t.Fatalf("%s: expected nil, got %v", tc.name, got)
			}
		}
	}
}

func TestValkeyGetValidationResponses(t *testing.T) {
	expired := `{"entry":{"Payload":"eA=="},"expiresAtUnixMs":1}`
	cases := []struct {
		name string
		body string
	}{
		{"simple-string", "+OK\r\n"},
		{"empty-bulk", "$0\r\n\r\n"},
		{"invalid-json", "$3\r\nabc\r\n"},
		{"expired", fmt.Sprintf("$%d\r\n%s\r\n", len(expired), expired)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			url := startRESPTestServer(t, func([]string) string { return tc.body })
			c, err := NewValkeyCache(url, "", 1024, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, hit, err := c.Get(context.Background(), "k"); err != nil || hit {
				t.Fatalf("expected miss, got hit=%v err=%v", hit, err)
			}
		})
	}
}

func TestValkeyPingUnexpectedResponse(t *testing.T) {
	url := startRESPTestServer(t, func(args []string) string {
		if len(args) > 0 && strings.EqualFold(args[0], "PING") {
			return "+NOPE\r\n"
		}
		return "+OK\r\n"
	})
	c, err := NewValkeyCache(url, "", 1024, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Ping(context.Background()); err == nil {
		t.Fatal("expected error for unexpected PING response")
	}
}

func TestValkeySetTTLFloorAndTimeoutDefault(t *testing.T) {
	url := startRESPTestServer(t, func(args []string) string {
		if len(args) > 0 && strings.EqualFold(args[0], "SET") {
			return "+OK\r\n"
		}
		return "+PONG\r\n"
	})
	c, err := NewValkeyCache(url, "", 1024, nil)
	if err != nil {
		t.Fatal(err)
	}
	c.Timeout = 0 // exercises the default-timeout path
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if _, err := c.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	// Sub-second TTL is floored to one second.
	if err := c.Set(context.Background(), "k", &CachedEntry{Payload: []byte("v")}, 500*time.Millisecond); err != nil {
		t.Fatalf("set with sub-second ttl: %v", err)
	}
}

func TestValkeyAuthErrorPropagates(t *testing.T) {
	url := startRESPTestServer(t, func(args []string) string {
		if len(args) > 0 && strings.EqualFold(args[0], "AUTH") {
			return "-ERR invalid password\r\n"
		}
		return "+OK\r\n"
	})
	c, err := NewValkeyCache(url, "pw", 1024, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, hit, err := c.Get(context.Background(), "k"); err == nil || hit {
		t.Fatalf("expected auth failure, got hit=%v err=%v", hit, err)
	}
}

func TestValkeyCommandErrorAndClosedConnection(t *testing.T) {
	url := startRESPTestServer(t, func(args []string) string {
		if len(args) > 0 && strings.EqualFold(args[0], "GET") {
			return "-ERR get failed\r\n"
		}
		return "+OK\r\n"
	})
	c, err := NewValkeyCache(url, "", 1024, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, hit, err := c.Get(context.Background(), "k"); err == nil || hit {
		t.Fatalf("expected command error, got hit=%v err=%v", hit, err)
	}

	closed := startClosingServer(t)
	c2, err := NewValkeyCache(closed, "", 1024, nil)
	if err != nil {
		t.Fatal(err)
	}
	c2.Timeout = 200 * time.Millisecond
	if _, _, hit, err := c2.Get(context.Background(), "k"); err == nil || hit {
		t.Fatalf("expected error on closed connection, got hit=%v err=%v", hit, err)
	}
}

// startSilentServer accepts a connection but never reads from it, so large
// client writes block until their deadline fires.
func startSilentServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	t.Cleanup(func() {
		close(stop)
		_ = ln.Close()
	})
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		<-stop
		_ = conn.Close()
	}()
	return "valkey://" + ln.Addr().String()
}

func TestValkeyWriteFailurePaths(t *testing.T) {
	// Oversized AUTH password fails while writing the command itself.
	authURL := startSilentServer(t)
	authCache, err := NewValkeyCache(authURL, strings.Repeat("p", 1<<20), 1<<26, nil)
	if err != nil {
		t.Fatal(err)
	}
	authCache.Timeout = 100 * time.Millisecond
	if _, _, _, err := authCache.Get(context.Background(), "k"); err == nil {
		t.Fatal("expected AUTH write failure")
	}

	// Oversized SET payload fails inside WriteRESPCommand for the main command.
	setURL := startSilentServer(t)
	setCache, err := NewValkeyCache(setURL, "", 1<<26, nil)
	if err != nil {
		t.Fatal(err)
	}
	setCache.Timeout = 100 * time.Millisecond
	// Prevent compression of the payload: JSON base64 expands 8MB past any
	// plausible socket send buffer.
	if err := setCache.Set(context.Background(), "k", &CachedEntry{Payload: make([]byte, 8<<20)}, time.Minute); err == nil {
		t.Fatal("expected SET write failure")
	}
}

func TestValkeyNilAndUnconfigured(t *testing.T) {
	ctx := context.Background()
	var c *ValkeyCache
	if _, _, hit, err := c.Get(ctx, "k"); hit || err != nil {
		t.Fatalf("nil get: hit=%v err=%v", hit, err)
	}
	if err := c.Set(ctx, "k", &CachedEntry{}, time.Second); err != nil {
		t.Fatalf("nil set: %v", err)
	}
	if ts := c.TierStats(ctx); ts.Enabled {
		t.Fatalf("expected disabled nil tier stats, got %+v", ts)
	}
	if _, _, err := c.doCommand(ctx, "PING"); err == nil {
		t.Fatal("expected nil receiver doCommand error")
	}
	empty := &ValkeyCache{}
	if _, _, err := empty.doCommand(ctx, "PING"); err == nil {
		t.Fatal("expected unconfigured doCommand error")
	}
}
