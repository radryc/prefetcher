package prefetcher

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestValkeyCachePingSetGetAndFailOpen(t *testing.T) {
	if _, _, err := ParseValkeyAddress("", ""); err == nil {
		t.Fatal("expected error on empty url")
	}
	if addr, pw, err := ParseValkeyAddress("redis://cache.local", "p1"); err != nil || addr != "cache.local:6379" || pw != "p1" {
		t.Fatalf("unexpected parse: addr=%q pw=%q err=%v", addr, pw, err)
	}
	if addr, _, err := ParseValkeyAddress("127.0.0.1:6380", ""); err != nil || addr != "127.0.0.1:6380" {
		t.Fatalf("unexpected host:port parse: addr=%q err=%v", addr, err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var mu sync.Mutex
	store := map[string]string{}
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
					_, _ = fmt.Sscanf(line, "*%d", &n)
					args := make([]string, 0, n)
					for i := 0; i < n; i++ {
						v, err := ReadRESPValue(r)
						if err != nil {
							return
						}
						b, _ := v.([]byte)
						args = append(args, string(b))
					}
					switch strings.ToUpper(args[0]) {
					case "AUTH", "SET":
						if strings.ToUpper(args[0]) == "SET" {
							mu.Lock()
							store[args[1]] = args[2]
							mu.Unlock()
						}
						_, _ = w.WriteString("+OK\r\n")
					case "PING":
						_, _ = w.WriteString("+PONG\r\n")
					case "GET":
						mu.Lock()
						val, ok := store[args[1]]
						mu.Unlock()
						if !ok {
							_, _ = w.WriteString("$-1\r\n")
						} else {
							_, _ = fmt.Fprintf(w, "$%d\r\n%s\r\n", len(val), val)
						}
					}
					_ = w.Flush()
				}
			}(conn)
		}
	}()

	l2, err := NewValkeyCache("valkey://:pw@"+ln.Addr().String(), "", 1024, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, hit, _ := l2.Get(context.Background(), "missing"); hit {
		t.Fatal("expected miss")
	}
	if err := l2.Set(context.Background(), "k1", &CachedEntry{Payload: []byte("ok"), Prefetched: true}, 30*time.Second); err != nil {
		t.Fatalf("Set failed: %v", err)
	}
	// Oversized bypass
	_ = l2.Set(context.Background(), "big", &CachedEntry{Payload: make([]byte, 2048)}, 30*time.Second)

	got, rem, hit, err := l2.Get(context.Background(), "k1")
	if err != nil || !hit || !got.Prefetched || rem <= 0 {
		t.Fatalf("Get failed: got=%+v rem=%v hit=%v err=%v", got, rem, hit, err)
	}
	if ts := l2.TierStats(context.Background()); !ts.Connected || !ts.Enabled {
		t.Fatalf("expected connected TierStats, got %+v", ts)
	}

	// Fail open on unreachable endpoint
	bad, _ := NewValkeyCache("127.0.0.1:1", "", 1024, nil)
	bad.Timeout = 40 * time.Millisecond
	if _, _, hit, err := bad.Get(context.Background(), "k1"); err == nil || hit {
		t.Fatalf("expected fail-open miss on unreachable server")
	}
	if ts := bad.TierStats(context.Background()); ts.Connected {
		t.Fatalf("expected Connected=false on unreachable server")
	}
}
