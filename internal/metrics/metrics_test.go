package metrics

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// TestHandlerRendersExpectedSeries asserts the registry exports each
// pgmqtt_* series we promise plus a Go runtime metric. Catches accidental
// renames / removals in the New() registration list.
func TestHandlerRendersExpectedSeries(t *testing.T) {
	m := New()
	m.Connections.Set(3)
	m.PublishesTotal.WithLabelValues("1").Inc()
	m.QuotaExceededTotal.Inc()
	m.RateLimitedTotal.Add(2)
	m.DeliveriesInflight.WithLabelValues("queued").Set(0)
	m.ObservePublishStage("total", 5*time.Millisecond)
	m.ObservePublishStage("tx_commit", 30*time.Millisecond)

	srv := httptest.NewServer(m.Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatalf("scrape: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	out := string(body)

	want := []string{
		"pgmqtt_connections",
		"pgmqtt_publishes_total",
		"pgmqtt_deliveries_inflight",
		"pgmqtt_takeovers_total",
		"pgmqtt_dead_brokers_handled_total",
		"pgmqtt_sessions_expired_total",
		"pgmqtt_wills_fired_total",
		"pgmqtt_will_publish_failed_total",
		"pgmqtt_wills_overdue",
		"pgmqtt_quota_exceeded_total",
		"pgmqtt_rate_limited_total",
		"pgmqtt_ip_limiter_evictions_total",
		"pgmqtt_publish_seconds_bucket",
		"pgmqtt_publish_seconds_count",
		"pgmqtt_publish_seconds_sum",
		"go_goroutines",
	}
	for _, w := range want {
		if !strings.Contains(out, w) {
			t.Errorf("/metrics missing %q", w)
		}
	}
	if !strings.Contains(out, `pgmqtt_publishes_total{qos="1"} 1`) {
		t.Errorf("publishes_total{qos=1} not rendered: %s", out)
	}
}

// TestHandlerMergesExtraGatherers asserts AddGatherer surfaces metrics from
// a foreign registry (the controller-runtime use case) on /metrics. We use
// a stand-in registry rather than depending on controller-runtime here so
// the metrics package stays free of that import.
func TestHandlerMergesExtraGatherers(t *testing.T) {
	m := New()

	extra := prometheus.NewRegistry()
	foreign := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "controller_runtime_reconcile_total_test",
		Help: "Stand-in for a metric owned by an external registry.",
	})
	extra.MustRegister(foreign)
	foreign.Inc()
	m.AddGatherer(extra)

	srv := httptest.NewServer(m.Handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatalf("scrape: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	out := string(body)

	// Both our pgmqtt_* series and the merged-in foreign metric must render.
	if !strings.Contains(out, "pgmqtt_connections") {
		t.Errorf("local series missing: %s", out)
	}
	if !strings.Contains(out, "controller_runtime_reconcile_total_test") {
		t.Errorf("merged gatherer series missing: %s", out)
	}
	if !strings.Contains(out, "controller_runtime_reconcile_total_test 1") {
		t.Errorf("merged gatherer value missing: %s", out)
	}
}

// TestServeBindsAndShutsDown verifies Serve listens on the supplied address,
// answers /metrics, and exits cleanly when the context is cancelled. The
// server lifecycle is what the operator actually depends on; the registry
// content is exercised in the test above.
func TestServeBindsAndShutsDown(t *testing.T) {
	m := New()

	// Pick a free port up-front; pass it to Serve and check the URL works.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- m.Serve(ctx, addr, nil) }()

	// Poll briefly for the server to bind.
	deadline := time.Now().Add(2 * time.Second)
	var resp *http.Response
	for time.Now().Before(deadline) {
		resp, err = http.Get("http://" + addr + "/metrics")
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("metrics never bound: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("metrics status: %d", resp.StatusCode)
	}

	// Cancel context; Serve should return ErrServerClosed-ish.
	cancel()
	select {
	case err := <-errCh:
		// http.Server.ListenAndServe returns http.ErrServerClosed after
		// Shutdown — Serve wraps that with no annotation so we expect
		// either ErrServerClosed or nil.
		if err != nil && err != http.ErrServerClosed {
			t.Fatalf("unexpected serve error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Serve did not exit after ctx cancel")
	}
}

type okPinger struct{}

func (okPinger) Ping(context.Context) error { return nil }

// smallSendBufListener shrinks each accepted connection's send buffer so
// that a client that stops reading blocks the server's write after a few
// kB, as a remote one would, instead of after the megabytes loopback
// buffers by default.
type smallSendBufListener struct{ net.Listener }

func (l smallSendBufListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		_ = c.(*net.TCPConn).SetWriteBuffer(4096)
	}
	return c, err
}

func TestServeClosesConnectionsThatMakeNoProgress(t *testing.T) {
	const n = 100
	lim := serverLimits{read: time.Second, write: 2 * time.Second, idle: time.Second}
	const slack = 5 * time.Second

	m := New()
	// Over 1 MB of /metrics body, so that an unread response cannot sit
	// whole in the client's receive buffer.
	filler := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "filler_total"}, []string{"pad"})
	m.Reg.MustRegister(filler)
	for i := 0; i < 5000; i++ {
		filler.WithLabelValues(fmt.Sprintf("%0200d", i)).Inc()
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serve(ctx, smallSendBufListener{ln}, m.mux(okPinger{}), lim) }()
	defer func() {
		cancel()
		<-done
	}()

	send := func(request string) net.Conn {
		t.Helper()
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		t.Cleanup(func() { _ = c.Close() })
		if _, err := io.WriteString(c, request); err != nil {
			t.Fatalf("write request: %v", err)
		}
		return c
	}

	var idle, bodyless, stalled []net.Conn
	for i := 0; i < n; i++ {
		c := send("GET /healthz/live HTTP/1.1\r\nHost: x\r\n\r\n")
		_ = c.SetReadDeadline(time.Now().Add(slack))
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		idle = append(idle, c)
	}
	// net/http waits for a declared body before it answers, even when the
	// handler never reads it.
	for i := 0; i < n; i++ {
		bodyless = append(bodyless, send("GET /healthz/live HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\n"))
	}
	stallStart := time.Now()
	for i := 0; i < n; i++ {
		stalled = append(stalled, send("GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n"))
	}

	client := &http.Client{Timeout: slack, Transport: &http.Transport{DisableKeepAlives: true}}
	status := func(path string) int {
		t.Helper()
		resp, err := client.Get("http://" + addr + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}

	for _, path := range []string{"/healthz/live", "/healthz/ready"} {
		if got := status(path); got != http.StatusOK {
			t.Errorf("%s while connections are held: status %d, want 200", path, got)
		}
	}
	if time.Since(stallStart) < lim.write/2 {
		if got := status("/metrics"); got != http.StatusServiceUnavailable {
			t.Errorf("/metrics with %d scrapes stalled: status %d, want 503", n, got)
		}
		for _, path := range []string{"/healthz/live", "/healthz/ready"} {
			if got := status(path); got != http.StatusOK {
				t.Errorf("%s while scrapes are stalled: status %d, want 200", path, got)
			}
		}
	} else {
		t.Logf("too slow to observe the stalled scrapes before the write timeout; skipping the 503 check")
	}

	expectClosed := func(name string, conns []net.Conn, by time.Time) {
		t.Helper()
		open := 0
		for _, c := range conns {
			_ = c.SetReadDeadline(by)
			if _, err := io.Copy(io.Discard, c); errors.Is(err, os.ErrDeadlineExceeded) {
				open++
			}
		}
		if open > 0 {
			t.Errorf("%s: %d of %d connections still open", name, open, len(conns))
		}
	}
	expectClosed("idle keep-alive", idle, time.Now().Add(lim.idle+slack))
	expectClosed("declared body never sent", bodyless, time.Now().Add(lim.read+slack))

	by := stallStart.Add(lim.write + lim.idle + slack)
	open, complete, truncated := 0, 0, 0
	// Reading from the stalled connections before the server gave up on
	// them would let the scrapes finish; the slots coming free says it did.
	for status("/metrics") != http.StatusOK {
		if time.Now().After(by) {
			t.Fatalf("/metrics still refuses scrapes %v after %d stalled", time.Since(stallStart), n)
		}
		time.Sleep(50 * time.Millisecond)
	}
	type outcome struct {
		raw []byte
		err error
	}
	outcomes := make([]outcome, n)
	var wg sync.WaitGroup
	for i, c := range stalled {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = c.SetReadDeadline(by)
			raw, err := io.ReadAll(c)
			outcomes[i] = outcome{raw, err}
		}()
	}
	wg.Wait()
	for _, o := range outcomes {
		if errors.Is(o.err, os.ErrDeadlineExceeded) {
			open++
			continue
		}
		resp, err := http.ReadResponse(bufio.NewReader(bytes.NewReader(o.raw)), nil)
		if err != nil {
			truncated++
			continue
		}
		_, err = io.Copy(io.Discard, resp.Body)
		switch {
		case resp.StatusCode != http.StatusOK:
		case err != nil:
			truncated++
		default:
			complete++
		}
	}
	if open > 0 {
		t.Errorf("unread /metrics: %d of %d connections still open", open, n)
	}
	if complete > 0 {
		t.Errorf("unread /metrics: %d scrapes ran to completion; the write timeout cut none of them off", complete)
	}
	if truncated == 0 || truncated > maxScrapesInFlight {
		t.Errorf("unread /metrics: %d scrapes were cut off mid-body, want 1..%d", truncated, maxScrapesInFlight)
	}
}

func TestDefaultServerLimitsLeaveNoTimeoutUnset(t *testing.T) {
	lim := defaultServerLimits
	if lim.read <= 0 || lim.write <= 0 || lim.idle <= 0 {
		t.Fatalf("a zero limit means no timeout: %+v", lim)
	}
}
