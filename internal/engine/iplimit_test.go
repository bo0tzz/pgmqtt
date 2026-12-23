package engine

import (
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock returns a Now() function reading from an *atomic.Int64 of unix
// nanos, so tests can advance virtual time without sleeping. Each test
// constructs its own clock to avoid state leakage.
type fakeClock struct{ ns atomic.Int64 }

func newFakeClock(start time.Time) *fakeClock {
	c := &fakeClock{}
	c.ns.Store(start.UnixNano())
	return c
}

func (c *fakeClock) Now() time.Time     { return time.Unix(0, c.ns.Load()) }
func (c *fakeClock) Advance(d time.Duration) { c.ns.Add(int64(d)) }

func newTestLimiter(t *testing.T, connectsPerSec, authFailuresPerMin int) (*ipLimiter, *fakeClock) {
	t.Helper()
	clk := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	// Build via the no-GC constructor so tests can mutate nowFunc /
	// gcIdle without racing the production sweep goroutine. Tests drive
	// gcOnce directly when they need eviction.
	l := newIPLimiterNoGC(connectsPerSec, authFailuresPerMin)
	l.nowFunc = clk.Now
	l.gcIdle = 100 * time.Millisecond
	l.gcInterval = 10 * time.Millisecond
	return l, clk
}

func TestIPLimiter_ConnectRate(t *testing.T) {
	l, clk := newTestLimiter(t, 5, 0)
	const ip = "203.0.113.1:54321"
	for i := 0; i < 5; i++ {
		if !l.allowConnect(ip) {
			t.Fatalf("connect %d: want allow, got reject", i+1)
		}
	}
	if l.allowConnect(ip) {
		t.Fatalf("connect 6: want reject, got allow")
	}
	// Refill a full second's worth of tokens; should be back to 5 burst.
	clk.Advance(1 * time.Second)
	for i := 0; i < 5; i++ {
		if !l.allowConnect(ip) {
			t.Fatalf("post-refill connect %d: want allow, got reject", i+1)
		}
	}
	if l.allowConnect(ip) {
		t.Fatalf("post-refill connect 6: want reject, got allow")
	}
}

func TestIPLimiter_AuthFailurePenaltyBox(t *testing.T) {
	l, clk := newTestLimiter(t, 0, 30)
	const ip = "198.51.100.7:443"
	if l.inPenaltyBox(ip) {
		t.Fatalf("fresh IP should not be in penalty box")
	}
	for i := 0; i < 30; i++ {
		l.recordAuthFailure(ip)
		if l.inPenaltyBox(ip) {
			t.Fatalf("auth failure %d: penalty box tripped early", i+1)
		}
	}
	// 31st failure exhausts the burst → enter the box.
	l.recordAuthFailure(ip)
	if !l.inPenaltyBox(ip) {
		t.Fatalf("auth failure 31: want penalty-box, got allow")
	}
	// Mid-box: still in box.
	clk.Advance(30 * time.Second)
	if !l.inPenaltyBox(ip) {
		t.Fatalf("mid-box: want still in box, got out")
	}
	// After full penalty duration: out.
	clk.Advance(31 * time.Second)
	if l.inPenaltyBox(ip) {
		t.Fatalf("post-penalty: want out, got still in box")
	}
}

func TestIPLimiter_DisabledRateAlwaysAllows(t *testing.T) {
	l, _ := newTestLimiter(t, 0, 0)
	const ip = "10.0.0.1:1883"
	for i := 0; i < 1000; i++ {
		if !l.allowConnect(ip) {
			t.Fatalf("connect %d: want allow with limiter disabled, got reject", i+1)
		}
	}
	// recordAuthFailure on disabled limiter should never put IP in box.
	for i := 0; i < 100; i++ {
		l.recordAuthFailure(ip)
	}
	if l.inPenaltyBox(ip) {
		t.Fatalf("disabled limiter should never put IP in penalty box")
	}
}

func TestIPLimiter_GCReapsColdEntries(t *testing.T) {
	l, clk := newTestLimiter(t, 5, 30)
	const ip1 = "192.0.2.1:1883"
	const ip2 = "192.0.2.2:1883"
	l.allowConnect(ip1)
	l.allowConnect(ip2)
	if got := l.len(); got != 2 {
		t.Fatalf("post-touch len: want 2, got %d", got)
	}
	// Advance past gcIdle so both entries qualify for reap.
	clk.Advance(200 * time.Millisecond)
	l.gcOnce()
	if got := l.len(); got != 0 {
		t.Fatalf("post-gc len: want 0, got %d", got)
	}
	// Re-touch one IP, advance, and confirm only the cold one is reaped.
	l.allowConnect(ip1)
	clk.Advance(50 * time.Millisecond)
	l.allowConnect(ip2) // ip2 is fresh
	clk.Advance(60 * time.Millisecond)
	// ip1 last touched 110ms ago (>gcIdle 100ms); ip2 60ms ago.
	l.gcOnce()
	if got := l.len(); got != 1 {
		t.Fatalf("partial-gc len: want 1, got %d", got)
	}
}

func TestIPLimiter_PenaltyBoxedEntryNotReaped(t *testing.T) {
	l, clk := newTestLimiter(t, 0, 1) // tiny burst → next failure trips box.
	const ip = "192.0.2.10:443"
	l.recordAuthFailure(ip) // consumes the only token
	l.recordAuthFailure(ip) // trips the box
	if !l.inPenaltyBox(ip) {
		t.Fatalf("expected penalty box after exhausting burst")
	}
	// Push past gcIdle but stay inside penaltyDuration. GC should NOT reap
	// the entry — that would let the IP escape its cool-off.
	clk.Advance(200 * time.Millisecond)
	l.gcOnce()
	if got := l.len(); got != 1 {
		t.Fatalf("in-box entry should not be GC'd: len want 1, got %d", got)
	}
	if !l.inPenaltyBox(ip) {
		t.Fatalf("entry preserved but penalty-box state lost")
	}
}

func TestIPLimiter_IPv4MappedV6Normalized(t *testing.T) {
	l, _ := newTestLimiter(t, 1, 0)
	v4 := "203.0.113.42:1883"
	v4in6 := "[::ffff:203.0.113.42]:1883"
	// Burst=1, so first call from each form should both share one bucket.
	if !l.allowConnect(v4) {
		t.Fatalf("v4 first call: want allow")
	}
	if l.allowConnect(v4in6) {
		t.Fatalf("v4-in-v6 second call: want reject (shared bucket)")
	}
}

func TestIPLimiter_NilOrUnparseable(t *testing.T) {
	l, _ := newTestLimiter(t, 1, 1)
	// Nil ipLimiter: all calls must be no-ops.
	var nilL *ipLimiter
	if !nilL.allowConnect("anything") {
		t.Fatalf("nil limiter should allow")
	}
	if nilL.inPenaltyBox("anything") {
		t.Fatalf("nil limiter should report not-in-box")
	}
	nilL.recordAuthFailure("anything") // must not panic
	// Unparseable IP returns true ("allow") so we don't deny legitimate
	// callers when the transport surfaces an unexpected RemoteAddr shape.
	if !l.allowConnect("not-a-valid-addr") {
		t.Fatalf("unparseable IP: want allow, got reject")
	}
}

// --- map cap ---------------------------------------------------------

// capAddr returns the i-th distinct test address.
func capAddr(i int) string {
	return netip.AddrFrom4([4]byte{10, byte(i >> 16), byte(i >> 8), byte(i)}).String() + ":1883"
}

// evictCounts collects what a limiter reports to onEvict.
type evictCounts struct {
	mu sync.Mutex
	n  map[string]int
}

func watchEvictions(l *ipLimiter) *evictCounts {
	c := &evictCounts{n: map[string]int{}}
	l.onEvict = func(kind string, n int) {
		c.mu.Lock()
		c.n[kind] += n
		c.mu.Unlock()
	}
	return c
}

func (c *evictCounts) get(kind string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n[kind]
}

// rangeLen counts the entries actually in the map, to check the counter
// that len() reports against.
func rangeLen(l *ipLimiter) int {
	n := 0
	l.entries.Range(func(_, _ any) bool { n++; return true })
	return n
}

// Five times the cap in distinct addresses, with the clock standing
// still so every entry has a spent token and none is free to drop: the
// map stays at or under the cap and no address is turned away.
func TestIPLimiter_CapHoldsAndNeverRefuses(t *testing.T) {
	l, _ := newTestLimiter(t, 5, 30)
	l.maxEntries, l.evictBatch = 1000, 16
	ev := watchEvictions(l)
	for i := 0; i < 5000; i++ {
		if !l.allowConnect(capAddr(i)) {
			t.Fatalf("address %d: refused on its first connect", i)
		}
		if got := l.len(); got > l.maxEntries {
			t.Fatalf("after address %d: %d entries, cap is %d", i, got, l.maxEntries)
		}
	}
	if got, real := l.len(), rangeLen(l); got != real {
		t.Fatalf("counter says %d entries, map has %d", got, real)
	}
	if got := l.len(); got < l.maxEntries-l.evictBatch {
		t.Fatalf("%d entries left: evicted more than one batch (%d) under the cap %d", got, l.evictBatch, l.maxEntries)
	}
	if ev.get(evictActive) == 0 {
		t.Fatalf("no active evictions reported; got %v", ev.n)
	}
	if n := ev.get(evictEmpty) + ev.get(evictLockedOut); n != 0 {
		t.Fatalf("want only active evictions, got %v", ev.n)
	}
	// Least recently seen goes first: the newest address is still
	// tracked, the oldest is not.
	if _, ok := l.entries.Load(netip.MustParseAddrPort(capAddr(4999)).Addr()); !ok {
		t.Fatalf("newest address was evicted")
	}
	if _, ok := l.entries.Load(netip.MustParseAddrPort(capAddr(0)).Addr()); ok {
		t.Fatalf("oldest address survived 4000 evictions")
	}
}

// The same with the real cap, as a check on the constants and on the
// cost of an eviction pass over a full-size map.
func TestIPLimiter_ProductionCap(t *testing.T) {
	l, _ := newTestLimiter(t, 5, 30)
	if l.maxEntries != 65536 {
		t.Fatalf("default cap: want 65536, got %d", l.maxEntries)
	}
	for i := 0; i < l.maxEntries+3*l.evictBatch; i++ {
		if !l.allowConnect(capAddr(i)) {
			t.Fatalf("address %d: refused on its first connect", i)
		}
		if got := l.len(); got > l.maxEntries {
			t.Fatalf("after address %d: %d entries, cap is %d", i, got, l.maxEntries)
		}
	}
}

// A locked-out address stays locked out through a flood of new
// addresses, whether the entries around it are droppable or not.
func TestIPLimiter_CapKeepsLockedOut(t *testing.T) {
	for _, tc := range []struct {
		name string
		step time.Duration // clock advance per new address
		kind string        // the eviction kind the flood should cause
	}{
		{"others hold spent budget", 0, evictActive},
		{"others are empty", time.Millisecond, evictEmpty},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// One auth failure a minute, and a connect bucket that
			// refills in a millisecond.
			l, clk := newTestLimiter(t, 1000, 1)
			l.maxEntries, l.evictBatch = 200, 8
			l.penaltyDuration = time.Hour
			ev := watchEvictions(l)
			const bad = "198.51.100.7:443"
			l.recordAuthFailure(bad)
			l.recordAuthFailure(bad)
			if !l.inPenaltyBox(bad) {
				t.Fatalf("setup: address not locked out")
			}
			for i := 0; i < 2000; i++ {
				clk.Advance(tc.step)
				if !l.allowConnect(capAddr(i)) {
					t.Fatalf("address %d: refused on its first connect", i)
				}
				if got := l.len(); got > l.maxEntries {
					t.Fatalf("after address %d: %d entries, cap is %d", i, got, l.maxEntries)
				}
			}
			if !l.inPenaltyBox(bad) {
				t.Fatalf("locked-out address was let out by the flood; evictions %v", ev.n)
			}
			if ev.get(tc.kind) == 0 || ev.get(evictLockedOut) != 0 {
				t.Fatalf("want %s evictions and no locked_out ones, got %v", tc.kind, ev.n)
			}
		})
	}
}

// An address that has spent its connect bucket is the least recently
// seen entry in a full map. It still keeps its entry, and so stays
// limited, because the other entries hold nothing and go first.
func TestIPLimiter_CapDropsEmptyBeforeSpent(t *testing.T) {
	l, clk := newTestLimiter(t, 5, 30)
	l.maxEntries, l.evictBatch = 100, 4
	ev := watchEvictions(l)
	const spent = "203.0.113.9:1883"
	for i := 0; i < 5; i++ {
		if !l.allowConnect(spent) {
			t.Fatalf("setup: connect %d refused", i+1)
		}
	}
	if l.allowConnect(spent) {
		t.Fatalf("setup: sixth connect allowed")
	}
	// Everyone else connects once, after the spender, and then has time
	// to refill that one token (200 ms at 5/s). The spender gets 1.3 of
	// its 5 tokens back in the same time.
	clk.Advance(10 * time.Millisecond)
	for i := 0; i < 99; i++ {
		l.allowConnect(capAddr(i))
	}
	clk.Advance(250 * time.Millisecond)
	if got := l.len(); got != l.maxEntries {
		t.Fatalf("setup: want a full map (%d), got %d", l.maxEntries, got)
	}

	if !l.allowConnect("192.0.2.200:1883") {
		t.Fatalf("new address refused because the map was full")
	}
	if got := ev.get(evictEmpty); got != 99 {
		t.Fatalf("want the 99 empty entries dropped, got %v", ev.n)
	}
	if n := ev.get(evictActive) + ev.get(evictLockedOut); n != 0 {
		t.Fatalf("an entry holding information was dropped while empty ones were available: %v", ev.n)
	}
	// One token back, not a fresh bucket of five.
	if !l.allowConnect(spent) {
		t.Fatalf("spender: its one refilled token was refused")
	}
	if l.allowConnect(spent) {
		t.Fatalf("spender got a fresh connect budget: its entry was dropped")
	}
}

// When every entry is locked out there is nothing else to drop. The new
// address is still let in and tracked, at the price of the one lockout
// that was about to end anyway.
func TestIPLimiter_CapAllLockedOut(t *testing.T) {
	l, clk := newTestLimiter(t, 5, 1)
	l.maxEntries, l.evictBatch = 4, 2
	ev := watchEvictions(l)
	for i := 0; i < 4; i++ {
		l.recordAuthFailure(capAddr(i))
		l.recordAuthFailure(capAddr(i))
		if !l.inPenaltyBox(capAddr(i)) {
			t.Fatalf("setup: address %d not locked out", i)
		}
		clk.Advance(time.Second) // address 0's lockout ends first
	}
	const fresh = "192.0.2.200:1883"
	if !l.allowConnect(fresh) {
		t.Fatalf("new address refused because the map was full")
	}
	if got := l.len(); got != 4 {
		t.Fatalf("want 4 entries, got %d", got)
	}
	if got := ev.get(evictLockedOut); got != 1 || ev.get(evictActive)+ev.get(evictEmpty) != 0 {
		t.Fatalf("want exactly one locked_out eviction, got %v", ev.n)
	}
	if l.inPenaltyBox(capAddr(0)) {
		t.Fatalf("the lockout ending soonest should have been the one dropped")
	}
	for i := 1; i < 4; i++ {
		if !l.inPenaltyBox(capAddr(i)) {
			t.Fatalf("address %d lost its lockout; only one slot was needed", i)
		}
	}
	// The new address is tracked: its connect bucket runs out.
	for i := 0; i < 4; i++ {
		l.allowConnect(fresh)
	}
	if l.allowConnect(fresh) {
		t.Fatalf("new address is not being limited")
	}
}

// New addresses from many goroutines, with the idle sweep running
// alongside: the cap holds throughout and the counter matches the map.
// Mostly a -race target.
func TestIPLimiter_CapConcurrent(t *testing.T) {
	l, clk := newTestLimiter(t, 5, 30)
	l.maxEntries, l.evictBatch = 500, 8
	const workers, perWorker = 8, 2000
	var (
		wg      sync.WaitGroup
		over    atomic.Int64
		refused atomic.Int64
	)
	stop := make(chan struct{})
	swept := make(chan struct{})
	go func() {
		defer close(swept)
		for {
			select {
			case <-stop:
				return
			default:
				clk.Advance(time.Millisecond)
				l.gcOnce()
			}
		}
	}()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				addr := capAddr(w*perWorker + i)
				if !l.allowConnect(addr) {
					refused.Add(1)
				}
				l.recordAuthFailure(addr)
				l.inPenaltyBox(addr)
				if l.len() > l.maxEntries {
					over.Add(1)
				}
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	<-swept
	if n := refused.Load(); n != 0 {
		t.Fatalf("%d first connects refused", n)
	}
	if n := over.Load(); n != 0 {
		t.Fatalf("entry count seen over the cap %d times", n)
	}
	if got, real := l.len(), rangeLen(l); got != real || got > l.maxEntries {
		t.Fatalf("counter says %d entries, map has %d, cap is %d", got, real, l.maxEntries)
	}
}
