package engine

import (
	"context"
	"net"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"
)

// ipLimiter mitigates bcrypt-CPU DoS by metering CONNECTs and auth-failures
// per source IP. It exposes two token buckets per IP plus a transient
// "penalty box" that drops further CONNECTs from an IP that has exhausted
// its auth-failure budget — so the bcrypt comparison is skipped entirely.
//
// Why two buckets:
//
//   * connect — caps the raw rate at which a single source IP can open
//     sockets. Bursts up to `connectsPerSec` per second; overflow is
//     dropped with a hard close (no CONNACK), since CONNACK-rejecting
//     fans the flames (the attacker just immediately retries).
//
//   * auth-failure — caps the rate at which a single IP can submit
//     credentials that fail the bcrypt check. When this bucket is
//     exhausted, the IP enters penaltyDuration of "no more bcrypts"
//     where every CONNECT is dropped pre-bcrypt, so the bcrypt CPU
//     pressure tied to that IP collapses to ~0 for the cool-off.
//
// Storage is a sync.Map keyed on netip.Addr (comparable, no allocations
// per lookup). Cold entries (idle > gcIdle) are reaped by a background
// sweep so a long-running broker can't accumulate per-IP entries
// indefinitely. The sweep goroutine exits on the engine context.
//
// The sweep alone does not bound the map: an entry lives at least gcIdle,
// so a peer with many source addresses (any IPv6 /64) can add entries
// far faster than they age out. The map is therefore capped at
// maxEntries; see makeRoom for what is dropped when a new address
// arrives at the cap. A full map never refuses a connection.
//
// 0 disables the limiter — both allowConnect and inPenaltyBox become
// no-ops (true / false respectively).
type ipLimiter struct {
	connectsPerSec     int
	authFailuresPerMin int

	entries sync.Map // map[netip.Addr]*ipEntry

	// count is the number of entries in the map (sync.Map has no length).
	// Entries are added only under insertMu, and every removal goes
	// through remove, so count never exceeds maxEntries.
	count    atomic.Int64
	insertMu sync.Mutex

	// maxEntries caps the map. evictBatch is how many slots makeRoom
	// frees when it has to drop entries that still hold information.
	// Tests lower both; production uses the constants below.
	maxEntries int
	evictBatch int

	// onEvict, when set, is told how many entries one makeRoom call
	// dropped of each kind (evictEmpty, evictActive, evictLockedOut).
	// Called with insertMu held: it must not call back into the limiter.
	onEvict func(kind string, n int)

	// Configurable for tests; production uses the constants below.
	penaltyDuration time.Duration
	gcIdle          time.Duration
	gcInterval      time.Duration

	// nowFunc is overridable for tests so penalty-box / GC timing can be
	// asserted without sleeping. Defaults to time.Now.
	nowFunc func() time.Time
}

type ipEntry struct {
	connect  *rate.Limiter
	auth     *rate.Limiter
	mu       sync.Mutex
	until    time.Time // penalty-box expiry; zero = not in box
	lastSeen time.Time
}

const (
	defaultPenaltyDuration = 60 * time.Second
	defaultGCIdle          = 5 * time.Minute
	defaultGCInterval      = 1 * time.Minute

	// ipLimiterMaxEntries caps the per-address map. An entry costs about
	// 370 bytes, so a full map is about 23 MiB. The number is OpenSSH's
	// default for PerSourcePenalties max-sources.
	ipLimiterMaxEntries = 65536

	// ipLimiterEvictBatch is how many slots one eviction pass frees. A
	// pass walks the whole map, so freeing a single slot would let a
	// flood of new addresses buy a full walk per connection; freeing a
	// batch spreads one walk over that many new addresses.
	ipLimiterEvictBatch = ipLimiterMaxEntries / 64
)

// Kinds of eviction, as reported to onEvict and used as the label values
// of pgmqtt_ip_limiter_evictions_total.
const (
	// evictEmpty: both buckets were full and the address was not locked
	// out, so a fresh entry behaves identically. Nothing is lost.
	evictEmpty = "empty"
	// evictActive: the entry had a partly spent bucket. The address gets
	// a fresh budget on its next connection.
	evictActive = "active"
	// evictLockedOut: the address was in the penalty box and is let out
	// early. Only happens when every entry in the map is locked out.
	evictLockedOut = "locked_out"
)

// newIPLimiter returns a limiter with the supplied per-IP rates. When both
// rates are 0, the limiter is fully disabled — allowConnect always returns
// true, recordAuthFailure is a no-op, and no GC goroutine is started.
//
// connectsPerSec doubles as the burst capacity of the connect bucket — a
// freshly-seen IP can issue connectsPerSec CONNECTs back-to-back before
// the rate kicks in. authFailuresPerMin similarly doubles as the
// auth-failure burst — N failures back-to-back before the IP enters the
// penalty box.
//
// The caller passes a context that, when cancelled, stops the GC sweep.
func newIPLimiter(ctx context.Context, connectsPerSec, authFailuresPerMin int) *ipLimiter {
	l := newIPLimiterNoGC(connectsPerSec, authFailuresPerMin)
	if l.disabled() {
		return l
	}
	go l.gcLoop(ctx)
	return l
}

// newIPLimiterNoGC builds a limiter without starting the GC goroutine.
// Test-only — production callers go through newIPLimiter so the sweep
// runs. Splitting the constructor lets tests mutate nowFunc / gcIdle /
// gcInterval without racing the sweep goroutine that production starts.
func newIPLimiterNoGC(connectsPerSec, authFailuresPerMin int) *ipLimiter {
	return &ipLimiter{
		connectsPerSec:     connectsPerSec,
		authFailuresPerMin: authFailuresPerMin,
		penaltyDuration:    defaultPenaltyDuration,
		gcIdle:             defaultGCIdle,
		gcInterval:         defaultGCInterval,
		maxEntries:         ipLimiterMaxEntries,
		evictBatch:         ipLimiterEvictBatch,
		nowFunc:            time.Now,
	}
}

func (l *ipLimiter) disabled() bool {
	return l.connectsPerSec <= 0 && l.authFailuresPerMin <= 0
}

// allowConnect returns false when the IP has exceeded the configured
// CONNECTs-per-second budget. Caller is expected to have already
// short-circuited via inPenaltyBox; this method handles the per-second
// connect bucket only.
//
// Empty / unparseable IP strings are treated as "allow" — the engine's
// caller already only invokes this when RemoteAddr is well-formed.
func (l *ipLimiter) allowConnect(ip string) bool {
	if l == nil || l.connectsPerSec <= 0 {
		return true
	}
	addr, ok := parseIP(ip)
	if !ok {
		return true
	}
	e := l.entryFor(addr, true)
	if e.connect == nil {
		return true
	}
	now := l.nowFunc()
	e.mu.Lock()
	e.lastSeen = now
	e.mu.Unlock()
	return e.connect.AllowN(now, 1)
}

// recordAuthFailure ticks the auth-failure bucket for ip. When the
// bucket is exhausted the IP enters a `penaltyDuration` cool-off during
// which inPenaltyBox returns true. Already-in-box IPs are no-ops here —
// the box is sticky for the configured window. Reports whether this
// failure is the one that put the IP in the box.
func (l *ipLimiter) recordAuthFailure(ip string) (boxed bool) {
	if l == nil || l.authFailuresPerMin <= 0 {
		return false
	}
	addr, ok := parseIP(ip)
	if !ok {
		return false
	}
	e := l.entryFor(addr, true)
	if e.auth == nil {
		return false
	}
	now := l.nowFunc()
	e.mu.Lock()
	e.lastSeen = now
	if !e.until.IsZero() && now.Before(e.until) {
		// Already in box — don't extend, just refresh lastSeen.
		e.mu.Unlock()
		return false
	}
	allowed := e.auth.AllowN(now, 1)
	if !allowed {
		e.until = now.Add(l.penaltyDuration)
	}
	e.mu.Unlock()
	return !allowed
}

// inPenaltyBox returns true when ip is currently in the bcrypt-skip
// cool-off period. False when the limiter is disabled or the IP has
// never tripped the auth-failure bucket.
func (l *ipLimiter) inPenaltyBox(ip string) bool {
	if l == nil || l.authFailuresPerMin <= 0 {
		return false
	}
	addr, ok := parseIP(ip)
	if !ok {
		return false
	}
	e := l.entryFor(addr, false)
	if e == nil {
		return false
	}
	now := l.nowFunc()
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.until.IsZero() {
		return false
	}
	if now.Before(e.until) {
		return true
	}
	// Penalty expired — clear so subsequent failures rearm the box from a
	// fresh bucket rather than stay sticky.
	e.until = time.Time{}
	return false
}

// entryFor returns the per-IP entry. When create is true (hot path) it
// allocates a fresh entry for a never-seen IP, making room first if the
// map is at its cap; when create is false (read-only paths like
// inPenaltyBox) it returns nil for never-seen IPs so the caller can
// short-circuit.
func (l *ipLimiter) entryFor(addr netip.Addr, create bool) *ipEntry {
	if v, ok := l.entries.Load(addr); ok {
		return v.(*ipEntry)
	}
	if !create {
		return nil
	}
	// Inserts are serialised so the cap is exact: the count is checked
	// and raised under one lock. Known addresses never get here.
	l.insertMu.Lock()
	defer l.insertMu.Unlock()
	if v, ok := l.entries.Load(addr); ok {
		return v.(*ipEntry)
	}
	now := l.nowFunc()
	if l.maxEntries > 0 && l.count.Load() >= int64(l.maxEntries) {
		l.makeRoom(now)
	}
	e := &ipEntry{lastSeen: now}
	if l.connectsPerSec > 0 {
		e.connect = rate.NewLimiter(rate.Limit(l.connectsPerSec), l.connectsPerSec)
	}
	if l.authFailuresPerMin > 0 {
		// rate.Limiter takes events/sec; convert per-minute to per-second.
		// Burst stays at the per-minute count so an IP can fail
		// `authFailuresPerMin` times back-to-back before tripping the box.
		perSec := rate.Limit(float64(l.authFailuresPerMin) / 60.0)
		e.auth = rate.NewLimiter(perSec, l.authFailuresPerMin)
	}
	l.entries.Store(addr, e)
	l.count.Add(1)
	return e
}

// remove deletes addr's entry, if it is still e, and keeps count in
// step. Comparing the entry means a caller that decided on e cannot
// delete a newer entry for the same address, and of two concurrent
// removals only the one that took the entry out counts it.
func (l *ipLimiter) remove(addr netip.Addr, e *ipEntry) bool {
	if !l.entries.CompareAndDelete(addr, e) {
		return false
	}
	l.count.Add(-1)
	return true
}

// lockedOutUntil returns when e's lockout ends, or the zero time if e is
// not locked out at now.
func (e *ipEntry) lockedOutUntil(now time.Time) time.Time {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.until.IsZero() && now.Before(e.until) {
		return e.until
	}
	return time.Time{}
}

// makeRoom frees slots in a full map so a new address can be tracked.
// The caller holds insertMu. In order of preference it drops:
//
//  1. Every entry that holds no information: both buckets full and not
//     locked out. A fresh entry for that address behaves identically,
//     so this loses nothing. It usually frees most of the map, because
//     a connect bucket refills within a second.
//  2. If that freed fewer than evictBatch slots: the least recently
//     seen entries that are not locked out, until evictBatch are free.
//     Those addresses get a fresh budget when they come back.
//  3. Only if the map is still full, which means every entry left is
//     locked out: the one lockout that ends soonest.
//
// It always frees at least one slot, so the new address is always
// tracked and no connection is refused because the map is full.
func (l *ipLimiter) makeRoom(now time.Time) {
	type candidate struct {
		addr     netip.Addr
		e        *ipEntry
		lastSeen time.Time
	}
	var (
		unlocked                 []candidate
		soonest                  candidate // the lockout ending first
		soonestUntil             time.Time
		empty, active, lockedOut int
	)
	l.entries.Range(func(k, v any) bool {
		c := candidate{addr: k.(netip.Addr), e: v.(*ipEntry)}
		if until := c.e.lockedOutUntil(now); !until.IsZero() {
			if soonestUntil.IsZero() || until.Before(soonestUntil) {
				soonest, soonestUntil = c, until
			}
			return true
		}
		if bucketFull(c.e.connect, now) && bucketFull(c.e.auth, now) {
			if l.remove(c.addr, c.e) {
				empty++
			}
			return true
		}
		c.e.mu.Lock()
		c.lastSeen = c.e.lastSeen
		c.e.mu.Unlock()
		unlocked = append(unlocked, c)
		return true
	})

	free := func() int64 { return int64(l.maxEntries) - l.count.Load() }
	if batch := int64(max(l.evictBatch, 1)); free() < batch {
		slices.SortFunc(unlocked, func(a, b candidate) int {
			return a.lastSeen.Compare(b.lastSeen)
		})
		for _, c := range unlocked {
			if free() >= batch {
				break
			}
			// An auth failure may have locked the address out since
			// the walk looked at it.
			if until := c.e.lockedOutUntil(now); !until.IsZero() {
				if soonestUntil.IsZero() || until.Before(soonestUntil) {
					soonest, soonestUntil = c, until
				}
				continue
			}
			if l.remove(c.addr, c.e) {
				active++
			}
		}
	}
	if free() <= 0 && soonest.e != nil && l.remove(soonest.addr, soonest.e) {
		lockedOut++
	}

	if l.onEvict != nil {
		if empty > 0 {
			l.onEvict(evictEmpty, empty)
		}
		if active > 0 {
			l.onEvict(evictActive, active)
		}
		if lockedOut > 0 {
			l.onEvict(evictLockedOut, lockedOut)
		}
	}
}

// bucketFull reports whether b has all of its tokens at now, i.e. the
// address has no spent budget to remember. A nil bucket (that limit is
// disabled) counts as full.
func bucketFull(b *rate.Limiter, now time.Time) bool {
	return b == nil || b.TokensAt(now) >= float64(b.Burst())
}

// gcLoop reaps entries that haven't been touched in gcIdle. Cheap — one
// pass per gcInterval, O(n_active_IPs). Exits on ctx cancel.
func (l *ipLimiter) gcLoop(ctx context.Context) {
	t := time.NewTicker(l.gcInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			l.gcOnce()
		}
	}
}

// gcOnce reaps stale entries. Exposed (lower-case) for tests to drive
// without waiting on the ticker.
func (l *ipLimiter) gcOnce() {
	cutoff := l.nowFunc().Add(-l.gcIdle)
	l.entries.Range(func(k, v any) bool {
		e := v.(*ipEntry)
		e.mu.Lock()
		idle := e.lastSeen.Before(cutoff)
		// Don't reap an IP that's still in its penalty box — the box is
		// the whole reason the entry exists.
		inBox := !e.until.IsZero() && l.nowFunc().Before(e.until)
		e.mu.Unlock()
		if idle && !inBox {
			l.remove(k.(netip.Addr), e)
		}
		return true
	})
}

// len returns the number of live entries.
func (l *ipLimiter) len() int {
	if l == nil {
		return 0
	}
	return int(l.count.Load())
}

// parseIP extracts a normalized netip.Addr from a host:port or bare host.
// IPv4-mapped IPv6 addresses are unmapped so 4-in-6 doesn't double-count
// against an IPv4 source.
func parseIP(s string) (netip.Addr, bool) {
	if s == "" {
		return netip.Addr{}, false
	}
	// SplitHostPort handles both bracketed v6 ([::1]:1883) and v4 (1.2.3.4:1883).
	host, _, err := net.SplitHostPort(s)
	if err != nil {
		// Fall back to bare-host parse — RemoteAddr() can omit the port
		// for unix sockets and certain test transports.
		host = s
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}
