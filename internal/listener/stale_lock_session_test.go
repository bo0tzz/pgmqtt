package listener_test

import (
	"context"
	"io"
	"net"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/bo0tzz/pgmqtt/internal/db"
	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
	"github.com/bo0tzz/pgmqtt/internal/janitor"
	"github.com/bo0tzz/pgmqtt/internal/listener"
)

// halfOpenProxy stands between a listener and Postgres so that a test can
// close the listener's end of a connection while Postgres's end stays
// open and silent: what Postgres sees when the broker's FIN never arrives.
type halfOpenProxy struct {
	ln       net.Listener
	upstream string
	mu       sync.Mutex
	pairs    [][2]net.Conn
}

func newHalfOpenProxy(t *testing.T, direct string) *halfOpenProxy {
	t.Helper()
	u, err := url.Parse(direct)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &halfOpenProxy{ln: ln, upstream: u.Host}
	t.Cleanup(func() {
		ln.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, pair := range p.pairs {
			pair[0].Close()
			pair[1].Close()
		}
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			up, err := net.Dial("tcp", p.upstream)
			if err != nil {
				c.Close()
				continue
			}
			p.mu.Lock()
			p.pairs = append(p.pairs, [2]net.Conn{c, up})
			p.mu.Unlock()
			go func() { _, _ = io.Copy(up, c) }()
			go func() { _, _ = io.Copy(c, up) }()
		}
	}()
	return p
}

func (p *halfOpenProxy) url(t *testing.T, direct string) string {
	t.Helper()
	u, err := url.Parse(direct)
	if err != nil {
		t.Fatal(err)
	}
	u.Host = p.ln.Addr().String()
	return u.String()
}

func (p *halfOpenProxy) closeListenerSide() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, pair := range p.pairs {
		pair[0].Close()
	}
}

const brokerLockKeySQL = `hashtextextended('pgmqtt:broker:' || $1, 0)`

// brokerLockSessions returns the pids that hold broker's advisory lock
// and those that wait for it.
func brokerLockSessions(t *testing.T, q interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, broker uuid.UUID) (holders, waiters []uint32) {
	t.Helper()
	rows, err := q.Query(context.Background(), `
		SELECT pid, granted FROM pg_locks
		 WHERE locktype = 'advisory' AND objsubid = 1
		   AND ((classid::bigint << 32) | objid::bigint) = `+brokerLockKeySQL,
		broker.String())
	if err != nil {
		t.Fatalf("read pg_locks: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var pid uint32
		var granted bool
		if err := rows.Scan(&pid, &granted); err != nil {
			t.Fatalf("read pg_locks: %v", err)
		}
		if granted {
			holders = append(holders, pid)
		} else {
			waiters = append(waiters, pid)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read pg_locks: %v", err)
	}
	return holders, waiters
}

func backendAlive(t *testing.T, mh *enginetest.MultiHarness, pid uint32) bool {
	t.Helper()
	var alive bool
	if err := mh.Pool.QueryRow(context.Background(),
		`SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)`, pid).Scan(&alive); err != nil {
		t.Fatalf("read pg_stat_activity: %v", err)
	}
	return alive
}

// TestAsymmetricBreakDoesNotExitBroker: the broker's end of its listener
// connection dies and Postgres never hears of it, so the old backend goes
// on holding the broker's lock. The new session used to queue behind it
// in pg_advisory_lock until the broker gave up and exited, 20 s later,
// with every client still connected.
func TestAsymmetricBreakDoesNotExitBroker(t *testing.T) {
	var exits atomic.Int32
	t.Cleanup(listener.SetOSExitForTest(func(int) { exits.Add(1) }))

	mh := enginetest.NewMultiHarness(t, 2, nil)
	proxy := newHalfOpenProxy(t, mh.URL)
	urls := []string{proxy.url(t, mh.URL), mh.URL}
	listeners := make([]*listener.Listener, 2)
	for i, p := range mh.Pods {
		l, err := listener.Start(context.Background(), urls[i], p.Engine, newPodLogger())
		if err != nil {
			t.Fatalf("listener[%d]: %v", i, err)
		}
		listeners[i] = l
		t.Cleanup(l.Stop)
		p.Engine.SetBrokerID(l.BrokerID())
		p.Engine.SetTakeoverNotifier(listener.NewTakeoverNotifier(mh.Pool))
		p.BrokerID = l.BrokerID()
	}
	broker := listeners[0].BrokerID()
	peer := janitor.New(mh.Pool, mh.Pods[1].Engine, newPodLogger())
	peer.SetJobIntervals(map[string]time.Duration{janitor.JobFindDeadBrokers: 0})
	peer.SetLockEpoch(listeners[1].LockEpoch)

	const willTopic = "asymmetric/state"
	observer := mh.Pods[1].Connect(t, "asym-observer")
	defer observer.Close()
	observer.Subscribe(t, willTopic, 1)
	willer := mh.Pods[0].Connect(t, "asym-willer", func(p *packets.Packet) {
		p.Connect.WillFlag = true
		p.Connect.WillTopic = willTopic
		p.Connect.WillPayload = []byte("offline")
		p.Connect.WillQos = 1
	})
	defer willer.Close()

	before, _ := brokerLockSessions(t, mh.Pool, broker)
	if len(before) != 1 {
		t.Fatalf("setup: %d backends hold the broker lock, want 1", len(before))
	}
	proxy.closeListenerSide()

	deadline := time.Now().Add(listener.LockReacquireDeadline / 2)
	for {
		if err := peer.Tick(context.Background()); err != nil {
			t.Fatalf("peer janitor tick: %v", err)
		}
		holders, _ := brokerLockSessions(t, mh.Pool, broker)
		if len(holders) == 1 && holders[0] != before[0] {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the new listener session never took the lock: held by %v, the abandoned session is %v",
				holders, before)
		}
		time.Sleep(20 * time.Millisecond)
	}
	for deadline := time.Now().Add(10 * time.Second); backendAlive(t, mh, before[0]); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the abandoned listener backend %d is still there", before[0])
		}
	}
	if n := exits.Load(); n != 0 {
		t.Errorf("broker exited %d times", n)
	}
	if pk := observer.TryRead(300 * time.Millisecond); pk != nil {
		t.Errorf("peer published the will of a connected client: packet type %d", pk.FixedHeader.Type)
	}
	var owner uuid.UUID
	var connected bool
	if err := mh.Pool.QueryRow(context.Background(),
		`SELECT broker_id, connected FROM sessions WHERE client_id = 'asym-willer'`).Scan(&owner, &connected); err != nil {
		t.Fatalf("read session: %v", err)
	}
	if owner != broker || !connected {
		t.Errorf("session after the break: broker_id=%s connected=%v, want %s true", owner, connected, broker)
	}
}

// TestStaleLockTerminationSparesOtherSessions: a new listener session ends
// its broker's own earlier listener sessions and nothing else.
func TestStaleLockTerminationSparesOtherSessions(t *testing.T) {
	ctx := context.Background()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	connectAs := func(appName string) *pgx.Conn {
		t.Helper()
		cfg, err := pgx.ParseConfig(mh.URL)
		if err != nil {
			t.Fatal(err)
		}
		cfg.RuntimeParams["application_name"] = appName
		c, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close(context.Background()) })
		return c
	}
	lock := func(c *pgx.Conn, broker uuid.UUID) error {
		_, err := c.Exec(ctx, `SELECT pg_advisory_lock(`+brokerLockKeySQL+`)`, broker.String())
		return err
	}
	queueFor := func(c *pgx.Conn, broker uuid.UUID) <-chan error {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- lock(c, broker) }()
		pid := c.PgConn().PID()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			_, waiters := brokerLockSessions(t, mh.Pool, broker)
			for _, w := range waiters {
				if w == pid {
					return done
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("backend %d never queued for the lock", pid)
			}
		}
	}

	mine, peer := uuid.New(), uuid.New()

	abandoned := connectAs(listener.ListenerAppNameForTest)
	if err := lock(abandoned, mine); err != nil {
		t.Fatal(err)
	}
	abandonedWaiter := connectAs(listener.ListenerAppNameForTest)
	abandonedWaiterDone := queueFor(abandonedWaiter, mine)
	// A janitor reaping this broker takes the same key from the pool.
	reaper := connectAs("pgmqttd")
	reaperDone := queueFor(reaper, mine)
	peerListener := connectAs(listener.ListenerAppNameForTest)
	if err := lock(peerListener, peer); err != nil {
		t.Fatal(err)
	}

	fresh, err := listener.DialAndRegisterForTest(ctx, mh.URL, uuid.New(), newPodLogger())
	if err != nil {
		t.Fatalf("a listener for a third broker: %v", err)
	}
	_ = fresh.Close(ctx)
	for _, c := range []*pgx.Conn{abandoned, abandonedWaiter, reaper, peerListener} {
		if !backendAlive(t, mh, c.PgConn().PID()) {
			t.Fatalf("a listener for another broker ended backend %d", c.PgConn().PID())
		}
	}

	type result struct {
		conn *pgx.Conn
		err  error
	}
	registered := make(chan result, 1)
	go func() {
		c, err := listener.DialAndRegisterForTest(ctx, mh.URL, mine, newPodLogger())
		registered <- result{c, err}
	}()

	// Its query may succeed first: Postgres can hand it the lock between
	// the two signals. What matters is that the session ends.
	select {
	case <-abandonedWaiterDone:
	case <-time.After(10 * time.Second):
		t.Fatal("the abandoned session that queued for the lock is still queued")
	}
	for deadline := time.Now().Add(10 * time.Second); backendAlive(t, mh, abandonedWaiter.PgConn().PID()); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the abandoned session that queued for the lock is still there")
		}
	}
	select {
	case err := <-reaperDone:
		if err != nil {
			t.Fatalf("the reaper's session was ended: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the reaper never got the lock: the abandoned holder is still there")
	}
	// Its lock is released a moment before its backend is gone.
	for deadline := time.Now().Add(10 * time.Second); backendAlive(t, mh, abandoned.PgConn().PID()); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the abandoned holder is still there")
		}
	}
	if !backendAlive(t, mh, peerListener.PgConn().PID()) {
		t.Error("the peer's listener session was ended")
	}
	select {
	case r := <-registered:
		t.Fatalf("the new session did not wait for the reaper: %v", r.err)
	case <-time.After(200 * time.Millisecond):
	}
	if _, err := reaper.Exec(ctx, `SELECT pg_advisory_unlock(`+brokerLockKeySQL+`)`, mine.String()); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-registered:
		if r.err != nil {
			t.Fatalf("new listener session: %v", r.err)
		}
		t.Cleanup(func() { _ = r.conn.Close(context.Background()) })
		holders, _ := brokerLockSessions(t, mh.Pool, mine)
		if len(holders) != 1 || holders[0] != r.conn.PgConn().PID() {
			t.Errorf("lock held by %v, want the new session %d", holders, r.conn.PgConn().PID())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the new session never took the lock")
	}
}

// TestListenerSessionBoundsUnackedData: Postgres gives up on a listener
// connection whose peer stopped acknowledging on the same schedule as on
// one that went idle. Keepalives alone don't cover it: they are not sent
// while data is unacknowledged.
func TestListenerSessionBoundsUnackedData(t *testing.T) {
	ctx := context.Background()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	conn, err := listener.DialAndRegisterForTest(ctx, mh.URL, uuid.New(), newPodLogger())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	var ms int64
	if err := conn.QueryRow(ctx,
		`SELECT setting::bigint FROM pg_settings WHERE name = 'tcp_user_timeout'`).Scan(&ms); err != nil {
		t.Fatal(err)
	}
	if want := db.KeepaliveTimeout.Milliseconds(); ms != want {
		t.Errorf("tcp_user_timeout = %d ms, want %d", ms, want)
	}
}
