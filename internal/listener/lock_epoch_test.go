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
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
	"github.com/bo0tzz/pgmqtt/internal/janitor"
	"github.com/bo0tzz/pgmqtt/internal/listener"
)

// pgProxy stands between one broker's listener and Postgres, so that this
// broker alone can lose its connection.
type pgProxy struct {
	ln       net.Listener
	upstream string
	refuse   atomic.Bool
	mu       sync.Mutex
	pairs    [][2]net.Conn
}

func newPGProxy(t *testing.T, direct string) *pgProxy {
	t.Helper()
	u, err := url.Parse(direct)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &pgProxy{ln: ln, upstream: u.Host}
	t.Cleanup(func() { ln.Close(); p.cut() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			if p.refuse.Load() {
				c.Close()
				continue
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

// cut closes every connection on both sides, so the broker and Postgres
// both learn of it at once.
func (p *pgProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, pair := range p.pairs {
		pair[0].Close()
		pair[1].Close()
	}
	p.pairs = nil
}

// goDown cuts the broker off from Postgres until comeBack.
func (p *pgProxy) goDown() {
	p.refuse.Store(true)
	p.cut()
}

func (p *pgProxy) comeBack() { p.refuse.Store(false) }

func (p *pgProxy) url(t *testing.T, direct string) string {
	t.Helper()
	u, err := url.Parse(direct)
	if err != nil {
		t.Fatal(err)
	}
	u.Host = p.ln.Addr().String()
	return u.String()
}

func brokerLockHolders(t *testing.T, mh *enginetest.MultiHarness, broker uuid.UUID) int {
	t.Helper()
	var n int
	if err := mh.Pool.QueryRow(context.Background(), `
		SELECT count(*) FROM pg_locks
		 WHERE locktype = 'advisory' AND granted
		   AND ((classid::bigint << 32) | objid::bigint) = hashtextextended($1, 0)
	`, "pgmqtt:broker:"+broker.String()).Scan(&n); err != nil {
		t.Fatalf("read pg_locks: %v", err)
	}
	return n
}

func waitBrokerLockHeld(t *testing.T, mh *enginetest.MultiHarness, broker uuid.UUID, within time.Duration) {
	t.Helper()
	for deadline := time.Now().Add(within); ; time.Sleep(10 * time.Millisecond) {
		if brokerLockHolders(t, mh, broker) == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("broker %s did not hold its lock within %s", broker, within)
		}
	}
}

// lockEpoch returns broker's row in broker_locks, 0 if it has none.
func lockEpoch(t *testing.T, mh *enginetest.MultiHarness, broker uuid.UUID) int64 {
	t.Helper()
	var epoch int64
	if err := mh.Pool.QueryRow(context.Background(),
		`SELECT COALESCE((SELECT epoch FROM broker_locks WHERE broker_id = $1), 0)`, broker).Scan(&epoch); err != nil {
		t.Fatalf("read broker_locks: %v", err)
	}
	return epoch
}

// waitLockEpochPast waits for broker's epoch to move past last and returns
// it. The listener takes its lock first and writes the epoch after.
func waitLockEpochPast(t *testing.T, mh *enginetest.MultiHarness, broker uuid.UUID, last int64, within time.Duration) int64 {
	t.Helper()
	for deadline := time.Now().Add(within); ; time.Sleep(10 * time.Millisecond) {
		if now := lockEpoch(t, mh, broker); now > last {
			return now
		}
		if time.Now().After(deadline) {
			t.Fatalf("broker %s: lock epoch did not move past %d within %s", broker, last, within)
		}
	}
}

// TestDoubleOutageDoesNotReapLiveBroker: broker 0 alone cannot reach
// Postgres for 11 s, holds its lock again for two seconds between two of
// broker 1's probes, and is cut off again. Broker 1 finds the lock free
// on every probe for DeadBrokerGrace, and at the last of them broker 0 is
// 17.5 s into its second outage, inside LockReacquireDeadline, with its
// client connected. On the lock alone it was reaped there: will
// published, session ended.
//
// It runs in real time on the production grace, deadline and probe
// cadence, because what it pins is how those three fit together.
func TestDoubleOutageDoesNotReapLiveBroker(t *testing.T) {
	if testing.Short() {
		t.Skip("takes 35 s")
	}
	var exits atomic.Int32
	t.Cleanup(listener.SetOSExitForTest(func(int) { exits.Add(1) }))

	mh := enginetest.NewMultiHarness(t, 2, nil)
	proxy := newPGProxy(t, mh.URL)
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
	cutOff := listeners[0].BrokerID()
	judge := janitor.New(mh.Pool, mh.Pods[1].Engine, newPodLogger())
	judge.SetJobIntervals(map[string]time.Duration{janitor.JobFindDeadBrokers: 0})
	judge.SetLockEpoch(listeners[1].LockEpoch)

	const willTopic = "outage/bridge/state"
	observer := mh.Pods[1].Connect(t, "outage-observer")
	defer observer.Close()
	observer.Subscribe(t, willTopic, 1)
	const willerID = "outage-willer"
	willer := mh.Pods[0].Connect(t, willerID, func(p *packets.Packet) {
		p.Connect.WillFlag = true
		p.Connect.WillTopic = willTopic
		p.Connect.WillPayload = []byte("offline")
		p.Connect.WillQos = 1
		p.Connect.WillRetain = true
	})
	defer willer.Close()

	t0 := time.Now()
	sinceStart := func() float64 { return time.Since(t0).Seconds() }
	probeAt := func(offsets ...time.Duration) {
		t.Helper()
		for _, offset := range offsets {
			time.Sleep(time.Until(t0.Add(offset)))
			if n := brokerLockHolders(t, mh, cutOff); n != 0 {
				t.Fatalf("setup: at t+%.1fs broker 0's lock is held; every probe was meant to find it free", sinceStart())
			}
			if err := judge.Tick(context.Background()); err != nil {
				t.Fatalf("tick at t+%.1fs: %v", sinceStart(), err)
			}
		}
	}

	epochBefore := lockEpoch(t, mh, cutOff)
	proxy.goDown()
	probeAt(300*time.Millisecond, 5300*time.Millisecond, 10300*time.Millisecond)

	// The listener retries 0, 1, 3, 7 and 11 s after the loss.
	proxy.comeBack()
	waitBrokerLockHeld(t, mh, cutOff, 4*time.Second)
	t.Logf("t+%.1fs broker 0 holds its lock again", sinceStart())
	waitLockEpochPast(t, mh, cutOff, epochBefore, time.Second)
	time.Sleep(time.Until(t0.Add(13 * time.Second)))
	proxy.goDown()

	probeAt(15300*time.Millisecond, 20300*time.Millisecond, 25300*time.Millisecond, 30500*time.Millisecond)

	// Its next attempt, 19 s after the second loss, is inside the deadline.
	proxy.comeBack()
	if pk := observer.TryRead(time.Second); pk != nil {
		t.Errorf("observer got a packet while the willer was connected: type=%d topic=%q payload=%q",
			pk.FixedHeader.Type, pk.TopicName, pk.Payload)
	}
	waitBrokerLockHeld(t, mh, cutOff, 4*time.Second)
	t.Logf("t+%.1fs broker 0 holds its lock again", sinceStart())
	if n := exits.Load(); n != 0 {
		t.Fatalf("setup: broker 0 gave up %d times; it was meant to stay inside its deadline", n)
	}

	var brokerID *uuid.UUID
	var connected bool
	var gotWill *string
	if err := mh.Pool.QueryRow(context.Background(),
		`SELECT broker_id, connected, will_topic FROM sessions WHERE client_id=$1`,
		willerID).Scan(&brokerID, &connected, &gotWill); err != nil {
		t.Fatalf("read session: %v", err)
	}
	if brokerID == nil || *brokerID != cutOff || !connected {
		t.Errorf("session disowned: broker_id=%v connected=%v", brokerID, connected)
	}
	if gotWill == nil || *gotWill != willTopic {
		t.Errorf("will wiped from session: will_topic=%v", gotWill)
	}

	// The will must still be armed: a real death afterwards fires it.
	willer.Kill()
	pk := observer.Read(t, 10*time.Second)
	if pk.FixedHeader.Type != packets.Publish || pk.TopicName != willTopic || string(pk.Payload) != "offline" {
		t.Fatalf("after real disconnect: type=%d topic=%q payload=%q",
			pk.FixedHeader.Type, pk.TopicName, pk.Payload)
	}
}

// TestLockEpochMovesOnEveryLockTake: the epoch is what tells a janitor the
// lock was held between two probes, so each take must leave a new one.
func TestLockEpochMovesOnEveryLockTake(t *testing.T) {
	t.Cleanup(listener.SetOSExitForTest(func(int) {}))
	mh := enginetest.NewMultiHarness(t, 1, nil)
	l, err := listener.Start(context.Background(), mh.URL, mh.Pods[0].Engine, newPodLogger())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Stop)

	last := lockEpoch(t, mh, l.BrokerID())
	if last == 0 {
		t.Fatalf("no lock epoch after Start")
	}
	for i := 0; i < 3; i++ {
		terminateListenerBackends(t, mh)
		waitBrokerLockHeld(t, mh, l.BrokerID(), 5*time.Second)
		last = waitLockEpochPast(t, mh, l.BrokerID(), last, 5*time.Second)
	}
}

// TestReconnectSurvivesLockEpochWriteFailure: taking the lock back needs
// no writable Postgres, and must go on needing none. Here every
// transaction of the listener's session is read-only, as on a primary an
// operator has made read-only, so the epoch write fails each time.
func TestReconnectSurvivesLockEpochWriteFailure(t *testing.T) {
	var exits atomic.Int32
	t.Cleanup(listener.SetOSExitForTest(func(int) { exits.Add(1) }))
	mh := enginetest.NewMultiHarness(t, 1, nil)

	u, err := url.Parse(mh.URL)
	if err != nil {
		t.Fatal(err)
	}
	u.RawQuery += "&options=" + "-c%20default_transaction_read_only%3Don"

	l, err := listener.Start(context.Background(), u.String(), mh.Pods[0].Engine, newPodLogger())
	if err != nil {
		t.Fatalf("Start failed because the lock epoch could not be written: %v", err)
	}
	t.Cleanup(l.Stop)
	if n := brokerLockHolders(t, mh, l.BrokerID()); n != 1 {
		t.Fatalf("lock holders after Start = %d, want 1", n)
	}
	if e := lockEpoch(t, mh, l.BrokerID()); e != 0 {
		t.Fatalf("setup: the epoch write was meant to fail, found epoch %d", e)
	}

	terminateListenerBackends(t, mh)
	waitBrokerLockHeld(t, mh, l.BrokerID(), 5*time.Second)
	waitListenerBackends(t, mh, 1)

	if n := exits.Load(); n != 0 {
		t.Errorf("listener gave up %d times; it should have reconnected", n)
	}
	if e := lockEpoch(t, mh, l.BrokerID()); e != 0 {
		t.Errorf("setup: the epoch write was meant to fail, found epoch %d", e)
	}
}

// TestStalledLockEpochWriteLeavesTimeToListen: a reconnect whose epoch
// write hangs gives the write up while there is still time to register
// its LISTENs. The write is bounded in Postgres, and by less than its
// usual limit when the deadline is near; were it not, the deadline would
// pass in the middle of it and the broker would exit holding its lock.
func TestStalledLockEpochWriteLeavesTimeToListen(t *testing.T) {
	var exits atomic.Int32
	t.Cleanup(listener.SetOSExitForTest(func(int) { exits.Add(1) }))
	t.Cleanup(listener.SetReconnectDeadlineForTest(3 * time.Second))
	mh := enginetest.NewMultiHarness(t, 1, nil)
	l, err := listener.Start(context.Background(), mh.URL, mh.Pods[0].Engine, newPodLogger())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Stop)
	before := lockEpoch(t, mh, l.BrokerID())

	ctx := context.Background()
	blocker, err := mh.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = blocker.Rollback(ctx) }()
	if _, err := blocker.Exec(ctx,
		`SELECT 1 FROM broker_locks WHERE broker_id = $1 FOR UPDATE`, l.BrokerID()); err != nil {
		t.Fatal(err)
	}

	terminateListenerBackends(t, mh)
	waitBrokerLockHeld(t, mh, l.BrokerID(), 2*time.Second)
	// Past the deadline: a reconnect still stuck in the write has exited.
	time.Sleep(3500 * time.Millisecond)
	if n := exits.Load(); n != 0 {
		t.Fatalf("listener gave up %d times behind a stalled lock epoch write", n)
	}
	if n := brokerLockHolders(t, mh, l.BrokerID()); n != 1 {
		t.Fatalf("lock holders = %d, want 1", n)
	}
	if e := lockEpoch(t, mh, l.BrokerID()); e != before {
		t.Fatalf("setup: the epoch write was meant to stall, found epoch %d after %d", e, before)
	}
}
