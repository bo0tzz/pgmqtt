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

func newPGProxy(t *testing.T, upstream string) *pgProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &pgProxy{ln: ln, upstream: upstream}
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
			u, err := net.Dial("tcp", upstream)
			if err != nil {
				c.Close()
				continue
			}
			p.mu.Lock()
			p.pairs = append(p.pairs, [2]net.Conn{c, u})
			p.mu.Unlock()
			go func() { _, _ = io.Copy(u, c) }()
			go func() { _, _ = io.Copy(c, u) }()
		}
	}()
	return p
}

// cut closes every connection on both sides: the broker and Postgres both
// learn of it at once.
func (p *pgProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, pair := range p.pairs {
		pair[0].Close()
		pair[1].Close()
	}
	p.pairs = nil
}

// cutClientSideOnly closes the broker's end and leaves the Postgres end
// open and silent, which is what Postgres sees when the broker's FIN and
// RST never arrive.
func (p *pgProxy) cutClientSideOnly() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, pair := range p.pairs {
		pair[0].Close()
	}
	p.pairs = nil
}

func (p *pgProxy) url(t *testing.T, direct string) string {
	t.Helper()
	u, err := url.Parse(direct)
	if err != nil {
		t.Fatal(err)
	}
	u.Host = p.ln.Addr().String()
	return u.String()
}

func upstreamOf(t *testing.T, direct string) string {
	t.Helper()
	u, err := url.Parse(direct)
	if err != nil {
		t.Fatal(err)
	}
	return u.Host
}

func brokerLockHolders(t *testing.T, mh *enginetest.MultiHarness, l *listener.Listener) int {
	t.Helper()
	var n int
	if err := mh.Pool.QueryRow(context.Background(), `
		SELECT count(*) FROM pg_locks
		 WHERE locktype = 'advisory' AND granted
		   AND ((classid::bigint << 32) | objid::bigint) = hashtextextended($1, 0)
	`, "pgmqtt:broker:"+l.BrokerID().String()).Scan(&n); err != nil {
		t.Fatalf("read pg_locks: %v", err)
	}
	return n
}

func waitLockHolders(t *testing.T, mh *enginetest.MultiHarness, l *listener.Listener, want int, within time.Duration) time.Duration {
	t.Helper()
	start := time.Now()
	for {
		if brokerLockHolders(t, mh, l) == want {
			return time.Since(start)
		}
		if time.Since(start) > within {
			t.Fatalf("broker lock holders never became %d within %s", want, within)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestGrill69DoubleOutageReapsLiveBroker: broker 0 loses its listener
// connection for 11 s, holds its lock again for a second between two of
// broker 1's probes, and loses it again. Its second outage is 19 s old,
// inside LockReacquireDeadline, when broker 1's janitor has seen the lock
// free on every probe for DeadBrokerGrace.
//
// Runs in real time against the production grace, deadline and cadence.
func TestGrill69DoubleOutageReapsLiveBroker(t *testing.T) {
	if testing.Short() {
		t.Skip("takes 35 s")
	}
	var exits atomic.Int32
	t.Cleanup(listener.SetOSExitForTest(func(int) { exits.Add(1) }))

	mh := enginetest.NewMultiHarness(t, 2, nil)
	proxy := newPGProxy(t, upstreamOf(t, mh.URL))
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
	judge := janitor.New(mh.Pool, mh.Pods[1].Engine, newPodLogger())
	judge.SetJobIntervals(map[string]time.Duration{janitor.JobFindDeadBrokers: 0})
	judge.SetLockEpoch(listeners[1].LockEpoch)

	const willTopic = "grill69/state"
	observer := mh.Pods[1].Connect(t, "g69-observer")
	defer observer.Close()
	observer.Subscribe(t, willTopic, 1)
	willer := mh.Pods[0].Connect(t, "g69-willer", func(p *packets.Packet) {
		p.Connect.WillFlag = true
		p.Connect.WillTopic = willTopic
		p.Connect.WillPayload = []byte("offline")
		p.Connect.WillQos = 1
		p.Connect.WillRetain = true
	})
	defer willer.Close()

	t0 := time.Now()
	at := func(offset time.Duration) {
		if d := time.Until(t0.Add(offset)); d > 0 {
			time.Sleep(d)
		}
	}
	probe := func() {
		t.Helper()
		if err := judge.Tick(context.Background()); err != nil {
			t.Fatalf("tick: %v", err)
		}
		t.Logf("t+%5.1fs probe: lock holders=%d", time.Since(t0).Seconds(), brokerLockHolders(t, mh, listeners[0]))
	}

	proxy.refuse.Store(true)
	proxy.cut()
	for _, s := range []float64{0.3, 5.3, 10.3} {
		at(time.Duration(s * float64(time.Second)))
		probe()
	}
	// The listener retries 0, 1, 3, 7, 11 s after the loss.
	proxy.refuse.Store(false)
	held := waitLockHolders(t, mh, listeners[0], 1, 4*time.Second)
	t.Logf("t+%5.1fs broker 0 holds its lock again (%.2fs after the proxy reopened)", time.Since(t0).Seconds(), held.Seconds())
	at(12 * time.Second)
	proxy.refuse.Store(true)
	proxy.cut()
	secondLoss := time.Now()
	t.Logf("t+%5.1fs broker 0 loses its lock a second time", time.Since(t0).Seconds())

	for _, s := range []float64{15.3, 20.3, 25.3, 30.5} {
		at(time.Duration(s * float64(time.Second)))
		probe()
	}
	reapedAfter := time.Since(secondLoss)

	// Its seventh attempt, 19 s after the second loss, is inside the deadline.
	proxy.refuse.Store(false)
	pk := observer.TryRead(1 * time.Second)
	waitLockHolders(t, mh, listeners[0], 1, 3*time.Second)
	t.Logf("t+%5.1fs broker 0 holds its lock again; exits=%d", time.Since(t0).Seconds(), exits.Load())

	if exits.Load() != 0 {
		t.Fatalf("setup: broker 0 gave up; it was meant to stay inside its deadline")
	}
	if pk != nil && pk.FixedHeader.Type == packets.Publish {
		t.Errorf("REPRODUCED: will %q published %.1fs into broker 0's second outage (deadline %s), while its client is connected and the broker went on to re-take its lock",
			pk.Payload, reapedAfter.Seconds(), listener.LockReacquireDeadline)
	}
	var brokerID *string
	var willTopicLeft *string
	if err := mh.Pool.QueryRow(context.Background(),
		`SELECT broker_id::text, will_topic FROM sessions WHERE client_id='g69-willer'`).Scan(&brokerID, &willTopicLeft); err != nil {
		t.Fatalf("read session: %v", err)
	}
	t.Logf("session after: broker_id=%v will_topic=%v", brokerID, willTopicLeft)
}

// TestGrill69TerminateTwiceBetweenProbes is the reproduction the issue
// proposed: kill the listener's backend twice between two probes. The
// listener is back within milliseconds each time, so a probe never finds
// the lock free.
func TestGrill69TerminateTwiceBetweenProbes(t *testing.T) {
	var exits atomic.Int32
	t.Cleanup(listener.SetOSExitForTest(func(int) { exits.Add(1) }))
	mh := enginetest.NewMultiHarness(t, 1, nil)
	l, err := listener.Start(context.Background(), mh.URL, mh.Pods[0].Engine, newPodLogger())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Stop)

	var worst time.Duration
	for i := 0; i < 20; i++ {
		terminateListenerBackends(t, mh)
		d := waitLockHolders(t, mh, l, 1, 5*time.Second)
		worst = max(worst, d)
	}
	t.Logf("20 terminations: lock re-held within %s at worst (probe cadence 5 s)", worst)
}

// TestGrill69AsymmetricBreakExitsBroker: the broker's end of the listener
// connection dies and Postgres never hears of it, so the old backend keeps
// the lock. The new session queues behind it in pg_advisory_lock.
func TestGrill69AsymmetricBreakExitsBroker(t *testing.T) {
	if testing.Short() {
		t.Skip("takes 22 s")
	}
	exited := make(chan time.Time, 1)
	t.Cleanup(listener.SetOSExitForTest(func(int) {
		select {
		case exited <- time.Now():
		default:
		}
	}))
	mh := enginetest.NewMultiHarness(t, 1, nil)
	proxy := newPGProxy(t, upstreamOf(t, mh.URL))
	l, err := listener.Start(context.Background(), proxy.url(t, mh.URL), mh.Pods[0].Engine, newPodLogger())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Stop)

	broke := time.Now()
	proxy.cutClientSideOnly()
	time.Sleep(2 * time.Second)
	var waiting, holders int
	if err := mh.Pool.QueryRow(context.Background(), `
		SELECT count(*) FILTER (WHERE NOT granted), count(*) FILTER (WHERE granted) FROM pg_locks
		 WHERE locktype = 'advisory'
		   AND ((classid::bigint << 32) | objid::bigint) = hashtextextended($1, 0)
	`, "pgmqtt:broker:"+l.BrokerID().String()).Scan(&waiting, &holders); err != nil {
		t.Fatal(err)
	}
	t.Logf("2 s after the break: %d backend holds the lock, %d waits for it", holders, waiting)

	select {
	case at := <-exited:
		t.Errorf("REPRODUCED: broker exited %.1fs after the break, its reconnect blocked behind its own old backend",
			at.Sub(broke).Seconds())
	case <-time.After(listener.LockReacquireDeadline + 5*time.Second):
		t.Logf("broker did not exit")
	}
}
