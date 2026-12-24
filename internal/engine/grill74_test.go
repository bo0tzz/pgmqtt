package engine_test

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/bo0tzz/pgmqtt/internal/engine"
	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
	"github.com/bo0tzz/pgmqtt/internal/listener"
)

// Probes for the #74 grill. Not for merging as they are: each states
// what must hold, fails on the code the issue describes, and passes on
// the prototype fix.

func receiveMax(n uint16) func(*packets.Packet) {
	return func(p *packets.Packet) { p.Properties.ReceiveMaximum = n }
}

func cleanStartKeep(p *packets.Packet) {
	p.Connect.Clean = true
	p.Properties.SessionExpiryInterval = 3600
	p.Properties.SessionExpiryIntervalFlag = true
}

func sendAck(t *testing.T, c *enginetest.TestClient, typ byte, pid uint16) {
	t.Helper()
	pk := &packets.Packet{FixedHeader: packets.FixedHeader{Type: typ}, PacketID: pid}
	if typ == packets.Pubrel {
		pk.FixedHeader.Qos = 1
	}
	if err := c.WritePacket(pk); err != nil {
		t.Fatalf("write ack type %d: %v", typ, err)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func withListeners(t *testing.T, mh *enginetest.MultiHarness) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	for _, p := range mh.Pods {
		l, err := listener.Start(context.Background(), mh.URL, p.Engine, logger)
		if err != nil {
			t.Fatalf("listener: %v", err)
		}
		t.Cleanup(l.Stop)
		p.Engine.SetBrokerID(l.BrokerID())
		p.Engine.SetTakeoverNotifier(listener.NewTakeoverNotifier(mh.Pool))
		p.BrokerID = l.BrokerID()
	}
}

// Point 1, resumed session. Two devices share a client id. The second
// takes the session over on another broker and is resent what the first
// had in flight; the first, whose connection its broker has not closed
// yet, then acknowledges it. The second device's own acknowledgement
// must still give its Receive Maximum slot back.
func TestG74StaleAckMustNotLeakTheNewConnectionsSlot(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 2, nil)
	const id = "g74-slot"
	old := mh.Pods[0].Connect(t, id, persistent, receiveMax(1))
	defer old.Kill()
	old.Subscribe(t, "g74/#", 1)
	// No listener runs, so a broker only wakes its own senders, and the
	// old connection stays open after the takeover.
	pub0 := mh.Pods[0].Connect(t, id+"-pub0")
	defer pub0.Close()
	pub := mh.Pods[1].Connect(t, id+"-pub")
	defer pub.Close()

	pub0.Publish(t, "g74/a", []byte("m1"), 1, false)
	first := nextUnacked(old, 5*time.Second)
	if first == nil {
		t.Fatalf("old connection never got m1")
	}

	nu := mh.Pods[1].Connect(t, id, persistent, receiveMax(1))
	defer nu.Kill()
	resent := nextUnacked(nu, 5*time.Second)
	if resent == nil || !resent.FixedHeader.Dup || resent.PacketID != first.PacketID {
		t.Fatalf("new connection was not resent m1 under its packet id: %+v", resent)
	}

	sendAck(t, old, packets.Puback, first.PacketID)
	time.Sleep(300 * time.Millisecond)
	t.Logf("after the old connection's PUBACK: %v", deliveriesOf(t, mh.Pool, id))
	sendAck(t, nu, packets.Puback, resent.PacketID)

	pub.Publish(t, "g74/a", []byte("m2"), 1, false)
	if pk := nextUnacked(nu, 3*time.Second); pk == nil {
		t.Fatalf("new connection got nothing after acknowledging: its one Receive Maximum slot is gone (rows: %v)",
			deliveriesOf(t, mh.Pool, id))
	}
}

// Point 1, new session. The second device starts clean, so its first
// delivery gets the packet id the first device still has in flight. The
// first device's late acknowledgement is for another message and must
// not touch the new session's row.
func TestG74StaleAckMustNotTouchANewSessionsDelivery(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		qos  byte
		ack  byte
	}{
		{"puback", 1, packets.Puback},
		{"pubrec", 2, packets.Pubrec},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mh := enginetest.NewMultiHarness(t, 2, nil)
			id := "g74-new-" + tc.name
			old := mh.Pods[0].Connect(t, id, persistent)
			defer old.Kill()
			old.Subscribe(t, "g74/#", tc.qos)
			pub0 := mh.Pods[0].Connect(t, id+"-pub0")
			defer pub0.Close()
			pub := mh.Pods[1].Connect(t, id+"-pub")
			defer pub.Close()

			pub0.Publish(t, "g74/a", []byte("m1"), tc.qos, false)
			first := nextUnacked(old, 5*time.Second)
			if first == nil {
				t.Fatalf("old connection never got m1")
			}

			nu := mh.Pods[1].Connect(t, id, cleanStartKeep)
			nu.Subscribe(t, "g74/#", tc.qos)
			pub.Publish(t, "g74/a", []byte("m2"), tc.qos, false)
			second := nextUnacked(nu, 5*time.Second)
			if second == nil || string(second.Payload) != "m2" {
				t.Fatalf("new connection never got m2: %+v", second)
			}
			if second.PacketID != first.PacketID {
				t.Skipf("packet ids differ (%d, %d): the probe needs them equal", first.PacketID, second.PacketID)
			}

			sendAck(t, old, tc.ack, first.PacketID)
			time.Sleep(300 * time.Millisecond)
			rows := deliveriesOf(t, mh.Pool, id)
			if len(rows) != 1 || rows[0].state != 1 {
				t.Errorf("after the old connection's ack, the new session's delivery: %v, want one row in state 1", rows)
			}

			// The new device lost its connection before it saw m2.
			nu.Kill()
			again := mh.Pods[1].Connect(t, id, persistent)
			defer again.Kill()
			pk := nextUnacked(again, 2*time.Second)
			if pk == nil || string(pk.Payload) != "m2" || !pk.FixedHeader.Dup {
				t.Errorf("on resume the new session was not resent m2: %+v", pk)
			}
		})
	}
}

// blockAfterOwnership makes CONNECTs for id on this engine wait, after
// their ownership transaction has committed, until release is closed.
type connectGate struct {
	id      string
	armed   atomic.Bool
	reached chan struct{}
	release chan struct{}
}

func newConnectGate(id string) *connectGate {
	return &connectGate{id: id, reached: make(chan struct{}, 1), release: make(chan struct{})}
}

func (g *connectGate) install(e *engine.Engine) func() {
	e.SetAfterOwnershipForTest(func(clientID string) {
		if clientID == g.id && g.armed.CompareAndSwap(true, false) {
			g.reached <- struct{}{}
			<-g.release
		}
	})
	return nil
}

// Point 2. A clean-start CONNECT that has committed its takeover and is
// then overtaken by another CONNECT for the same client id must not
// delete what the newer connection's session holds, nor clear the will
// and expiry timers set when the newer connection ended.
func TestG74OvertakenCleanStartMustNotWipeTheNewerSession(t *testing.T) {
	t.Parallel()
	const id = "g74-clean"
	gate := newConnectGate(id)
	var n atomic.Int32
	mh := enginetest.NewMultiHarness(t, 2, func(e *engine.Engine) func() {
		if n.Add(1) == 1 {
			return gate.install(e)
		}
		return nil
	})
	pub := mh.Pods[1].Connect(t, id+"-pub")
	defer pub.Close()

	gate.armed.Store(true)
	var (
		wg    sync.WaitGroup
		stale *enginetest.TestClient
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		stale = mh.Pods[0].Connect(t, id, cleanStartKeep)
	}()
	<-gate.reached

	nu := mh.Pods[1].Connect(t, id, persistent, func(p *packets.Packet) {
		p.Connect.WillFlag = true
		p.Connect.WillTopic = "g74/will"
		p.Connect.WillPayload = []byte("gone")
		p.Connect.WillProperties.WillDelayInterval = 600
	})
	nu.Subscribe(t, "g74/#", 1)
	pub.Publish(t, "g74/a", []byte("m1"), 1, false)
	if pk := nextUnacked(nu, 5*time.Second); pk == nil {
		t.Fatalf("newer connection never got m1")
	}
	nu.Kill()
	waitFor(t, "the newer connection's end to be recorded", func() bool {
		var connected bool
		_ = mh.Pool.QueryRow(context.Background(),
			`SELECT connected FROM sessions WHERE client_id=$1`, id).Scan(&connected)
		return !connected
	})

	close(gate.release)
	wg.Wait()
	defer stale.Kill()
	time.Sleep(300 * time.Millisecond)

	var subs, dels int
	var willAt, expiresAt *time.Time
	ctx := context.Background()
	if err := mh.Pool.QueryRow(ctx, `SELECT count(*) FROM subscriptions WHERE client_id=$1`, id).Scan(&subs); err != nil {
		t.Fatal(err)
	}
	if err := mh.Pool.QueryRow(ctx, `SELECT count(*) FROM deliveries WHERE client_id=$1`, id).Scan(&dels); err != nil {
		t.Fatal(err)
	}
	if err := mh.Pool.QueryRow(ctx,
		`SELECT will_fire_at, session_expires_at FROM sessions WHERE client_id=$1`, id).Scan(&willAt, &expiresAt); err != nil {
		t.Fatal(err)
	}
	if subs != 1 || dels != 1 {
		t.Errorf("newer session after the overtaken CONNECT finished: %d subscriptions, %d deliveries, want 1 and 1", subs, dels)
	}
	if willAt == nil || expiresAt == nil {
		t.Errorf("newer session's timers after the overtaken CONNECT finished: will_fire_at=%v session_expires_at=%v, want both set", willAt, expiresAt)
	}
}

// Point 2, registration. Observation only: how long a CONNECT that was
// overtaken on another broker between its commit and its registration
// stays connected, and whether it can still change the session.
func TestG74OvertakenConnectAcrossBrokers(t *testing.T) {
	t.Parallel()
	const id = "g74-reg"
	gate := newConnectGate(id)
	var n atomic.Int32
	mh := enginetest.NewMultiHarness(t, 2, func(e *engine.Engine) func() {
		if n.Add(1) == 1 {
			return gate.install(e)
		}
		return nil
	})
	withListeners(t, mh)

	gate.armed.Store(true)
	var (
		wg    sync.WaitGroup
		stale *enginetest.TestClient
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		stale = mh.Pods[0].Connect(t, id, persistent)
	}()
	<-gate.reached
	nu := mh.Pods[1].Connect(t, id, persistent)
	defer nu.Kill()
	time.Sleep(200 * time.Millisecond)
	close(gate.release)
	wg.Wait()
	defer stale.Kill()
	start := time.Now()

	stale.Subscribe(t, "g74/stale/#", 1)
	var subs int
	if err := mh.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM subscriptions WHERE client_id=$1`, id).Scan(&subs); err != nil {
		t.Fatal(err)
	}
	t.Logf("subscriptions on the newer connection's session after the overtaken connection subscribed: %d", subs)

	_ = stale.Conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	for {
		pk, err := stale.NextRaw()
		if err != nil {
			var ne interface{ Timeout() bool }
			if errors.As(err, &ne) && ne.Timeout() {
				t.Logf("overtaken connection still open after 15 s")
			} else {
				t.Logf("overtaken connection closed after %v (%v)", time.Since(start).Round(100*time.Millisecond), err)
			}
			return
		}
		t.Logf("overtaken connection was sent packet type %d reason 0x%02x", pk.FixedHeader.Type, pk.ReasonCode)
	}
}

// Point 3. If the resend of what a resumed session had in flight fails,
// the connection must not carry on as if it had happened.
func TestG74FailedResumeMustNotLeaveInflightUnsent(t *testing.T) {
	t.Parallel()
	const id = "g74-resume"
	var fail atomic.Bool
	h := enginetest.NewHarnessWith(t, func(e *engine.Engine) func() {
		e.SetGrillFault(func(site, clientID string) error {
			if site == "resume" && clientID == id && fail.CompareAndSwap(true, false) {
				return errors.New("injected: resume query failed")
			}
			return nil
		})
		return nil
	})
	sub := h.Connect(t, id, persistent)
	sub.Subscribe(t, "g74/#", 1)
	pub := h.Connect(t, id+"-pub")
	defer pub.Close()
	pub.Publish(t, "g74/a", []byte("m1"), 1, false)
	if pk := nextUnacked(sub, 5*time.Second); pk == nil {
		t.Fatalf("never got m1")
	}
	sub.Kill()
	waitFor(t, "the end of the first connection", func() bool {
		var connected bool
		_ = h.Pool.QueryRow(context.Background(),
			`SELECT connected FROM sessions WHERE client_id=$1`, id).Scan(&connected)
		return !connected
	})

	fail.Store(true)
	again := h.Connect(t, id, persistent)
	defer again.Kill()
	pub.Publish(t, "g74/a", []byte("m2"), 1, false)

	_ = again.Conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	for {
		pk, err := again.NextRaw()
		if err != nil {
			var ne interface{ Timeout() bool }
			if errors.As(err, &ne) && ne.Timeout() {
				t.Fatalf("connection open, m1 not resent (rows: %v)", deliveriesOf(t, h.Pool, id))
			}
			t.Logf("connection closed: %v", err)
			break
		}
		if pk.FixedHeader.Type == packets.Disconnect {
			t.Logf("DISCONNECT reason 0x%02x", pk.ReasonCode)
			continue
		}
		if pk.FixedHeader.Type != packets.Publish {
			continue
		}
		if string(pk.Payload) == "m2" {
			t.Fatalf("m2 was sent on a connection that was never resent m1 (rows: %v)", deliveriesOf(t, h.Pool, id))
		}
		t.Fatalf("unexpected PUBLISH %q", pk.Payload)
	}

	// The reconnect that follows gets both, in order.
	third := h.Connect(t, id, persistent)
	defer third.Kill()
	for _, want := range []string{"m1", "m2"} {
		pk := nextUnacked(third, 3*time.Second)
		if pk == nil || string(pk.Payload) != want {
			t.Fatalf("after reconnecting, want %s next, got %+v", want, pk)
		}
		puback(t, third, pk)
	}
}

// Point 4. A claim that commits while its reply is lost leaves a row in
// flight that was never written. The client must get it ahead of what
// was queued behind it: on this connection, or on the one it opens
// after this one is closed.
func TestG74ClaimOfUnknownOutcomeMustStillBeSent(t *testing.T) {
	t.Parallel()
	const id = "g74-claim"
	var fail atomic.Bool
	h := enginetest.NewHarnessWith(t, func(e *engine.Engine) func() {
		e.SetGrillFault(func(site, clientID string) error {
			if site == "claim-reply" && clientID == id && fail.CompareAndSwap(true, false) {
				return errors.New("injected: reply to the claim lost")
			}
			return nil
		})
		return nil
	})
	sub := h.Connect(t, id, persistent, receiveMax(2))
	defer sub.Kill()
	sub.Subscribe(t, "g74/#", 1)
	pub := h.Connect(t, id+"-pub")
	defer pub.Close()

	fail.Store(true)
	pub.Publish(t, "g74/a", []byte("m1"), 1, false)
	time.Sleep(200 * time.Millisecond)
	t.Logf("after the lost reply: %v", deliveriesOf(t, h.Pool, id))
	pub.Publish(t, "g74/a", []byte("m2"), 1, false)

	var got []string
	collect := func(c *enginetest.TestClient) (closed bool) {
		_ = c.Conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		for len(got) < 2 {
			pk, err := c.NextRaw()
			if err != nil {
				var ne interface{ Timeout() bool }
				return !(errors.As(err, &ne) && ne.Timeout())
			}
			if pk.FixedHeader.Type != packets.Publish {
				continue
			}
			got = append(got, string(pk.Payload))
			puback(t, c, &pk)
		}
		return false
	}
	if collect(sub) {
		t.Logf("connection closed after %v; reconnecting", got)
		again := h.Connect(t, id, persistent, receiveMax(2))
		defer again.Kill()
		collect(again)
		sub = again
	}
	if len(got) != 2 || got[0] != "m1" || got[1] != "m2" {
		t.Fatalf("received %v, want [m1 m2] (rows: %v)", got, deliveriesOf(t, h.Pool, id))
	}
	waitFor(t, "both deliveries to be acknowledged away", func() bool {
		return len(deliveriesOf(t, h.Pool, id)) == 0
	})
}

// Point 5. A v5 client whose session is taken over is told so before
// its connection is closed; a 3.1.1 client has no such packet.
func TestG74TakeoverTellsAV5Client(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 2, nil)
	withListeners(t, mh)
	for _, tc := range []struct {
		name  string
		v     byte
		cross bool
	}{
		{"v5/same-broker", 5, false},
		{"v5/other-broker", 5, true},
		{"v311/same-broker", 4, false},
		{"v311/other-broker", 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			id := "g74-8e-" + tc.name
			opts := func(p *packets.Packet) {
				p.ProtocolVersion = tc.v
				p.Connect.Clean = false
			}
			old := mh.Pods[0].Connect(t, id, opts)
			defer old.Kill()
			// A connection taken over before its sender has started is
			// closed with nothing sent; the SUBACK shows it is past that.
			old.Subscribe(t, "g74/8e", 0)
			newPod := mh.Pods[0]
			if tc.cross {
				newPod = mh.Pods[1]
			}
			nu := newPod.Connect(t, id, opts)
			defer nu.Kill()

			_ = old.Conn.SetReadDeadline(time.Now().Add(8 * time.Second))
			pk, err := old.NextRaw()
			if tc.v == 4 {
				if err == nil {
					t.Fatalf("3.1.1 client was sent packet type %d before the close", pk.FixedHeader.Type)
				}
				return
			}
			if err != nil {
				t.Fatalf("v5 client's connection closed with nothing sent (%v), want DISCONNECT 0x8E first", err)
			}
			if pk.FixedHeader.Type != packets.Disconnect || pk.ReasonCode != 0x8E {
				t.Fatalf("v5 client was sent type %d reason 0x%02x, want DISCONNECT 0x8E", pk.FixedHeader.Type, pk.ReasonCode)
			}
			if _, err := old.NextRaw(); err == nil {
				t.Fatalf("connection still open after the DISCONNECT")
			}
		})
	}
}

// Point 1, the case the token check lets through without the row lock:
// the old connection's acknowledgement is already running when the
// session is taken over, so it still deletes the row, which the new
// connection has meanwhile resent. That acknowledgement is a true one
// for that message. What has to hold is the new connection's window.
func TestG74AckInProgressWhenTheSessionIsTakenOver(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 2, nil)
	const id = "g74-inprogress"
	ctx := context.Background()
	old := mh.Pods[0].Connect(t, id, persistent, receiveMax(1))
	defer old.Kill()
	old.Subscribe(t, "g74/#", 1)
	pub0 := mh.Pods[0].Connect(t, id+"-pub0")
	defer pub0.Close()
	pub := mh.Pods[1].Connect(t, id+"-pub")
	defer pub.Close()

	pub0.Publish(t, "g74/a", []byte("m1"), 1, false)
	first := nextUnacked(old, 5*time.Second)
	if first == nil {
		t.Fatalf("old connection never got m1")
	}

	tx, err := mh.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT 1 FROM deliveries WHERE client_id=$1 FOR UPDATE`, id); err != nil {
		t.Fatal(err)
	}
	sendAck(t, old, packets.Puback, first.PacketID)
	waitFor(t, "the old connection's acknowledgement to be waiting on the row", func() bool {
		var n int
		_ = mh.Pool.QueryRow(ctx, `
			SELECT count(*) FROM pg_stat_activity
			 WHERE datname = current_database() AND wait_event_type = 'Lock'
			   AND query LIKE '%DELETE FROM deliveries%' AND pid <> pg_backend_pid()`).Scan(&n)
		return n == 1
	})

	type connected struct{ c *enginetest.TestClient }
	done := make(chan connected, 1)
	go func() { done <- connected{mh.Pods[1].Connect(t, id, persistent, receiveMax(1))} }()
	var nu *enginetest.TestClient
	select {
	case r := <-done:
		nu = r.c
		t.Logf("the takeover did not wait for the acknowledgement in progress")
	case <-time.After(time.Second):
		t.Logf("the takeover waits for the acknowledgement in progress")
	}
	// Let the new connection resend before the old acknowledgement lands.
	time.Sleep(300 * time.Millisecond)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if nu == nil {
		nu = (<-done).c
	}
	defer nu.Kill()
	resent := nextUnacked(nu, time.Second)
	time.Sleep(200 * time.Millisecond)
	t.Logf("new connection was resent: %v; rows after the old acknowledgement finished: %v",
		resent != nil, deliveriesOf(t, mh.Pool, id))
	if resent != nil {
		sendAck(t, nu, packets.Puback, resent.PacketID)
	}
	pub.Publish(t, "g74/a", []byte("m2"), 1, false)
	if pk := nextUnacked(nu, 3*time.Second); pk == nil || string(pk.Payload) != "m2" {
		t.Fatalf("new connection did not get m2: %+v (rows: %v)", pk, deliveriesOf(t, mh.Pool, id))
	}
}
