package engine_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/bo0tzz/pgmqtt/internal/engine"
	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
)

// Probes for the grill of #75, not for merging. No janitor runs in the
// harness: what is asserted is what CONNECT, the old connection's own end,
// the orphan sweep and the reap did.

func cleanStartWithExpiry(seconds uint32) func(*packets.Packet) {
	return func(p *packets.Packet) {
		p.Connect.Clean = true
		p.Properties.SessionExpiryInterval = seconds
		p.Properties.SessionExpiryIntervalFlag = true
	}
}

func closedByServer(c *enginetest.TestClient) bool {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := c.NextRaw(); err != nil {
			return true
		}
	}
	return false
}

func TestGrill75TakeoverMatrix(t *testing.T) {
	type shape struct {
		name       string
		old, new   []func(*packets.Packet)
		willAlways bool
		// willIfPublish: published only under the "publish" policy.
		willIfPublish  bool
		sessionPresent bool
	}
	shapes := []shape{
		{name: "v5 expiry 3600, delay 0; Clean Start 0",
			old: []func(*packets.Packet){withExpiry(3600)}, new: []func(*packets.Packet){withExpiry(3600)},
			willIfPublish: true, sessionPresent: true},
		{name: "v5 expiry 3600, delay 30; Clean Start 0",
			old: []func(*packets.Packet){withExpiry(3600)}, new: []func(*packets.Packet){withExpiry(3600)},
			sessionPresent: true},
		{name: "v5 expiry 3600, delay 0; Clean Start 1",
			old: []func(*packets.Packet){withExpiry(3600)}, new: []func(*packets.Packet){cleanStartWithExpiry(3600)},
			willAlways: true},
		{name: "v5 expiry 3600, delay 30; Clean Start 1",
			old: []func(*packets.Packet){withExpiry(3600)}, new: []func(*packets.Packet){cleanStartWithExpiry(3600)}},
		{name: "v5 expiry 0, delay 0; Clean Start 0",
			old: []func(*packets.Packet){withExpiry(0)}, new: []func(*packets.Packet){withExpiry(3600)},
			willAlways: true},
		{name: "v5 expiry 0, delay 30; Clean Start 0",
			old: []func(*packets.Packet){withExpiry(0)}, new: []func(*packets.Packet){withExpiry(3600)},
			willAlways: true},
		{name: "v5 no expiry property, delay 0; Clean Start 0",
			old: nil, new: []func(*packets.Packet){withExpiry(3600)},
			willAlways: true},
		{name: "3.1.1 CleanSession 1; CleanSession 0",
			old: []func(*packets.Packet){v3Session(true)}, new: []func(*packets.Packet){v3Session(false)},
			willAlways: true},
		{name: "3.1.1 CleanSession 0; CleanSession 0",
			old: []func(*packets.Packet){v3Session(false)}, new: []func(*packets.Packet){v3Session(false)},
			willIfPublish: true, sessionPresent: true},
		{name: "3.1.1 CleanSession 0; CleanSession 1",
			old: []func(*packets.Packet){v3Session(false)}, new: []func(*packets.Packet){v3Session(true)},
			willAlways: true},
	}
	delays := map[string]uint32{}
	for _, s := range shapes {
		if len(s.name) > 0 {
			delays[s.name] = 0
		}
	}
	delays["v5 expiry 3600, delay 30; Clean Start 0"] = 30
	delays["v5 expiry 3600, delay 30; Clean Start 1"] = 30
	delays["v5 expiry 0, delay 30; Clean Start 0"] = 30

	for _, policy := range []string{"publish", "suppress"} {
		t.Setenv("PGMQTT_GRILL_TAKEOVER_WILL", policy)
		mh := enginetest.NewMultiHarness(t, 2, nil)
		n := 0
		for _, sameBroker := range []bool{false, true} {
			for _, s := range shapes {
				n++
				id := fmt.Sprintf("m-%s-%d", policy, n)
				topic := id + "/will"
				name := fmt.Sprintf("%s, %s, same broker %v", policy, s.name, sameBroker)

				old := mh.Pods[0].Connect(t, id, append(s.old, withWill(topic, delays[s.name]))...)
				old.Subscribe(t, id+"/data", 1)
				target := mh.Pods[1]
				if sameBroker {
					target = mh.Pods[0]
				}
				c2 := target.Connect(t, id, append(s.new, withWill("next/"+id, 0))...)

				wantWill := 0
				if s.willAlways || s.willIfPublish && policy == "publish" {
					wantWill = 1
				}
				if got := published(t, mh, topic); got != wantWill {
					t.Errorf("%s: old will published %d times at CONNACK, want %d", name, got, wantWill)
				}
				if c2.SessionPresent != s.sessionPresent {
					t.Errorf("%s: Session Present %v", name, c2.SessionPresent)
				}
				wantSubs := 0
				if s.sessionPresent {
					wantSubs = 1
				}
				if got := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id=$1`, id); got != wantSubs {
					t.Errorf("%s: %d subscriptions, want %d", name, got, wantSubs)
				}
				if !closedByServer(old) {
					t.Errorf("%s: old connection still open", name)
				}
				old.Kill()
				time.Sleep(100 * time.Millisecond)
				if got := published(t, mh, topic); got != wantWill {
					t.Errorf("%s: old will published %d times after the old connection closed, want %d", name, got, wantWill)
				}
				if got := published(t, mh, "next/"+id); got != 0 {
					t.Errorf("%s: the new connection's will was published", name)
				}
				var next *string
				if err := mh.Pool.QueryRow(context.Background(),
					`SELECT will_topic FROM sessions WHERE client_id=$1 AND connected`, id).Scan(&next); err != nil ||
					next == nil || *next != "next/"+id {
					t.Errorf("%s: row does not hold the new connection's will: %v, %v", name, next, err)
				}
				c2.Close()
			}
		}
		mh.Stop()
	}
}

func seedOwnedRow(t *testing.T, mh *enginetest.MultiHarness, id string, owner uuid.UUID, expiry any, willTopic string, delay any) {
	t.Helper()
	exec(t, mh, `
		INSERT INTO sessions(client_id, broker_id, connected, protocol_version, clean_start,
		    expiry_interval, will_topic, will_payload, will_qos, will_retain, will_delay, last_seen)
		VALUES ($1, $2, true, 5, false, $3, $4, 'offline', 1, false, $5, now() - interval '1 hour')`,
		id, owner, expiry, willTopic, delay)
	exec(t, mh, `INSERT INTO subscriptions(client_id, topic_filter, qos) VALUES ($1, $1 || '/data', 1)`, id)
}

// A row that names a broker that died and has not been reaped, and a row
// that names this broker with no connection behind it.
func TestGrill75RowWithoutConnection(t *testing.T) {
	t.Setenv("PGMQTT_GRILL_TAKEOVER_WILL", "publish")
	mh := enginetest.NewMultiHarness(t, 2, nil)
	ctx := context.Background()
	dead := uuid.New()
	owners := map[string]uuid.UUID{"dead": dead, "orphan": mh.Pods[0].BrokerID}
	for kind, owner := range owners {
		for _, c := range []struct {
			expiry         int
			delay          int
			will           int
			sessionPresent bool
		}{
			{expiry: 0, delay: 0, will: 1},
			{expiry: 3600, delay: 0, will: 1, sessionPresent: true},
			{expiry: 3600, delay: 30, will: 0, sessionPresent: true},
		} {
			id := fmt.Sprintf("%s-%d-%d", kind, c.expiry, c.delay)
			topic := id + "/will"
			seedOwnedRow(t, mh, id, owner, c.expiry, topic, c.delay)
			c2 := mh.Pods[0].Connect(t, id, withExpiry(3600))
			if c2.SessionPresent != c.sessionPresent {
				t.Errorf("%s: Session Present %v", id, c2.SessionPresent)
			}
			if got := published(t, mh, topic); got != c.will {
				t.Errorf("%s: will published %d times, want %d", id, got, c.will)
			}
			if n, err := mh.Pods[1].Engine.EndSessionsOfBroker(ctx, dead); err != nil || n != 0 {
				t.Errorf("%s: reap after the CONNECT ended %d sessions, %v", id, n, err)
			}
			for _, pod := range mh.Pods {
				if err := pod.Engine.EndOrphanedSessionsForTest(ctx); err != nil {
					t.Errorf("%s: orphan sweep: %v", id, err)
				}
				if n, err := pod.Engine.FireDueWills(ctx); err != nil || n != 0 {
					t.Errorf("%s: FireDueWills published %d, %v", id, n, err)
				}
			}
			if got := published(t, mh, topic); got != c.will {
				t.Errorf("%s: will published %d times after reap and sweeps, want %d", id, got, c.will)
			}
			if s := snapshotSession(t, mh, id); !s.connected || s.brokerID == nil || *s.brokerID != mh.Pods[0].BrokerID {
				t.Errorf("%s: row after reap and sweeps: %+v", id, s)
			}
			c2.Close()
		}
	}
}

// The old connection dies on one broker while the client connects on the
// other, in both lock orders.
func TestGrill75EndSessionRace(t *testing.T) {
	t.Setenv("PGMQTT_GRILL_TAKEOVER_WILL", "publish")
	mh := enginetest.NewMultiHarness(t, 2, nil)
	slowWills(t, mh)
	round := 0
	for _, expiry := range []uint32{0, 3600} {
		for _, connectFirst := range []bool{false, true} {
			round++
			id := fmt.Sprintf("er-%d", round)
			topic := "slow/" + id
			name := fmt.Sprintf("expiry=%d connectFirst=%v", expiry, connectFirst)
			old := mh.Pods[0].Connect(t, id, withExpiry(expiry), withWill(topic, 0))
			old.Subscribe(t, id+"/data", 1)

			var c2 *enginetest.TestClient
			done := make(chan struct{})
			connect := func() {
				defer close(done)
				c2 = mh.Pods[1].Connect(t, id, withExpiry(3600))
			}
			if connectFirst {
				go connect()
				waitInSlowPublish(t, mh)
				old.Kill()
			} else {
				old.Kill()
				waitInSlowPublish(t, mh)
				go connect()
			}
			<-done
			time.Sleep(300 * time.Millisecond)
			if n := published(t, mh, topic); n != 1 {
				t.Errorf("%s: will published %d times", name, n)
			}
			if want := expiry != 0; c2.SessionPresent != want {
				t.Errorf("%s: Session Present %v", name, c2.SessionPresent)
			}
			if s := snapshotSession(t, mh, id); !s.connected || s.brokerID == nil || *s.brokerID != mh.Pods[1].BrokerID {
				t.Errorf("%s: row %+v", name, s)
			}
			c2.Close()
		}
	}
}

// A reap of the row's dead broker against a CONNECT, in both lock orders.
func TestGrill75ReapRace(t *testing.T) {
	t.Setenv("PGMQTT_GRILL_TAKEOVER_WILL", "publish")
	mh := enginetest.NewMultiHarness(t, 2, nil)
	slowWills(t, mh)
	ctx := context.Background()
	round := 0
	for _, expiry := range []int{0, 3600} {
		for _, connectFirst := range []bool{false, true} {
			round++
			dead := uuid.New()
			id := fmt.Sprintf("rr-%d", round)
			topic := "slow/" + id
			name := fmt.Sprintf("expiry=%d connectFirst=%v", expiry, connectFirst)
			seedOwnedRow(t, mh, id, dead, expiry, topic, 0)

			var (
				c2     *enginetest.TestClient
				reaped int
				done   = make(chan struct{})
			)
			connect := func() { c2 = mh.Pods[1].Connect(t, id, withExpiry(3600)) }
			reap := func() {
				n, err := mh.Pods[0].Engine.EndSessionsOfBroker(ctx, dead)
				if err != nil {
					t.Errorf("%s: reap: %v", name, err)
				}
				reaped = n
			}
			if connectFirst {
				go func() { defer close(done); connect() }()
				waitInSlowPublish(t, mh)
				reap()
			} else {
				go func() { defer close(done); reap() }()
				waitInSlowPublish(t, mh)
				connect()
			}
			<-done
			if want := map[bool]int{true: 0, false: 1}[connectFirst]; reaped != want {
				t.Errorf("%s: reap ended %d sessions, want %d", name, reaped, want)
			}
			if n := published(t, mh, topic); n != 1 {
				t.Errorf("%s: will published %d times", name, n)
			}
			if want := expiry != 0; c2.SessionPresent != want {
				t.Errorf("%s: Session Present %v", name, c2.SessionPresent)
			}
			c2.Close()
		}
	}
}

// The client sent DISCONNECT and the end of that connection is not
// recorded yet when it connects again: on the same broker the will stays
// discarded, on another broker the row is all there is (#71).
func TestGrill75DiscardedWillNotYetRecorded(t *testing.T) {
	t.Setenv("PGMQTT_GRILL_TAKEOVER_WILL", "publish")
	entered := make(chan string, 8)
	release := make(chan struct{})
	var armed atomic.Bool
	hold := func(e *engine.Engine) func() {
		e.SetGrillBeforeEndForTest(func(id string) {
			if armed.Load() {
				entered <- id
				<-release
			}
		})
		return nil
	}
	mh := enginetest.NewMultiHarness(t, 2, hold)
	armed.Store(true)
	for i, target := range []int{0, 1} {
		id := fmt.Sprintf("dw-%d", i)
		topic := id + "/will"
		old := mh.Pods[0].Connect(t, id, withExpiry(3600), withWill(topic, 0))
		old.Close()
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatalf("%s: old connection never reached its end", id)
		}
		armed.Store(false)
		c2 := mh.Pods[target].Connect(t, id, withExpiry(3600))
		armed.Store(true)
		release <- struct{}{}
		time.Sleep(200 * time.Millisecond)
		n := published(t, mh, topic)
		t.Logf("clean DISCONNECT, end not recorded, reconnect on broker %d: discarded will published %d times", target, n)
		if target == 0 && n != 0 {
			t.Errorf("same broker: discarded will published")
		}
		armed.Store(false)
		c2.Close()
		time.Sleep(100 * time.Millisecond)
		armed.Store(true)
	}
}
