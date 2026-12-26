package engine_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/bo0tzz/pgmqtt/internal/engine"
	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
)

// TestOvertakenCleanStartDoesNotWipeNewerSession: a Clean Start CONNECT
// that has taken the session row and is then overtaken by another CONNECT
// for the same client id must not delete what the newer session holds, nor
// clear the will and expiry timers set when the newer connection ended.
func TestOvertakenCleanStartDoesNotWipeNewerSession(t *testing.T) {
	t.Parallel()
	const id = "overtaken-clean"
	var (
		armed   atomic.Bool
		reached = make(chan struct{}, 1)
		release = make(chan struct{})
		pods    atomic.Int32
	)
	mh := enginetest.NewMultiHarness(t, 2, func(e *engine.Engine) func() {
		if pods.Add(1) == 1 {
			e.SetAfterOwnershipForTest(func(clientID string) {
				if clientID == id && armed.CompareAndSwap(true, false) {
					reached <- struct{}{}
					<-release
				}
			})
		}
		return nil
	})
	pub := mh.Pods[1].Connect(t, id+"-pub")
	defer pub.Close()

	armed.Store(true)
	var (
		wg        sync.WaitGroup
		overtaken *enginetest.TestClient
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		overtaken = mh.Pods[0].Connect(t, id, func(p *packets.Packet) {
			p.Connect.Clean = true
			p.Properties.SessionExpiryInterval = 3600
			p.Properties.SessionExpiryIntervalFlag = true
		})
	}()
	<-reached

	newer := mh.Pods[1].Connect(t, id, persistent, withWill("overtaken/will", 600))
	newer.Subscribe(t, "overtaken/#", 1)
	pub.Publish(t, "overtaken/a", []byte("m1"), 1, false)
	if pk := nextUnacked(newer, 5*time.Second); pk == nil {
		t.Fatal("the newer connection never got m1")
	}
	newer.Kill()
	waitAway(t, mh, id)

	close(release)
	wg.Wait()
	defer overtaken.Kill()
	// Long enough for the overtaken CONNECT to finish whatever it still does.
	time.Sleep(300 * time.Millisecond)

	ctx := context.Background()
	var subs, dels int
	var willAt, expiresAt *time.Time
	if err := mh.Pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM subscriptions WHERE client_id=$1),
		       (SELECT count(*) FROM deliveries WHERE client_id=$1),
		       will_fire_at, session_expires_at
		  FROM sessions WHERE client_id=$1`, id).Scan(&subs, &dels, &willAt, &expiresAt); err != nil {
		t.Fatal(err)
	}
	if subs != 1 || dels != 1 {
		t.Errorf("newer session after the overtaken CONNECT finished: %d subscriptions, %d deliveries, want 1 and 1", subs, dels)
	}
	if willAt == nil || expiresAt == nil {
		t.Errorf("newer session's timers after the overtaken CONNECT finished: will_fire_at=%v session_expires_at=%v, want both set",
			willAt, expiresAt)
	}
}

// TestFirstConnectDoesNotAdoptLeftoverDeliveries: deliveries has no
// foreign key to sessions, so rows can be left for a client id whose
// session is gone. A CONNECT that finds no session starts a new one, and
// a new session has nothing queued, Clean Start or not.
func TestFirstConnectDoesNotAdoptLeftoverDeliveries(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	exec(t, mh, `
		WITH m AS (
			INSERT INTO messages(topic, payload, qos, retain) VALUES ('leftover/a', 'old', 1, false) RETURNING id
		)
		INSERT INTO deliveries(client_id, message_id, qos, state) SELECT 'leftover-1', id, 1, 0 FROM m`)

	c := mh.Pods[0].Connect(t, "leftover-1", persistent)
	defer c.Close()
	if c.SessionPresent {
		t.Fatal("Session Present 1 for a client id with no session")
	}
	if pk := nextPublish(c, 500*time.Millisecond); pk != nil {
		t.Errorf("a new session received %q on %q, queued for a session that is gone", pk.Payload, pk.TopicName)
	}
	var left int
	if err := mh.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM deliveries WHERE client_id='leftover-1'`).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left != 0 {
		t.Errorf("%d deliveries of the session that is gone are still there", left)
	}
}
