package janitor_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
	"github.com/bo0tzz/pgmqtt/internal/janitor"
)

func persistentFor(seconds uint32) func(*packets.Packet) {
	return func(p *packets.Packet) {
		p.Connect.Clean = false
		p.Properties.SessionExpiryInterval = seconds
		p.Properties.SessionExpiryIntervalFlag = true
	}
}

// heldPublish publishes topic at QoS 1 in a transaction it leaves open and
// returns that transaction's commit: a publish that has matched the
// subscriptions there were and is still under way.
func heldPublish(t *testing.T, h *enginetest.Harness, topic string) (commit func()) {
	t.Helper()
	ctx := context.Background()
	tx, err := h.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	var queued int64
	if err := tx.QueryRow(ctx, `
		SELECT delivered_count FROM mqtt_publish($1, 'old'::bytea, 1::smallint, false, NULL, 'held-pub', 0)
	`, topic).Scan(&queued); err != nil {
		t.Fatal(err)
	}
	if queued != 1 {
		t.Fatalf("setup: the held publish queued for %d sessions, want 1", queued)
	}
	return func() {
		t.Helper()
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

func nextPublish(c *enginetest.TestClient, timeout time.Duration) *packets.Packet {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		pk := c.TryRead(time.Until(deadline))
		if pk == nil {
			return nil
		}
		if pk.FixedHeader.Type == packets.Publish {
			return pk
		}
	}
	return nil
}

// expectOnlyNew subscribes c to new/#, has a message published there and
// fails if c receives anything else: whatever was queued for an earlier
// session on c's client id is in the queue ahead of it.
func expectOnlyNew(t *testing.T, h *enginetest.Harness, c *enginetest.TestClient, beforePublish func()) {
	t.Helper()
	c.Subscribe(t, "new/#", 1)
	if beforePublish != nil {
		beforePublish()
	}
	pub := h.Connect(t, "new-pub")
	defer pub.Close()
	pub.Publish(t, "new/y", []byte("new"), 1, false)
	got := false
	for {
		wait := 5 * time.Second
		if got {
			wait = 500 * time.Millisecond
		}
		pk := nextPublish(c, wait)
		if pk == nil {
			break
		}
		if pk.TopicName != "new/y" {
			t.Errorf("received %q on %q: queued for a session that has ended", pk.Payload, pk.TopicName)
			continue
		}
		got = true
	}
	if !got {
		t.Error("never received the message on new/y")
	}
}

// TestPublishUnderWayAtExpiryIsNotDelivered holds a publish open across
// the janitor's expiry of the subscriber's session. The publish matched
// the old session's subscription and commits its delivery after the
// session is gone; the client's next session must not receive it
// [MQTT-4.1.0-2].
func TestPublishUnderWayAtExpiryIsNotDelivered(t *testing.T) {
	h := enginetest.NewHarness(t)
	ctx := context.Background()

	sub := h.Connect(t, "expiring", persistentFor(1))
	sub.Subscribe(t, "old/#", 1)
	sub.Disconnect(t)
	time.Sleep(200 * time.Millisecond)
	commit := heldPublish(t, h, "old/x")

	time.Sleep(1200 * time.Millisecond)
	jt := janitor.New(h.Pool, h.Engine, warnLogger())
	if err := jt.Tick(ctx); err != nil {
		t.Fatalf("tick: %v", err)
	}
	if n := count(t, h, `SELECT count(*) FROM sessions WHERE client_id='expiring'`); n != 0 {
		t.Fatalf("setup: session not expired (%d rows)", n)
	}

	again := h.Connect(t, "expiring", persistentFor(60))
	defer again.Close()
	if again.SessionPresent {
		t.Fatal("setup: Session Present 1 after the session expired")
	}
	// Committed once the new session is there: what a CONNECT finds
	// queued for a client id with no session it deletes anyway.
	expectOnlyNew(t, h, again, commit)
}

// TestExpiryThatKeepsTheRowChangesItsGeneration: an expired session whose
// will is still to be published keeps its row and loses its state. What a
// publish under way queues for it afterwards must not carry the
// generation the row has from then on.
func TestExpiryThatKeepsTheRowChangesItsGeneration(t *testing.T) {
	h := enginetest.NewHarness(t)
	ctx := context.Background()

	sub := h.Connect(t, "expiring-will", persistentFor(3600), func(p *packets.Packet) {
		p.Connect.WillFlag = true
		p.Connect.WillTopic = "will/expiring"
		p.Connect.WillPayload = []byte("gone")
		p.Connect.WillQos = 1
		p.Connect.WillProperties.WillDelayInterval = 3600
	})
	sub.Subscribe(t, "old/#", 1)
	sub.Kill()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if count(t, h, `SELECT count(*) FROM sessions WHERE client_id='expiring-will' AND NOT connected`) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("setup: the connection's end was never recorded")
		}
	}
	commit := heldPublish(t, h, "old/x")

	if _, err := h.Pool.Exec(ctx,
		`UPDATE sessions SET session_expires_at = now() - interval '1 second' WHERE client_id='expiring-will'`); err != nil {
		t.Fatal(err)
	}
	jt := janitor.New(h.Pool, h.Engine, warnLogger())
	if err := jt.ExpireSessionsForTest(ctx); err != nil {
		t.Fatalf("expire sessions: %v", err)
	}
	if n := count(t, h, `SELECT count(*) FROM sessions WHERE client_id='expiring-will'`); n != 1 {
		t.Fatalf("setup: the row with the will is gone (%d rows)", n)
	}
	if n := count(t, h, `SELECT count(*) FROM subscriptions WHERE client_id='expiring-will'`); n != 0 {
		t.Fatalf("setup: %d subscriptions survived the expiry", n)
	}
	commit()
	if n := count(t, h, `
		SELECT count(*) FROM deliveries d JOIN sessions s USING (client_id)
		 WHERE d.client_id='expiring-will' AND d.session_generation = s.generation`); n != 0 {
		t.Errorf("the delivery committed after the expiry carries the generation the row has now")
	}
}

// TestExpiryUnderPublishLoadDeliversNothingToTheNextSession holds nothing
// open: publishers run flat out while sessions expire. Every expiry
// leaves deliveries behind, which the client's next session used to
// receive.
func TestExpiryUnderPublishLoadDeliversNothingToTheNextSession(t *testing.T) {
	h := enginetest.NewHarness(t)
	ctx := context.Background()

	const rounds, publishers = 6, 4
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < publishers; i++ {
		pub := h.Connect(t, fmt.Sprintf("load-pub-%d", i))
		defer pub.Close()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				pub.Publish(t, "load/x", []byte("m"), 1, false)
			}
		}()
	}
	defer wg.Wait()
	defer close(stop)

	jt := janitor.New(h.Pool, h.Engine, warnLogger())
	jt.SetJobIntervals(map[string]time.Duration{
		janitor.JobExpireSessions:        0,
		janitor.JobSweepOrphanDeliveries: time.Hour,
		janitor.JobSweepOrphanMessages:   time.Hour,
	})
	leftBehind := 0
	for r := 0; r < rounds; r++ {
		id := fmt.Sprintf("load-sub-%d", r)
		sub := h.Connect(t, id, persistentFor(1))
		sub.Subscribe(t, "load/#", 1)
		sub.Disconnect(t)
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			if err := jt.Tick(ctx); err != nil {
				t.Fatalf("tick: %v", err)
			}
			if count(t, h, `SELECT count(*) FROM sessions WHERE client_id=$1`, id) == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("session %s never expired", id)
			}
		}
		time.Sleep(100 * time.Millisecond)
		if count(t, h, `SELECT count(*) FROM deliveries WHERE client_id=$1`, id) > 0 {
			leftBehind++
		}
		again := h.Connect(t, id, persistentFor(60))
		if pk := nextPublish(again, 300*time.Millisecond); pk != nil {
			t.Errorf("round %d: a new session with no subscriptions received a message on %q", r, pk.TopicName)
		}
		again.Close()
	}
	// Otherwise the rounds above passed without the race they are about.
	if leftBehind == 0 {
		t.Skip("no expiry left a delivery behind this time; nothing was tested")
	}
	t.Logf("%d of %d expiries left deliveries behind; none was delivered", leftBehind, rounds)
}

// TestRepairDeletesDeliveriesWithTheSession: deliveries do not cascade
// from sessions, so a stranded session that is deleted takes its queue
// with it explicitly.
func TestRepairDeletesDeliveriesWithTheSession(t *testing.T) {
	h := enginetest.NewHarness(t)
	ctx := context.Background()
	if _, err := h.Pool.Exec(ctx, `
		WITH s AS (
			INSERT INTO sessions (client_id, protocol_version, clean_start, connected, expiry_interval)
			VALUES ('stranded', 5, true, false, 0) RETURNING client_id
		), m AS (
			INSERT INTO messages(topic, payload, qos, retain) VALUES ('stranded/a', 'm', 1, false) RETURNING id
		)
		INSERT INTO deliveries(client_id, message_id, qos, state) SELECT s.client_id, m.id, 1, 0 FROM s, m`); err != nil {
		t.Fatal(err)
	}
	jt := janitor.New(h.Pool, h.Engine, warnLogger())
	jt.SetJobIntervals(map[string]time.Duration{
		janitor.JobRepairSessions:        0,
		janitor.JobSweepOrphanDeliveries: time.Hour,
	})
	jt.SetOrphanGrace(time.Hour)
	if err := jt.Tick(ctx); err != nil {
		t.Fatalf("tick: %v", err)
	}
	if n := count(t, h, `SELECT count(*) FROM sessions WHERE client_id='stranded'`); n != 0 {
		t.Fatalf("setup: the stranded session was not deleted")
	}
	if n := count(t, h, `SELECT count(*) FROM deliveries WHERE client_id='stranded'`); n != 0 {
		t.Errorf("%d deliveries of the deleted session are still there", n)
	}
}
