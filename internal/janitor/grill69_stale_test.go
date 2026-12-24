package janitor_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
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

// TestGrill69StaleDeliveryAfterExpiry holds a publish transaction open
// across the janitor's expiry of the subscriber's session, which is the
// interleaving #69 describes: the publish matched the old session's
// subscription, and commits its delivery after the session is gone.
func TestGrill69StaleDeliveryAfterExpiry(t *testing.T) {
	h := enginetest.NewHarness(t)
	ctx := context.Background()

	sub := h.Connect(t, "stale-sub", persistentFor(1))
	sub.Subscribe(t, "stale/#", 1)
	sub.Disconnect(t)
	time.Sleep(200 * time.Millisecond)

	tx, err := h.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	var delivered int64
	if err := tx.QueryRow(ctx, `
		SELECT delivered_count FROM mqtt_publish('stale/x', 'old'::bytea, 1::smallint, false, NULL, 'pub', 0)
	`).Scan(&delivered); err != nil {
		t.Fatal(err)
	}
	if delivered != 1 {
		t.Fatalf("setup: publish matched %d subscribers, want 1", delivered)
	}

	time.Sleep(1200 * time.Millisecond)
	jt := janitor.New(h.Pool, h.Engine, warnLogger())
	if err := jt.Tick(ctx); err != nil {
		t.Fatalf("tick: %v", err)
	}
	if n := count(t, h, `SELECT count(*) FROM sessions WHERE client_id='stale-sub'`); n != 0 {
		t.Fatalf("setup: session not expired (%d rows)", n)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := jt.Tick(ctx); err != nil {
		t.Fatalf("tick: %v", err)
	}
	orphans := count(t, h, `SELECT count(*) FROM deliveries WHERE client_id='stale-sub'`)
	t.Logf("deliveries left for the expired session after another janitor tick: %d", orphans)

	again := h.Connect(t, "stale-sub", persistentFor(60))
	defer again.Close()
	t.Logf("reconnect: sessionPresent=%v", again.SessionPresent)
	pk := again.TryRead(2 * time.Second)
	if pk != nil && pk.FixedHeader.Type == packets.Publish {
		t.Errorf("REPRODUCED: new session (sessionPresent=%v, no subscriptions) received %q on %q",
			again.SessionPresent, pk.Payload, pk.TopicName)
	}
}

// TestGrill69StaleDeliveryNatural does not hold anything open: publishers
// publish as fast as they can while sessions expire, and the test counts
// how many expiries leave a delivery behind.
func TestGrill69StaleDeliveryNatural(t *testing.T) {
	h := enginetest.NewHarness(t)
	ctx := context.Background()

	const rounds = 40
	const publishers = 4
	stop := make(chan struct{})
	var published atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < publishers; i++ {
		pub := h.Connect(t, fmt.Sprintf("nat-pub-%d", i))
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
				pub.Publish(t, "nat/x", []byte("m"), 1, false)
				published.Add(1)
			}
		}()
	}

	jt := janitor.New(h.Pool, h.Engine, warnLogger())
	jt.SetJobIntervals(map[string]time.Duration{
		janitor.JobExpireSessions:        0,
		janitor.JobSweepOrphanDeliveries: time.Hour,
		janitor.JobSweepOrphanMessages:   time.Hour,
	})
	orphaned := 0
	for r := 0; r < rounds; r++ {
		id := fmt.Sprintf("nat-sub-%d", r)
		sub := h.Connect(t, id, persistentFor(1))
		sub.Subscribe(t, "nat/#", 1)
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
		if n := count(t, h, `SELECT count(*) FROM deliveries WHERE client_id=$1`, id); n > 0 {
			orphaned++
			t.Logf("round %d: %d deliveries committed after the session was deleted", r, n)
		}
	}
	close(stop)
	wg.Wait()
	t.Logf("%d of %d expiries left a stale delivery behind (%d publishes)", orphaned, rounds, published.Load())
	if orphaned > 0 {
		t.Errorf("REPRODUCED without holding a transaction open: %d of %d", orphaned, rounds)
	}
}

// TestGrill69StaleDeliveryNewSessionOnKeptRow is the same race where the
// session row is rewritten instead of deleted: a clean-start CONNECT while
// publishers match the old session's subscription.
func TestGrill69StaleDeliveryNewSessionOnKeptRow(t *testing.T) {
	h := enginetest.NewHarness(t)

	const rounds = 40
	const publishers = 4
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < publishers; i++ {
		pub := h.Connect(t, fmt.Sprintf("kept-pub-%d", i))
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
				pub.Publish(t, "kept/x", []byte("m"), 1, false)
			}
		}()
	}

	got := 0
	for r := 0; r < rounds; r++ {
		id := fmt.Sprintf("kept-sub-%d", r)
		sub := h.Connect(t, id, persistentFor(3600))
		sub.Subscribe(t, "kept/#", 1)
		sub.Disconnect(t)
		time.Sleep(50 * time.Millisecond)

		fresh := h.Connect(t, id, func(p *packets.Packet) {
			p.Connect.Clean = true
			p.Properties.SessionExpiryInterval = 3600
			p.Properties.SessionExpiryIntervalFlag = true
		})
		if pk := fresh.TryRead(300 * time.Millisecond); pk != nil && pk.FixedHeader.Type == packets.Publish {
			got++
			t.Logf("round %d: clean-start session with no subscriptions received %q", r, pk.TopicName)
		}
		fresh.Close()
	}
	close(stop)
	wg.Wait()
	t.Logf("%d of %d clean-start sessions received a message for the old session's subscription", got, rounds)
	if got > 0 {
		t.Errorf("REPRODUCED: %d of %d", got, rounds)
	}
}
