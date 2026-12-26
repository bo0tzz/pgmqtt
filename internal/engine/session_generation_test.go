package engine_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/bo0tzz/pgmqtt/internal/engine"
	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
	mqttwire "github.com/bo0tzz/pgmqtt/internal/mqtt"
)

// heldPublish publishes topic at QoS 1 in a transaction it leaves open,
// and returns that transaction's commit. Until then the publish has
// matched whatever subscriptions existed and queued for them, and none of
// it is visible: the state of a publish that is under way while the
// subscriber's session is discarded.
func heldPublish(t *testing.T, mh *enginetest.MultiHarness, topic string, wantQueued int64) (commit func()) {
	t.Helper()
	ctx := context.Background()
	tx, err := mh.Pool.Begin(ctx)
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
	if queued != wantQueued {
		t.Fatalf("setup: the held publish queued for %d sessions, want %d", queued, wantQueued)
	}
	return func() {
		t.Helper()
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

// expectOnly reads from c until it has seen a PUBLISH on wantTopic, and
// fails on any other PUBLISH, before it or within settle after it.
func expectOnly(t *testing.T, c *enginetest.TestClient, wantTopic string, settle time.Duration) {
	t.Helper()
	got := false
	for {
		wait := 5 * time.Second
		if got {
			wait = settle
		}
		pk := nextPublish(c, wait)
		if pk == nil {
			break
		}
		if pk.TopicName != wantTopic {
			t.Errorf("received %q on %q: queued for a session that was discarded", pk.Payload, pk.TopicName)
			continue
		}
		got = true
	}
	if !got {
		t.Errorf("never received the message on %q", wantTopic)
	}
}

func staleDeliveries(t *testing.T, mh *enginetest.MultiHarness, clientID, topic string) int {
	t.Helper()
	return countRows(t, mh, `
		SELECT count(*) FROM deliveries d JOIN messages m ON m.id = d.message_id
		 WHERE d.client_id=$1 AND m.topic=$2`, clientID, topic)
}

// TestPublishUnderWayAtCleanStartIsNotDelivered: a publish matches the
// subscription of a session and commits its delivery after a Clean Start
// CONNECT has discarded that session. The new session never subscribed
// to it and must not receive it [MQTT-3.1.2-4].
func TestPublishUnderWayAtCleanStartIsNotDelivered(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	const id = "gen-clean"
	old := mh.Pods[0].Connect(t, id, persistent)
	old.Subscribe(t, "gen/old/#", 1)
	old.Disconnect(t)
	waitAway(t, mh, id)

	commit := heldPublish(t, mh, "gen/old/x", 1)

	fresh := mh.Pods[0].Connect(t, id, func(p *packets.Packet) {
		p.Connect.Clean = true
		p.Properties.SessionExpiryInterval = 3600
		p.Properties.SessionExpiryIntervalFlag = true
	})
	defer fresh.Close()
	fresh.Subscribe(t, "gen/new/#", 1)
	commit()

	pub := mh.Pods[0].Connect(t, id+"-pub")
	defer pub.Close()
	pub.Publish(t, "gen/new/y", []byte("new"), 1, false)
	expectOnly(t, fresh, "gen/new/y", 500*time.Millisecond)

	// What nothing will send must not stay queued either: it would count
	// against the session's queue cap and pin its message.
	fresh.Disconnect(t)
	waitAway(t, mh, id)
	if n := staleDeliveries(t, mh, id, "gen/old/x"); n != 0 {
		t.Errorf("%d deliveries of the discarded session are still queued after the new one disconnected", n)
	}
}

// TestStaleDeliveryDoesNotCountAgainstTheQueueCap: a delivery that commits
// after the new session's sender has started stays until the connection
// ends. With a cap of one it would fill the queue, and the next publish
// would disconnect a subscriber that has nothing waiting.
func TestStaleDeliveryDoesNotCountAgainstTheQueueCap(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	mh.Pods[0].Engine.SetMaxQueuedDeliveriesForTest(1)
	const id = "gen-cap"
	old := mh.Pods[0].Connect(t, id, persistent)
	old.Subscribe(t, "gencap/#", 1)
	old.Disconnect(t)
	waitAway(t, mh, id)

	commit := heldPublish(t, mh, "gencap/old", 1)

	fresh := mh.Pods[0].Connect(t, id, func(p *packets.Packet) {
		p.Connect.Clean = true
		p.Properties.SessionExpiryInterval = 3600
		p.Properties.SessionExpiryIntervalFlag = true
	})
	defer fresh.Close()
	fresh.Subscribe(t, "gencap/#", 1)

	// The sender deletes stale rows before it sends anything, so a message
	// received says that cleanup is over.
	pub := mh.Pods[0].Connect(t, id+"-pub")
	defer pub.Close()
	pub.Publish(t, "gencap/probe", []byte("probe"), 1, false)
	if pk := nextPublish(fresh, 5*time.Second); pk == nil || pk.TopicName != "gencap/probe" {
		t.Fatalf("setup: the probe did not arrive: %v", pk)
	}
	for deadline := time.Now().Add(5 * time.Second); staleDeliveries(t, mh, id, "gencap/probe") != 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("setup: the acknowledged probe is still queued")
		}
	}

	commit()
	if n := staleDeliveries(t, mh, id, "gencap/old"); n != 1 {
		t.Fatalf("setup: %d stale deliveries queued, want 1", n)
	}

	pub.Publish(t, "gencap/new", []byte("new"), 1, false)
	expectOnly(t, fresh, "gencap/new", 300*time.Millisecond)
}

// TestPublishUnderWayAtConnectOntoExpiredSessionIsNotDelivered is the same
// for a session that CONNECT finds expired and replaces on its row.
func TestPublishUnderWayAtConnectOntoExpiredSessionIsNotDelivered(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	const id = "gen-expired"
	old := mh.Pods[0].Connect(t, id, persistent)
	old.Subscribe(t, "gen/old/#", 1)
	old.Disconnect(t)
	waitAway(t, mh, id)

	commit := heldPublish(t, mh, "gen/old/x", 1)
	exec(t, mh, `UPDATE sessions SET session_expires_at = now() - interval '1 second' WHERE client_id=$1`, id)

	fresh := mh.Pods[0].Connect(t, id, persistent)
	defer fresh.Close()
	if fresh.SessionPresent {
		t.Fatal("setup: the expired session was resumed")
	}
	fresh.Subscribe(t, "gen/new/#", 1)
	commit()

	pub := mh.Pods[0].Connect(t, id+"-pub")
	defer pub.Close()
	pub.Publish(t, "gen/new/y", []byte("new"), 1, false)
	expectOnly(t, fresh, "gen/new/y", 500*time.Millisecond)
}

// TestStaleDeliveriesAreDeletedWhenTheNextSessionConnects: what a publish
// committed for a discarded session before the next connection arrived is
// gone once that connection's sender has started.
func TestStaleDeliveriesAreDeletedWhenTheNextSessionConnects(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	const id = "gen-swept"
	old := mh.Pods[0].Connect(t, id, persistent)
	old.Subscribe(t, "gen/old/#", 1)
	old.Disconnect(t)
	waitAway(t, mh, id)

	commit := heldPublish(t, mh, "gen/old/x", 1)
	// The session ends and its row goes; the publish commits afterwards.
	exec(t, mh, `DELETE FROM sessions WHERE client_id=$1`, id)
	commit()
	if n := staleDeliveries(t, mh, id, "gen/old/x"); n != 1 {
		t.Fatalf("setup: %d deliveries left behind, want 1", n)
	}
	// A session of the same client id that is not this connection's
	// first: the row is there, with another generation.
	exec(t, mh, `INSERT INTO sessions (client_id, protocol_version, clean_start, connected, expiry_interval)
	             VALUES ($1, 5, false, false, 3600)`, id)

	again := mh.Pods[0].Connect(t, id, persistent)
	defer again.Close()
	if pk := nextPublish(again, 500*time.Millisecond); pk != nil {
		t.Errorf("received %q on %q: queued for a session that is gone", pk.Payload, pk.TopicName)
	}
	deadline := time.Now().Add(5 * time.Second)
	for staleDeliveries(t, mh, id, "gen/old/x") != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the delivery of the session that is gone is still queued")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestCleanStartUnderPublishLoadReceivesNothing does not hold anything
// open: publishers run flat out while a client replaces its session with
// Clean Start again and again. Before deliveries carried a generation,
// every round delivered a message for the old session's subscription.
func TestCleanStartUnderPublishLoadReceivesNothing(t *testing.T) {
	mh := enginetest.NewMultiHarness(t, 1, nil)
	const rounds, publishers = 15, 4
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < publishers; i++ {
		pub := mh.Pods[0].Connect(t, fmt.Sprintf("load-pub-%d", i))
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

	for r := 0; r < rounds; r++ {
		id := fmt.Sprintf("load-sub-%d", r)
		old := mh.Pods[0].Connect(t, id, persistent)
		old.Subscribe(t, "load/#", 1)
		old.Disconnect(t)
		waitAway(t, mh, id)

		fresh := mh.Pods[0].Connect(t, id, func(p *packets.Packet) {
			p.Connect.Clean = true
			p.Properties.SessionExpiryInterval = 3600
			p.Properties.SessionExpiryIntervalFlag = true
		})
		if pk := nextPublish(fresh, 300*time.Millisecond); pk != nil {
			t.Errorf("round %d: a Clean Start session with no subscriptions received a message on %q", r, pk.TopicName)
		}
		fresh.Close()
	}
}

// TestSubscribeDuringDiscardStillGetsItsDeliveries: a SUBSCRIBE that
// arrives while the session's state is being discarded must not commit in
// the middle of it. If it did, its subscription would outlive the discard
// while what was queued for it meanwhile carried the old generation, and
// a client that had its SUBACK would silently miss messages.
func TestSubscribeDuringDiscardStillGetsItsDeliveries(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	ctx := context.Background()
	const id = "gen-sub"
	c := mh.Pods[0].Connect(t, id, persistent)
	defer c.Close()
	pub := mh.Pods[0].Connect(t, id+"-pub")
	defer pub.Close()

	// A discard that keeps the row and its owner, under way.
	tx, err := mh.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	for _, q := range []string{
		`UPDATE sessions SET generation = nextval('session_generation_seq') WHERE client_id=$1`,
		`DELETE FROM subscriptions WHERE client_id=$1`,
		`DELETE FROM deliveries WHERE client_id=$1`,
	} {
		if _, err := tx.Exec(ctx, q, id); err != nil {
			t.Fatal(err)
		}
	}

	if err := c.WritePacket(&packets.Packet{
		FixedHeader:     packets.FixedHeader{Type: packets.Subscribe, Qos: 1},
		ProtocolVersion: mqttwire.ProtocolMQTT5,
		PacketID:        c.NextPacketID(),
		Filters:         packets.Subscriptions{{Filter: "gen/sub/#", Qos: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	subacked := func(wait time.Duration) bool {
		pk := c.TryRead(wait)
		return pk != nil && pk.FixedHeader.Type == packets.Suback
	}
	early := subacked(300 * time.Millisecond)
	pub.Publish(t, "gen/sub/during", []byte("m1"), 1, false)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if !early && !subacked(5*time.Second) {
		t.Fatal("no SUBACK")
	}
	pub.Publish(t, "gen/sub/after", []byte("m2"), 1, false)

	want := map[string]bool{"gen/sub/after": true}
	if early {
		want["gen/sub/during"] = true
	}
	for len(want) > 0 {
		pk := nextPublish(c, 2*time.Second)
		if pk == nil {
			break
		}
		delete(want, pk.TopicName)
	}
	for topic := range want {
		t.Errorf("the message on %q, published after the SUBACK, never arrived", topic)
	}
}

// TestSubscribeFromSupersededConnectionIsRefused: once another CONNECT
// has taken the session, a SUBSCRIBE on the old connection must not add
// to the new session. The old connection is closed instead.
func TestSubscribeFromSupersededConnectionIsRefused(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	const id = "gen-superseded"
	c := mh.Pods[0].Connect(t, id, persistent)
	defer c.Kill()
	// As after a takeover by a broker whose notification has not arrived.
	exec(t, mh, `UPDATE sessions SET session_token = gen_random_uuid() WHERE client_id=$1`, id)

	if err := c.WritePacket(&packets.Packet{
		FixedHeader:     packets.FixedHeader{Type: packets.Subscribe, Qos: 1},
		ProtocolVersion: mqttwire.ProtocolMQTT5,
		PacketID:        c.NextPacketID(),
		Filters:         packets.Subscriptions{{Filter: "gen/superseded/#", Qos: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	if pk := c.TryRead(5 * time.Second); pk != nil {
		t.Errorf("the superseded connection got packet type %d, want its connection closed", pk.FixedHeader.Type)
	}
	if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id=$1`, id); n != 0 {
		t.Errorf("%d subscriptions stored for a session the connection no longer owns", n)
	}
}

// TestDeliveriesWithoutGenerationAreDelivered: rows queued before the
// column existed, and rows a broker of the previous version queues during
// a rolling upgrade, have no generation. They are delivered and resent as
// before.
func TestDeliveriesWithoutGenerationAreDelivered(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	const id = "gen-null"
	c := mh.Pods[0].Connect(t, id, persistent)
	c.Subscribe(t, "gen/null/#", 1)
	c.Disconnect(t)
	waitAway(t, mh, id)

	queue := func(topic string, state int, packetID any) {
		t.Helper()
		exec(t, mh, `
			WITH m AS (
				INSERT INTO messages(topic, payload, qos, retain) VALUES ($2, 'm', 1, false) RETURNING id
			)
			INSERT INTO deliveries(client_id, message_id, qos, state, packet_id)
			SELECT $1, id, 1, $3, $4 FROM m`, id, topic, state, packetID)
	}
	queue("gen/null/inflight", 1, 7)
	queue("gen/null/queued", 0, nil)
	if n := countRows(t, mh, `SELECT count(*) FROM deliveries WHERE client_id=$1 AND session_generation IS NULL`, id); n != 2 {
		t.Fatalf("setup: %d rows without a generation, want 2", n)
	}

	again := mh.Pods[0].Connect(t, id, persistent)
	defer again.Close()
	if !again.SessionPresent {
		t.Fatal("setup: session not resumed")
	}
	want := map[string]bool{"gen/null/inflight": true, "gen/null/queued": true}
	for len(want) > 0 {
		pk := nextPublish(again, 5*time.Second)
		if pk == nil {
			break
		}
		if pk.TopicName == "gen/null/inflight" && !pk.FixedHeader.Dup {
			t.Error("the in-flight message was not resent with DUP")
		}
		delete(want, pk.TopicName)
	}
	for topic := range want {
		t.Errorf("the message on %q, queued without a generation, never arrived", topic)
	}
}

// TestPublishTagsDeliveriesWithTheSessionsGeneration pins the two writers
// of deliveries to the session row: a publish and a retained replay.
func TestPublishTagsDeliveriesWithTheSessionsGeneration(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, func(e *engine.Engine) func() {
		e.SetHoldSenderForTest(func(clientID string) bool { return clientID == "gen-tag" })
		return nil
	})
	const id = "gen-tag"
	pub := mh.Pods[0].Connect(t, id+"-pub")
	defer pub.Close()
	pub.Publish(t, "gen/tag/retained", []byte("r"), 1, true)

	c := mh.Pods[0].Connect(t, id, persistent)
	defer c.Close()
	c.Subscribe(t, "gen/tag/#", 1)
	pub.Publish(t, "gen/tag/live", []byte("l"), 1, false)

	type tagged struct {
		Topic   string
		Current bool
	}
	// The retained replay is queued after the SUBACK.
	var got []tagged
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		rows, err := mh.Pool.Query(context.Background(), `
			SELECT m.topic, d.session_generation IS NOT DISTINCT FROM s.generation
			  FROM deliveries d
			  JOIN messages m ON m.id = d.message_id
			  JOIN sessions s ON s.client_id = d.client_id
			 WHERE d.client_id=$1`, id)
		if err != nil {
			t.Fatal(err)
		}
		got, err = pgx.CollectRows(rows, pgx.RowToStructByPos[tagged])
		if err != nil {
			t.Fatal(err)
		}
		if len(got) == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d deliveries queued, want the retained replay and the live publish: %+v", len(got), got)
		}
	}
	for _, d := range got {
		if !d.Current {
			t.Errorf("the delivery on %q does not carry its session's generation", d.Topic)
		}
	}
}
