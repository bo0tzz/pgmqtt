package engine_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/bo0tzz/pgmqtt/internal/engine"
	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
	mqttwire "github.com/bo0tzz/pgmqtt/internal/mqtt"
)

// These tests have no janitor: the harness does not run one. Whatever is
// asserted about an expired session or a due will is what CONNECT did.

func waitAway(t *testing.T, mh *enginetest.MultiHarness, clientID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if s := snapshotSession(t, mh, clientID); s.exists && !s.connected && s.brokerID == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("session %q never recorded as disconnected", clientID)
}

func exec(t *testing.T, mh *enginetest.MultiHarness, sql string, args ...any) {
	t.Helper()
	if _, err := mh.Pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func published(t *testing.T, mh *enginetest.MultiHarness, topic string) int {
	t.Helper()
	return countRows(t, mh, `SELECT count(*) FROM messages WHERE topic=$1`, topic)
}

func withWill(topic string, delay uint32) func(*packets.Packet) {
	return func(p *packets.Packet) {
		p.Connect.WillFlag = true
		p.Connect.WillTopic = topic
		p.Connect.WillPayload = []byte("gone")
		p.Connect.WillQos = 1
		p.Connect.WillProperties.WillDelayInterval = delay
	}
}

func v3Session(clean bool) func(*packets.Packet) {
	return func(p *packets.Packet) {
		p.ProtocolVersion = 4
		p.Connect.Clean = clean
	}
}

// TestConnectDoesNotResumeExpiredSession: the session's expiry time has
// passed and nothing has swept it. [MQTT-4.1.0-2], [MQTT-3.2.2-3].
func TestConnectDoesNotResumeExpiredSession(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 2, nil)

	c := mh.Pods[0].Connect(t, "exp-1", withExpiry(3600))
	c.Subscribe(t, "exp/1/#", 1)
	c.Close()
	waitAway(t, mh, "exp-1")

	pub := mh.Pods[1].Connect(t, "exp-1-pub")
	defer pub.Close()
	pub.Publish(t, "exp/1/a", []byte("queued"), 1, false)
	if n := countRows(t, mh, `SELECT count(*) FROM deliveries WHERE client_id='exp-1'`); n != 1 {
		t.Fatalf("setup: %d queued deliveries, want 1", n)
	}

	exec(t, mh, `UPDATE sessions SET session_expires_at = now() - interval '1 millisecond' WHERE client_id='exp-1'`)

	c2 := mh.Pods[1].Connect(t, "exp-1", withExpiry(3600))
	defer c2.Close()
	if c2.SessionPresent {
		t.Errorf("Session Present 1 for a session past its expiry")
	}
	if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id='exp-1'`); n != 0 {
		t.Errorf("%d subscriptions of the expired session survived", n)
	}
	if n := countRows(t, mh, `SELECT count(*) FROM deliveries WHERE client_id='exp-1'`); n != 0 {
		t.Errorf("%d deliveries of the expired session survived", n)
	}
	if pk := c2.TryRead(300 * time.Millisecond); pk != nil {
		t.Errorf("new session received a packet of the old one: type %d", pk.FixedHeader.Type)
	}
	if s := snapshotSession(t, mh, "exp-1"); !s.exists || !s.connected || s.expiresIn != nil {
		t.Errorf("row after reconnect: %+v", s)
	}

	// The new session is a working session.
	c2.Subscribe(t, "exp/1/new", 1)
	pub.Publish(t, "exp/1/new", []byte("fresh"), 1, false)
	if pk := c2.Read(t, 2*time.Second); string(pk.Payload) != "fresh" {
		t.Errorf("new session got %q", pk.Payload)
	}
}

// TestConnectBeforeExpiryResumes: the same reconnect a moment before the
// expiry time resumes the session.
func TestConnectBeforeExpiryResumes(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	c := mh.Pods[0].Connect(t, "exp-2", withExpiry(3600))
	c.Subscribe(t, "exp/2", 1)
	c.Close()
	waitAway(t, mh, "exp-2")
	exec(t, mh, `UPDATE sessions SET session_expires_at = now() + interval '2 seconds' WHERE client_id='exp-2'`)
	c2 := mh.Pods[0].Connect(t, "exp-2", withExpiry(3600))
	defer c2.Close()
	if !c2.SessionPresent {
		t.Errorf("Session Present 0 for a session that had 2 s left")
	}
	if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id='exp-2'`); n != 1 {
		t.Errorf("%d subscriptions, want 1", n)
	}
}

// TestV311PersistentSessionNeverExpiresAtConnect: a 3.1.1 CleanSession=0
// session has no expiry time, and a 3.1.1 client that comes back onto an
// expired v5 row gets a new session.
func TestV311PersistentSessionNeverExpiresAtConnect(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	c := mh.Pods[0].Connect(t, "v3-1", v3Session(false))
	c.Subscribe(t, "v3/1", 1)
	c.Close()
	waitAway(t, mh, "v3-1")
	exec(t, mh, `UPDATE sessions SET last_seen = now() - interval '400 days' WHERE client_id='v3-1'`)
	if s := snapshotSession(t, mh, "v3-1"); s.expiresIn != nil {
		t.Fatalf("3.1.1 persistent session has an expiry time: %+v", s)
	}
	c2 := mh.Pods[0].Connect(t, "v3-1", v3Session(false))
	defer c2.Close()
	if !c2.SessionPresent {
		t.Errorf("3.1.1 persistent session not resumed")
	}

	v5 := mh.Pods[0].Connect(t, "v3-2", withExpiry(3600))
	v5.Subscribe(t, "v3/2", 1)
	v5.Close()
	waitAway(t, mh, "v3-2")
	exec(t, mh, `UPDATE sessions SET session_expires_at = now() - interval '1 second' WHERE client_id='v3-2'`)
	c3 := mh.Pods[0].Connect(t, "v3-2", v3Session(false))
	defer c3.Close()
	if c3.SessionPresent {
		t.Errorf("3.1.1 client resumed an expired v5 session")
	}
}

// TestConnectPublishesWillOfExpiredSession: Will Delay beyond the Session
// Expiry, session expired, no sweep: the will is owed [MQTT-3.1.2-8] and
// the reconnect must not cancel it.
func TestConnectPublishesWillOfExpiredSession(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 2, nil)
	obs := mh.Pods[1].Connect(t, "w1-obs")
	defer obs.Close()
	obs.Subscribe(t, "w1/will", 1)

	c := mh.Pods[0].Connect(t, "w1", withExpiry(3600), withWill("w1/will", 7200))
	c.Subscribe(t, "w1/#", 1) // its own will matches its own subscription
	c.Kill()
	waitAway(t, mh, "w1")
	exec(t, mh, `UPDATE sessions SET session_expires_at = now() - interval '1 second',
	                                 will_fire_at = now() - interval '1 second' WHERE client_id='w1'`)

	c2 := mh.Pods[1].Connect(t, "w1", withExpiry(3600), withWill("w1/will2", 0))
	defer c2.Close()
	if c2.SessionPresent {
		t.Errorf("Session Present 1")
	}
	if pk := obs.Read(t, 2*time.Second); string(pk.Payload) != "gone" {
		t.Errorf("observer got %q, want the old will", pk.Payload)
	}
	if pk := c2.TryRead(300 * time.Millisecond); pk != nil {
		t.Errorf("new session received the old session's will through the old subscription")
	}
	for _, pod := range mh.Pods {
		if n, err := pod.Engine.FireDueWills(context.Background()); err != nil || n != 0 {
			t.Errorf("FireDueWills after the reconnect: %d, %v", n, err)
		}
	}
	if n := published(t, mh, "w1/will"); n != 1 {
		t.Errorf("old will published %d times", n)
	}
	var topic string
	if err := mh.Pool.QueryRow(context.Background(),
		`SELECT will_topic FROM sessions WHERE client_id='w1'`).Scan(&topic); err != nil || topic != "w1/will2" {
		t.Errorf("row's will after reconnect: %q, %v", topic, err)
	}
}

// TestConnectPublishesDueWillAndResumes: the delay has passed, the session
// has not expired. The will goes out, and the session is resumed.
func TestConnectPublishesDueWillAndResumes(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 2, nil)
	obs := mh.Pods[1].Connect(t, "w2-obs")
	defer obs.Close()
	obs.Subscribe(t, "w2/will", 1)

	c := mh.Pods[0].Connect(t, "w2", withExpiry(3600), withWill("w2/will", 60))
	c.Subscribe(t, "w2/#", 1)
	c.Kill()
	waitAway(t, mh, "w2")
	exec(t, mh, `UPDATE sessions SET will_fire_at = now() - interval '1 millisecond' WHERE client_id='w2'`)

	c2 := mh.Pods[1].Connect(t, "w2", withExpiry(3600))
	defer c2.Close()
	if !c2.SessionPresent {
		t.Errorf("Session Present 0 for a live session")
	}
	if pk := obs.Read(t, 2*time.Second); string(pk.Payload) != "gone" {
		t.Errorf("observer got %q", pk.Payload)
	}
	// The resumed session is subscribed to its own will topic.
	if pk := c2.Read(t, 2*time.Second); pk.TopicName != "w2/will" {
		t.Errorf("resumed session got %q", pk.TopicName)
	}
	if n := published(t, mh, "w2/will"); n != 1 {
		t.Errorf("published %d times", n)
	}
	if s := snapshotSession(t, mh, "w2"); s.willTopic != nil || s.fireIn != nil {
		t.Errorf("row keeps a will: %+v", s)
	}
}

// TestConnectWithinDelayCancelsWill [MQTT-3.1.3-9].
func TestConnectWithinDelayCancelsWill(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	c := mh.Pods[0].Connect(t, "w3", withExpiry(3600), withWill("w3/will", 60))
	c.Kill()
	waitAway(t, mh, "w3")
	c2 := mh.Pods[0].Connect(t, "w3", withExpiry(3600))
	defer c2.Close()
	if !c2.SessionPresent {
		t.Errorf("Session Present 0")
	}
	if n := published(t, mh, "w3/will"); n != 0 {
		t.Errorf("will published %d times for a client that came back inside the delay", n)
	}
}

// TestCleanStartWithinDelayCancelsWill: a Clean Start 1 reconnect inside
// the delay cancels the will like any other reconnect.
func TestCleanStartWithinDelayCancelsWill(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	c := mh.Pods[0].Connect(t, "w4", withExpiry(3600), withWill("w4/will", 60))
	c.Subscribe(t, "w4/#", 1)
	c.Kill()
	waitAway(t, mh, "w4")
	c2 := mh.Pods[0].Connect(t, "w4") // Clean Start 1
	defer c2.Close()
	if n := published(t, mh, "w4/will"); n != 0 {
		t.Errorf("will published %d times for a client that came back inside the delay", n)
	}
	if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id='w4'`); n != 0 {
		t.Errorf("%d subscriptions survived Clean Start", n)
	}
	for _, pod := range mh.Pods {
		if n, err := pod.Engine.FireDueWills(context.Background()); err != nil || n != 0 {
			t.Errorf("FireDueWills after the reconnect: %d, %v", n, err)
		}
	}
}

// TestStrandedWillWithoutFireTime: a disconnected row with a will and no
// fire time (left by a broker before 0.3.0) is a will that is owed.
func TestStrandedWillWithoutFireTime(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	c := mh.Pods[0].Connect(t, "w5", v3Session(false), withWill("w5/will", 0))
	c.Close()
	waitAway(t, mh, "w5")
	exec(t, mh, `UPDATE sessions SET will_topic='w5/will', will_payload='gone', will_qos=1, will_retain=false WHERE client_id='w5'`)
	c2 := mh.Pods[0].Connect(t, "w5", v3Session(false))
	defer c2.Close()
	if !c2.SessionPresent {
		t.Errorf("Session Present 0")
	}
	if n := published(t, mh, "w5/will"); n != 1 {
		t.Errorf("will published %d times, want 1", n)
	}
}

// TestOwedWillThatCannotBePublishedDoesNotBlockConnect: the client must be
// able to come back, and its transaction must still be usable.
func TestOwedWillThatCannotBePublishedDoesNotBlockConnect(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	exec(t, mh, `CREATE FUNCTION poison() RETURNS trigger AS $$
		BEGIN IF NEW.topic LIKE 'poison/%' THEN RAISE EXCEPTION 'poisoned' USING ERRCODE='54000'; END IF; RETURN NEW; END
		$$ LANGUAGE plpgsql`)
	exec(t, mh, `CREATE TRIGGER poison BEFORE INSERT ON messages FOR EACH ROW EXECUTE FUNCTION poison()`)

	c := mh.Pods[0].Connect(t, "w6", withExpiry(3600), withWill("poison/w6", 60))
	c.Subscribe(t, "w6/keep", 1)
	c.Kill()
	waitAway(t, mh, "w6")
	exec(t, mh, `UPDATE sessions SET will_fire_at = now() - interval '1 second' WHERE client_id='w6'`)

	c2 := mh.Pods[0].Connect(t, "w6", withExpiry(3600), withWill("w6/newwill", 0))
	defer c2.Close()
	if !c2.SessionPresent {
		t.Errorf("Session Present 0")
	}
	if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id='w6'`); n != 1 {
		t.Errorf("%d subscriptions, want 1", n)
	}
	var topic string
	if err := mh.Pool.QueryRow(context.Background(),
		`SELECT will_topic FROM sessions WHERE client_id='w6'`).Scan(&topic); err != nil || topic != "w6/newwill" {
		t.Errorf("row's will after reconnect: %q, %v", topic, err)
	}
	var timeout string
	_ = mh.Pool.QueryRow(context.Background(), `SHOW statement_timeout`).Scan(&timeout)
	if timeout != "0" {
		t.Errorf("statement_timeout leaked onto a pooled connection: %s", timeout)
	}
}

// slowWills makes publishing to slow/... take long enough that whoever
// locked a session row to publish its will still holds it when the test
// sends in a second party.
func slowWills(t *testing.T, mh *enginetest.MultiHarness) {
	t.Helper()
	exec(t, mh, `CREATE FUNCTION slow() RETURNS trigger AS $$
		BEGIN IF NEW.topic LIKE 'slow/%' THEN PERFORM pg_sleep(0.5); END IF; RETURN NEW; END
		$$ LANGUAGE plpgsql`)
	exec(t, mh, `CREATE TRIGGER slow BEFORE INSERT ON messages FOR EACH ROW EXECUTE FUNCTION slow()`)
}

func waitInSlowPublish(t *testing.T, mh *enginetest.MultiHarness) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if countRows(t, mh, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event = 'PgSleep'`) > 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("nobody started publishing the slow will")
}

// TestConnectAndJanitorPublishDueWillOnce races a reconnect against the
// delayed-will job on the same row, in both lock orders, for a session
// that is alive and for one that has expired.
func TestConnectAndJanitorPublishDueWillOnce(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 2, nil)
	slowWills(t, mh)
	round := 0
	for _, expired := range []bool{false, true} {
		for _, connectFirst := range []bool{false, true} {
			round++
			id := fmt.Sprintf("race-%d", round)
			topic := "slow/" + id
			c := mh.Pods[0].Connect(t, id, withExpiry(3600), withWill(topic, 60))
			c.Kill()
			waitAway(t, mh, id)
			if expired {
				exec(t, mh, `UPDATE sessions SET session_expires_at = now(), will_fire_at = now() WHERE client_id=$1`, id)
			} else {
				exec(t, mh, `UPDATE sessions SET will_fire_at = now() WHERE client_id=$1`, id)
			}

			connect := func() *enginetest.TestClient {
				return mh.Pods[1].Connect(t, id, withExpiry(3600), withWill("next/"+id, 60))
			}
			fire := func() int {
				n, err := mh.Pods[0].Engine.FireDueWills(context.Background())
				if err != nil {
					t.Errorf("FireDueWills: %v", err)
				}
				return n
			}
			var (
				c2    *enginetest.TestClient
				fired int
				done  = make(chan struct{})
			)
			if connectFirst {
				go func() { defer close(done); c2 = connect() }()
				waitInSlowPublish(t, mh)
				fired = fire()
			} else {
				go func() { defer close(done); fired = fire() }()
				waitInSlowPublish(t, mh)
				c2 = connect()
			}
			<-done

			name := fmt.Sprintf("expired=%v connectFirst=%v", expired, connectFirst)
			if want := map[bool]int{true: 0, false: 1}[connectFirst]; fired != want {
				t.Errorf("%s: will job published %d wills, want %d", name, fired, want)
			}
			if n := published(t, mh, topic); n != 1 {
				t.Errorf("%s: will published %d times", name, n)
			}
			if c2.SessionPresent == expired {
				t.Errorf("%s: Session Present %v", name, c2.SessionPresent)
			}
			var next string
			if err := mh.Pool.QueryRow(context.Background(),
				`SELECT will_topic FROM sessions WHERE client_id=$1`, id).Scan(&next); err != nil || next != "next/"+id {
				t.Errorf("%s: row's will %q, %v", name, next, err)
			}
			c2.Close()
		}
	}
}

// TestOverlappingConnectsOntoExpiredSession: a second CONNECT waits for
// the row while the first ends the expired session on it. Both get in.
func TestOverlappingConnectsOntoExpiredSession(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 2, nil)
	slowWills(t, mh)
	c := mh.Pods[0].Connect(t, "ov", withExpiry(3600), withWill("slow/ov", 60))
	c.Subscribe(t, "ov/#", 1)
	c.Kill()
	waitAway(t, mh, "ov")
	exec(t, mh, `UPDATE sessions SET session_expires_at = now(), will_fire_at = now() WHERE client_id='ov'`)

	var first *enginetest.TestClient
	done := make(chan struct{})
	go func() { defer close(done); first = mh.Pods[0].Connect(t, "ov", withExpiry(3600)) }()
	waitInSlowPublish(t, mh)
	second := mh.Pods[1].Connect(t, "ov", withExpiry(3600))
	defer second.Close()
	<-done
	defer first.Close()

	if first.SessionPresent {
		t.Errorf("first CONNECT resumed the expired session")
	}
	if n := published(t, mh, "slow/ov"); n != 1 {
		t.Errorf("will published %d times", n)
	}
	if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id='ov'`); n != 0 {
		t.Errorf("%d subscriptions of the expired session survived", n)
	}
	if s := snapshotSession(t, mh, "ov"); !s.exists || !s.connected {
		t.Errorf("row after both connects: %+v", s)
	}
}

// TestConnectDoesNotResumeSessionThatEndedWithItsConnection: a disconnected
// row whose session was to end with its connection (left by a broker
// before 0.3.0; repairSessions deletes these every 30 s) is not a session.
func TestConnectDoesNotResumeSessionThatEndedWithItsConnection(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	c := mh.Pods[0].Connect(t, "e0", withExpiry(3600))
	c.Subscribe(t, "e0/#", 1)
	c.Close()
	waitAway(t, mh, "e0")
	exec(t, mh, `UPDATE sessions SET expiry_interval = 0, session_expires_at = NULL WHERE client_id='e0'`)
	c2 := mh.Pods[0].Connect(t, "e0", withExpiry(3600))
	defer c2.Close()
	if c2.SessionPresent {
		t.Errorf("Session Present 1")
	}
	if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id='e0'`); n != 0 {
		t.Errorf("%d subscriptions survived", n)
	}
}

// TestOwedWillThatIsSlowToPublishIsDroppedInTime: the whole publish has
// one limit, well inside the time a client waits for its CONNACK.
func TestOwedWillThatIsSlowToPublishIsDroppedInTime(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	exec(t, mh, `CREATE FUNCTION stall() RETURNS trigger AS $$
		BEGIN IF NEW.topic LIKE 'stall/%' THEN PERFORM pg_sleep(30); END IF; RETURN NEW; END
		$$ LANGUAGE plpgsql`)
	exec(t, mh, `CREATE TRIGGER stall BEFORE INSERT ON messages FOR EACH ROW EXECUTE FUNCTION stall()`)

	c := mh.Pods[0].Connect(t, "w7", withExpiry(3600), withWill("stall/w7", 60))
	c.Subscribe(t, "w7/keep", 1)
	c.Kill()
	waitAway(t, mh, "w7")
	exec(t, mh, `UPDATE sessions SET will_fire_at = now() - interval '1 second' WHERE client_id='w7'`)

	start := time.Now()
	c2 := mh.Pods[0].Connect(t, "w7", withExpiry(3600))
	defer c2.Close()
	if took := time.Since(start); took > 6*time.Second {
		t.Errorf("CONNECT took %s", took)
	}
	if !c2.SessionPresent {
		t.Errorf("Session Present 0")
	}
	if n := published(t, mh, "stall/w7"); n != 0 {
		t.Errorf("will published %d times", n)
	}
	if s := snapshotSession(t, mh, "w7"); s.willTopic != nil {
		t.Errorf("row keeps the dropped will: %+v", s)
	}
}

// TestConnectWhileSessionRowIsBeingInserted: a CONNECT that finds no row
// and then meets one that another transaction inserted meanwhile takes
// that row over. It used to fail on the primary key and be dropped
// without a CONNACK.
func TestConnectWhileSessionRowIsBeingInserted(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	ctx := context.Background()

	tx, err := mh.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO sessions (client_id, connected, protocol_version, clean_start)
		VALUES ('race-1', false, 5, false)`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("insert: %v", err)
	}

	// The goroutine ends the transaction on every path: the CONNECT
	// below cannot return while the row is uncommitted.
	committed := make(chan error, 1)
	go func() {
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			var waiting int
			if err := mh.Pool.QueryRow(ctx, `
				SELECT count(*) FROM pg_stat_activity
				 WHERE datname = current_database()
				   AND wait_event_type = 'Lock' AND query LIKE '%INSERT INTO sessions%'
				   AND pid <> pg_backend_pid()`).Scan(&waiting); err != nil {
				_ = tx.Rollback(ctx)
				committed <- err
				return
			}
			if waiting > 0 {
				committed <- tx.Commit(ctx)
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		_ = tx.Rollback(ctx)
		committed <- fmt.Errorf("CONNECT never waited for the uncommitted row")
	}()

	c := mh.Pods[0].Connect(t, "race-1", func(p *packets.Packet) { p.Connect.Clean = false })
	defer c.Close()
	if err := <-committed; err != nil {
		t.Fatal(err)
	}
	if !c.SessionPresent {
		t.Errorf("Session Present 0: the CONNECT did not take over the row inserted before it")
	}
}

// TestLaterConnectWinsOverOneStillRegistering: a CONNECT that has taken
// the row but not registered yet must not, once it registers, close the
// connection of a later CONNECT that took the row over meanwhile.
func TestLaterConnectWinsOverOneStillRegistering(t *testing.T) {
	t.Parallel()
	paused := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	pauseFirst := func(e *engine.Engine) func() {
		e.SetAfterOwnershipForTest(func(string) {
			if calls.Add(1) == 1 {
				close(paused)
				<-release
			}
		})
		return nil
	}
	mh := enginetest.NewMultiHarness(t, 1, pauseFirst)

	// The older CONNECT is sent raw: it may be closed before its CONNACK.
	older, err := net.DialTimeout("tcp", mh.Pods[0].TCPAddr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer older.Close()
	if err := mqttwire.Write(older, &packets.Packet{
		FixedHeader:     packets.FixedHeader{Type: packets.Connect},
		ProtocolVersion: mqttwire.ProtocolMQTT5,
		Connect: packets.ConnectParams{
			ProtocolName:     []byte("MQTT"),
			Clean:            true,
			Keepalive:        60,
			ClientIdentifier: "order-1",
			Username:         []byte("test"),
			UsernameFlag:     true,
			Password:         []byte("test"),
			PasswordFlag:     true,
		},
	}); err != nil {
		t.Fatalf("write connect: %v", err)
	}
	<-paused

	var newer *enginetest.TestClient
	newerDone := make(chan struct{})
	go func() { defer close(newerDone); newer = mh.Pods[0].Connect(t, "order-1") }()
	// Long enough for the newer CONNECT to finish if nothing holds it back.
	time.Sleep(300 * time.Millisecond)
	close(release)
	<-newerDone
	if newer == nil {
		t.Fatal("the newer CONNECT failed")
	}
	defer newer.Close()

	_ = older.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.Copy(io.Discard, older); err != nil {
		t.Errorf("the older connection was not closed: %v", err)
	}
	newer.Subscribe(t, "order/1", 0)
}
