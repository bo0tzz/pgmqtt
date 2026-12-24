package engine_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
)

type sessionSnapshot struct {
	exists    bool
	connected bool
	brokerID  *uuid.UUID
	willTopic *string
	fireIn    *float64 // seconds until will_fire_at
	expiresIn *float64 // seconds until session_expires_at
	retryIn   *float64 // seconds until will_retry_at
}

func snapshotSession(t *testing.T, mh *enginetest.MultiHarness, clientID string) sessionSnapshot {
	t.Helper()
	var s sessionSnapshot
	err := mh.Pool.QueryRow(context.Background(), `
		SELECT connected, broker_id, will_topic,
		       extract(epoch FROM will_fire_at - now())::float8,
		       extract(epoch FROM session_expires_at - now())::float8,
		       extract(epoch FROM will_retry_at - now())::float8
		  FROM sessions WHERE client_id=$1
	`, clientID).Scan(&s.connected, &s.brokerID, &s.willTopic, &s.fireIn, &s.expiresIn, &s.retryIn)
	if err != nil {
		if err.Error() == "no rows in result set" {
			return s
		}
		t.Fatalf("read session %q: %v", clientID, err)
	}
	s.exists = true
	return s
}

func countRows(t *testing.T, mh *enginetest.MultiHarness, query string, args ...any) int {
	t.Helper()
	var n int
	if err := mh.Pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

func retainedPayload(t *testing.T, mh *enginetest.MultiHarness, topic string) string {
	t.Helper()
	var payload []byte
	err := mh.Pool.QueryRow(context.Background(),
		`SELECT payload FROM retained WHERE topic=$1`, topic).Scan(&payload)
	if err != nil {
		return ""
	}
	return string(payload)
}

func near(got *float64, want, slack float64) bool {
	return got != nil && *got > want-slack && *got < want+slack
}

func withRetainedWill(topic string) func(*packets.Packet) {
	return func(p *packets.Packet) {
		p.Connect.WillFlag = true
		p.Connect.WillTopic = topic
		p.Connect.WillPayload = []byte("offline")
		p.Connect.WillQos = 1
		p.Connect.WillRetain = true
	}
}

func withExpiry(seconds uint32) func(*packets.Packet) {
	return func(p *packets.Packet) {
		p.Connect.Clean = false
		p.Properties.SessionExpiryInterval = seconds
		p.Properties.SessionExpiryIntervalFlag = true
	}
}

// TestBrokerShutdownEndsItsSessions: a broker that is told to stop closes
// its clients' connections, and for the sessions that is the same event
// as any other close. Previously none of it happened: wills were neither
// published nor scheduled (and could never be afterwards), sessions that
// should have ended with their connection stayed, and sessions with an
// expiry never got an expiry time.
func TestBrokerShutdownEndsItsSessions(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 2, nil)
	pod := mh.Pods[0]

	willNow := pod.Connect(t, "sd-will-now", withRetainedWill("sd/now"), withExpiry(3600))
	defer willNow.Close()
	willLater := pod.Connect(t, "sd-will-later", withRetainedWill("sd/later"), withExpiry(3600),
		func(p *packets.Packet) { p.Connect.WillProperties.WillDelayInterval = 60 })
	defer willLater.Close()
	ephemeral := pod.Connect(t, "sd-ephemeral", withRetainedWill("sd/ephemeral"))
	defer ephemeral.Close()
	ephemeral.Subscribe(t, "sd/topic", 1)
	v3 := pod.Connect(t, "sd-v3-persistent", func(p *packets.Packet) {
		p.ProtocolVersion = 4
		p.Connect.Clean = false
	})
	defer v3.Close()

	pod.Shutdown(t)

	if got := retainedPayload(t, mh, "sd/now"); got != "offline" {
		t.Errorf("will with no delay: retained payload %q, want it published at shutdown", got)
	}
	if s := snapshotSession(t, mh, "sd-will-now"); !s.exists || s.connected || s.brokerID != nil ||
		s.willTopic != nil || !near(s.expiresIn, 3600, 30) {
		t.Errorf("session with a published will: %+v", s)
	}

	if got := retainedPayload(t, mh, "sd/later"); got != "" {
		t.Errorf("will with a 60s delay was published at shutdown")
	}
	if s := snapshotSession(t, mh, "sd-will-later"); !s.exists || s.connected || s.brokerID != nil ||
		s.willTopic == nil || !near(s.fireIn, 60, 10) {
		t.Errorf("session with a delayed will: want it scheduled ~60s out, got %+v", s)
	}

	// Session Expiry 0: the session ends with the connection, which is
	// also when its will is due.
	if s := snapshotSession(t, mh, "sd-ephemeral"); s.exists {
		t.Errorf("session with no expiry interval survived its connection: %+v", s)
	}
	if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id='sd-ephemeral'`); n != 0 {
		t.Errorf("ended session left %d subscriptions", n)
	}
	if got := retainedPayload(t, mh, "sd/ephemeral"); got != "offline" {
		t.Errorf("will of a session that ended: retained payload %q", got)
	}

	if s := snapshotSession(t, mh, "sd-v3-persistent"); !s.exists || s.connected || s.brokerID != nil || s.expiresIn != nil {
		t.Errorf("v3.1.1 persistent session: want kept, disconnected, no expiry; got %+v", s)
	}
}

// TestServerClosedConnectionEndsSession: the session-end work used to be
// skipped whenever the server was the one to close the socket (quota
// kick, a failed drain), leaving a row that claimed a live connection.
func TestServerClosedConnectionEndsSession(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	pod := mh.Pods[0]

	c := pod.Connect(t, "kicked", withRetainedWill("kick/state"), withExpiry(3600))
	defer c.Close()
	conn, ok := pod.Engine.ConnFor("kicked")
	if !ok {
		t.Fatal("no Conn for the client")
	}
	conn.Shutdown()

	deadline := time.Now().Add(5 * time.Second)
	for {
		s := snapshotSession(t, mh, "kicked")
		if s.exists && !s.connected && s.brokerID == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("session still claims a connection after the server closed it: %+v", s)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := retainedPayload(t, mh, "kick/state"); got != "offline" {
		t.Errorf("will not published after a server-side close: retained payload %q", got)
	}
}

// TestOrphanedSessionIsEnded: a row can be left naming this broker with
// no connection behind it (the end of the connection could not be
// written at the time). Nothing used to notice.
func TestOrphanedSessionIsEnded(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	pod := mh.Pods[0]
	ctx := context.Background()

	if _, err := mh.Pool.Exec(ctx, `
		INSERT INTO sessions(client_id, broker_id, connected, protocol_version, clean_start,
		    expiry_interval, will_topic, will_payload, will_qos, will_retain, last_seen)
		VALUES ('orphan', $1, true, 5, false, 3600, 'orphan/state', 'offline', 1, true,
		        now() - interval '1 hour')
	`, pod.BrokerID); err != nil {
		t.Fatalf("seed orphan: %v", err)
	}
	// A row just as old, but with a live connection behind it.
	live := pod.Connect(t, "not-orphan", withRetainedWill("live/state"), withExpiry(3600))
	defer live.Close()
	// And one that is mid-CONNECT as far as the sweep can tell: recent,
	// no Conn registered yet.
	if _, err := mh.Pool.Exec(ctx, `
		INSERT INTO sessions(client_id, broker_id, connected, protocol_version, clean_start,
		    will_topic, will_payload, will_qos, will_retain)
		VALUES ('connecting', $1, true, 5, false, 'connecting/state', 'offline', 1, true)
	`, pod.BrokerID); err != nil {
		t.Fatalf("seed connecting: %v", err)
	}
	if _, err := mh.Pool.Exec(ctx,
		`UPDATE sessions SET last_seen = now() - interval '1 hour' WHERE client_id='not-orphan'`); err != nil {
		t.Fatalf("backdate: %v", err)
	}

	if err := pod.Engine.EndOrphanedSessionsForTest(ctx); err != nil {
		t.Fatalf("sweep: %v", err)
	}

	if s := snapshotSession(t, mh, "orphan"); s.connected || s.brokerID != nil || s.willTopic != nil ||
		!near(s.expiresIn, 3600, 30) {
		t.Errorf("orphan not ended: %+v", s)
	}
	if got := retainedPayload(t, mh, "orphan/state"); got != "offline" {
		t.Errorf("orphan's will not published: %q", got)
	}
	if s := snapshotSession(t, mh, "not-orphan"); !s.connected || s.brokerID == nil || s.willTopic == nil {
		t.Errorf("sweep ended a session with a live connection: %+v", s)
	}
	if s := snapshotSession(t, mh, "connecting"); !s.connected || s.brokerID == nil {
		t.Errorf("sweep ended a session that may still be connecting: %+v", s)
	}
	if got := retainedPayload(t, mh, "live/state") + retainedPayload(t, mh, "connecting/state"); got != "" {
		t.Errorf("sweep published a will it should not have: %q", got)
	}
}

// failPublishesTo makes every publish to topic fail inside Postgres, and
// returns a func that lets them through again.
func failPublishesTo(t *testing.T, mh *enginetest.MultiHarness, topic string) (heal func()) {
	t.Helper()
	ctx := context.Background()
	if _, err := mh.Pool.Exec(ctx, `
		CREATE FUNCTION test_fail_topic() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.topic = TG_ARGV[0] THEN RAISE EXCEPTION 'injected publish failure'; END IF;
			RETURN NEW;
		END $$`); err != nil {
		t.Fatalf("create function: %v", err)
	}
	if _, err := mh.Pool.Exec(ctx,
		`CREATE TRIGGER test_fail_topic BEFORE INSERT ON messages
		 FOR EACH ROW EXECUTE FUNCTION test_fail_topic('`+topic+`')`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	return func() {
		t.Helper()
		if _, err := mh.Pool.Exec(ctx, `DROP TRIGGER test_fail_topic ON messages`); err != nil {
			t.Fatalf("drop trigger: %v", err)
		}
	}
}

// TestFailedWillPublishKeepsTheWill: a will that cannot be published is
// kept until it can be, and does not keep its session alive meanwhile.
// The will used to be cleared regardless; then the session stayed owned
// and connected for as long as the publish failed, subscriptions and all.
func TestFailedWillPublishKeepsTheWill(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	pod := mh.Pods[0]
	ctx := context.Background()
	m := pod.Engine.Metrics()
	const topic = "fail/state"

	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := mh.Pool.Exec(ctx, query, args...); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	fireDueWills := func() int {
		t.Helper()
		fired, err := pod.Engine.FireDueWills(ctx)
		if err != nil {
			t.Fatalf("FireDueWills: %v", err)
		}
		return fired
	}
	failures := func() float64 { return testutil.ToFloat64(m.WillPublishFailedTotal) }
	overdue := func() int64 {
		t.Helper()
		n, err := pod.Engine.OverdueWills(ctx)
		if err != nil {
			t.Fatalf("OverdueWills: %v", err)
		}
		return n
	}

	watch := pod.Connect(t, "watch")
	defer watch.Close()
	watch.Subscribe(t, topic, 0)

	heal := failPublishesTo(t, mh, topic)

	clean := pod.Connect(t, "clean", withRetainedWill(topic))
	clean.Subscribe(t, "sub/clean", 1)
	// A QoS 2 PUBLISH left without its PUBREL, for a row in inbound_qos2.
	if err := clean.WritePacket(&packets.Packet{
		FixedHeader:     packets.FixedHeader{Type: packets.Publish, Qos: 2},
		ProtocolVersion: 5,
		TopicName:       "q2/clean",
		Payload:         []byte("x"),
		PacketID:        7,
	}); err != nil {
		t.Fatalf("publish qos 2: %v", err)
	}
	if pk := clean.Read(t, 2*time.Second); pk.FixedHeader.Type != packets.Pubrec {
		t.Fatalf("expected PUBREC, got type %d", pk.FixedHeader.Type)
	}
	v5 := pod.Connect(t, "v5", withRetainedWill(topic), withExpiry(3600))
	v5.Subscribe(t, "sub/v5", 1)
	v3 := pod.Connect(t, "v3", withRetainedWill(topic), v311,
		func(p *packets.Packet) { p.Connect.Clean = false })
	v3.Subscribe(t, "sub/v3", 1)
	if n := countRows(t, mh, `SELECT count(*) FROM inbound_qos2 WHERE client_id='clean'`); n != 1 {
		t.Fatalf("inbound_qos2 rows for the clean session before it ends: %d", n)
	}

	clean.Kill()
	v5.Kill()
	v3.Kill()
	deadline := time.Now().Add(10 * time.Second)
	for countRows(t, mh, `SELECT count(*) FROM sessions WHERE connected AND client_id <> 'watch'`) > 0 {
		if time.Now().After(deadline) {
			t.Fatal("sessions whose will cannot be published were not ended")
		}
		time.Sleep(20 * time.Millisecond)
	}

	exec(`INSERT INTO sessions(client_id, broker_id, connected, protocol_version, clean_start,
	          expiry_interval, will_topic, will_payload, will_qos, will_retain, last_seen)
	      VALUES ('orphan', $1, true, 5, true, 0, $2, 'offline', 1, true, now() - interval '1 hour')`,
		pod.BrokerID, topic)
	if err := pod.Engine.EndOrphanedSessionsForTest(ctx); err != nil {
		t.Fatalf("orphan sweep: %v", err)
	}
	deadBroker := uuid.New()
	exec(`INSERT INTO sessions(client_id, broker_id, connected, protocol_version, clean_start,
	          expiry_interval, will_topic, will_payload, will_qos, will_retain)
	      VALUES ('dead', $1, true, 5, false, 3600, $2, 'offline', 1, true)`, deadBroker, topic)
	if ended, err := pod.Engine.EndSessionsOfBroker(ctx, deadBroker); err != nil || ended != 1 {
		t.Fatalf("EndSessionsOfBroker: ended=%d err=%v", ended, err)
	}

	type want struct {
		id            string
		expires       func(*float64) bool
		subscriptions int
	}
	now := func(in *float64) bool { return in != nil && *in <= 0 }
	inAnHour := func(in *float64) bool { return near(in, 3600, 30) }
	never := func(in *float64) bool { return in == nil }
	sessions := []want{
		{"clean", now, 0},
		{"v5", inAnHour, 1},
		{"v3", never, 1},
		{"orphan", now, 0},
		{"dead", inAnHour, 0},
	}
	for _, w := range sessions {
		s := snapshotSession(t, mh, w.id)
		if !s.exists || s.connected || s.brokerID != nil {
			t.Errorf("%s: session not ended on the first attempt: %+v", w.id, s)
		}
		if s.willTopic == nil || s.fireIn == nil || *s.fireIn > 0 {
			t.Errorf("%s: will not kept as due: %+v", w.id, s)
		}
		if s.retryIn != nil {
			t.Errorf("%s: first retry held back by %.1fs", w.id, *s.retryIn)
		}
		if !w.expires(s.expiresIn) {
			t.Errorf("%s: wrong session expiry: %+v", w.id, s.expiresIn)
		}
		if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id=$1`, w.id); n != w.subscriptions {
			t.Errorf("%s: %d subscriptions, want %d", w.id, n, w.subscriptions)
		}
	}
	if n := countRows(t, mh, `SELECT count(*) FROM inbound_qos2 WHERE client_id='clean'`); n != 0 {
		t.Errorf("inbound_qos2 rows kept for a session that ended: %d", n)
	}
	if got := failures(); got != 5 {
		t.Errorf("failed will publishes counted: %v, want 5", got)
	}
	if got := overdue(); got != 0 {
		t.Errorf("wills overdue right after they became due: %v", got)
	}

	// A session that ended holding its will still ends for good, and one
	// that goes on still collects messages.
	watch.Publish(t, "sub/v5", []byte("queued"), 1, false)
	watch.Publish(t, "sub/clean", []byte("dropped"), 1, false)
	if n := countRows(t, mh, `SELECT count(*) FROM deliveries WHERE client_id='v5'`); n != 1 {
		t.Errorf("deliveries queued for the persistent session: %d, want 1", n)
	}
	if n := countRows(t, mh, `SELECT count(*) FROM deliveries WHERE client_id='clean'`); n != 0 {
		t.Errorf("deliveries queued for the ended session: %d, want 0", n)
	}

	retryWaits := func(wantSeconds float64) {
		t.Helper()
		for _, w := range sessions {
			if s := snapshotSession(t, mh, w.id); s.willTopic == nil || !near(s.retryIn, wantSeconds, 0.9) {
				t.Errorf("%s: retry in %v s, want about %v (will %v)", w.id, deref(s.retryIn), wantSeconds, s.willTopic)
			}
		}
	}
	if fired := fireDueWills(); fired != 0 {
		t.Fatalf("published %d wills while publishing fails", fired)
	}
	if got := failures(); got != 10 {
		t.Errorf("failed will publishes counted after one retry: %v, want 10", got)
	}
	retryWaits(1)
	fireDueWills()
	if got := failures(); got != 10 {
		t.Errorf("a will was retried before its time: %v failures, want 10", got)
	}

	exec(`UPDATE sessions SET will_fire_at = now() - interval '40 seconds', will_retry_at = now()
	       WHERE will_topic IS NOT NULL`)
	if got := overdue(); got != 5 {
		t.Errorf("wills overdue: %v, want 5", got)
	}
	fireDueWills()
	retryWaits(40)
	exec(`UPDATE sessions SET will_fire_at = now() - interval '1 hour', will_retry_at = now()
	       WHERE will_topic IS NOT NULL`)
	fireDueWills()
	retryWaits(60)
	if got := failures(); got != 20 {
		t.Errorf("failed will publishes counted: %v, want 20", got)
	}
	if got := retainedPayload(t, mh, topic); got != "" {
		t.Fatalf("publish was supposed to fail, but the will is retained: %q", got)
	}

	heal()
	if fired := fireDueWills(); fired != 0 {
		t.Errorf("%d wills retried before their time", fired)
	}
	exec(`UPDATE sessions SET will_retry_at = now() WHERE will_topic IS NOT NULL`)
	if fired := fireDueWills(); fired != 5 {
		t.Errorf("wills published once publishing worked again: %d, want 5", fired)
	}
	for i := 0; i < 5; i++ {
		pk := watch.Read(t, 5*time.Second)
		if pk.FixedHeader.Type != packets.Publish || pk.TopicName != topic || string(pk.Payload) != "offline" {
			t.Fatalf("will %d: got type %d on %q: %q", i+1, pk.FixedHeader.Type, pk.TopicName, pk.Payload)
		}
	}
	if pk := watch.TryRead(300 * time.Millisecond); pk != nil {
		t.Errorf("a will was published twice: type %d on %q", pk.FixedHeader.Type, pk.TopicName)
	}
	if got := overdue(); got != 0 {
		t.Errorf("wills overdue after they were published: %v", got)
	}
	for _, w := range sessions {
		s := snapshotSession(t, mh, w.id)
		if !s.exists || s.connected || s.willTopic != nil || s.fireIn != nil || s.retryIn != nil {
			t.Errorf("%s: will not cleared once published: %+v", w.id, s)
		}
		if !w.expires(s.expiresIn) {
			t.Errorf("%s: publishing the will changed the session's expiry: %+v", w.id, s.expiresIn)
		}
	}
}

func deref(f *float64) any {
	if f == nil {
		return nil
	}
	return *f
}

// TestDueWillNotFiredForReconnectedClient: once a client is back, a will
// scheduled from its previous connection must not go out, and the will
// columns on its row now belong to the new connection.
func TestDueWillNotFiredForReconnectedClient(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	pod := mh.Pods[0]
	ctx := context.Background()

	c := pod.Connect(t, "back-again", withRetainedWill("back/state"), withExpiry(3600))
	defer c.Close()
	// The state a row is in between a reconnect taking ownership and the
	// old schedule being cleared, had those been separate steps.
	if _, err := mh.Pool.Exec(ctx,
		`UPDATE sessions SET will_fire_at = now() - interval '1 second' WHERE client_id='back-again'`); err != nil {
		t.Fatalf("seed stale schedule: %v", err)
	}
	fired, err := pod.Engine.FireDueWills(ctx)
	if err != nil {
		t.Fatalf("FireDueWills: %v", err)
	}
	if fired != 0 || retainedPayload(t, mh, "back/state") != "" {
		t.Errorf("published the will of a connected client (fired=%d)", fired)
	}
}

// TestWillTopicIsValidatedAtConnect: a will topic is a topic name, and is
// held to the same rules as the topic of a PUBLISH.
func TestWillTopicIsValidatedAtConnect(t *testing.T) {
	t.Parallel()
	h := enginetest.NewHarness(t)

	rc, pk := h.ConnectExpectReject(t, "bad-will", withRetainedWill("w/#"))
	defer rc.Close()
	if pk == nil || pk.FixedHeader.Type != packets.Connack || pk.ReasonCode != 0x90 {
		t.Fatalf("want CONNACK 0x90 (Topic Name invalid), got %+v", pk)
	}
	var n int
	if err := h.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM sessions WHERE client_id='bad-will'`).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 0 {
		t.Errorf("a rejected CONNECT left a session row")
	}
}
