package engine_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/bo0tzz/pgmqtt/internal/engine"
	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
	"github.com/bo0tzz/pgmqtt/internal/listener"
)

// A sender may claim, delete or drop a queued delivery only while the
// sessions row carries its connection's session token (#58). Before
// that, the connection a takeover had superseded could put a row in
// flight after the new connection had looked for those, and the row
// stayed in flight for a connection that no longer existed.

// fenceRig is a subscriber on one broker and a publisher on another
// that share a database and nothing else. The subscriber's sender is
// held and the test drives the sender's functions itself: even with no
// listener, CONNECT kicks the sender, and on a slow machine that kick can
// arrive after the publishes and have it claim the rows first.
type fenceRig struct {
	mh   *enginetest.MultiHarness
	id   string
	sub  *enginetest.TestClient
	pub  *enginetest.TestClient
	conn *engine.Conn
}

func newFenceRig(t *testing.T, id string, subQoS byte, opts ...func(*packets.Packet)) *fenceRig {
	t.Helper()
	mh := enginetest.NewMultiHarness(t, 2, func(e *engine.Engine) func() {
		e.SetHoldSenderForTest(func(clientID string) bool { return clientID == id })
		return nil
	})
	sub := mh.Pods[0].Connect(t, id, append([]func(*packets.Packet){persistent}, opts...)...)
	t.Cleanup(sub.Kill)
	sub.Subscribe(t, "fence/#", subQoS)
	pub := mh.Pods[1].Connect(t, id+"-pub")
	t.Cleanup(pub.Close)
	conn, ok := mh.Pods[0].Engine.ConnFor(id)
	if !ok {
		t.Fatalf("no connection registered for %q", id)
	}
	return &fenceRig{mh: mh, id: id, sub: sub, pub: pub, conn: conn}
}

// rotateToken does to the sessions row what a takeover does.
func rotateToken(t *testing.T, pool *pgxpool.Pool, id string) {
	t.Helper()
	ct, err := pool.Exec(context.Background(),
		`UPDATE sessions SET session_token = gen_random_uuid() WHERE client_id = $1`, id)
	if err != nil || ct.RowsAffected() != 1 {
		t.Fatalf("rotate token: %v (rows %d)", err, ct.RowsAffected())
	}
}

type deliveryRow struct {
	id       int64
	state    int
	packetID *int
}

func (d deliveryRow) String() string {
	pid := "none"
	if d.packetID != nil {
		pid = strconv.Itoa(*d.packetID)
	}
	return fmt.Sprintf("delivery %d state=%d packet_id=%s", d.id, d.state, pid)
}

func deliveriesOf(t *testing.T, pool *pgxpool.Pool, id string) []deliveryRow {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		`SELECT id, state, packet_id FROM deliveries WHERE client_id = $1 ORDER BY id`, id)
	if err != nil {
		t.Fatalf("read deliveries: %v", err)
	}
	defer rows.Close()
	var out []deliveryRow
	for rows.Next() {
		var d deliveryRow
		if err := rows.Scan(&d.id, &d.state, &d.packetID); err != nil {
			t.Fatalf("scan delivery: %v", err)
		}
		out = append(out, d)
	}
	return out
}

// waitQueued waits for the client to have n deliveries, all queued.
func waitQueued(t *testing.T, pool *pgxpool.Pool, id string, n int) []deliveryRow {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		rows := deliveriesOf(t, pool, id)
		if len(rows) == n {
			assertUntouched(t, rows, n)
			return rows
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d deliveries for %q, want %d", len(rows), id, n)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func assertUntouched(t *testing.T, rows []deliveryRow, n int) {
	t.Helper()
	if len(rows) != n {
		t.Fatalf("%d deliveries left, want all %d", len(rows), n)
	}
	for _, d := range rows {
		if d.state != 0 || d.packetID != nil {
			t.Fatalf("%s, want still queued with no packet id", d)
		}
	}
}

// assertClosedAsTakenOver: the connection is closed the way a takeover
// closes one. The client sees its socket close with nothing sent first,
// and the sessions row is left to whoever owns it now.
func assertClosedAsTakenOver(t *testing.T, r *fenceRig) {
	t.Helper()
	if closed, takenOver := r.conn.IsClosedForTest(); !closed || !takenOver {
		t.Fatalf("connection closed=%v takenOver=%v, want both", closed, takenOver)
	}
	_ = r.sub.Conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	if pk, err := r.sub.NextRaw(); err == nil {
		t.Fatalf("client was sent packet type %d, want the socket closed with nothing sent", pk.FixedHeader.Type)
	} else if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
		t.Fatalf("client's socket is still open")
	}
	// finish runs once the read loop has seen the socket close. Give it
	// time to do the damage it must not do.
	time.Sleep(200 * time.Millisecond)
	var connected bool
	if err := r.mh.Pool.QueryRow(context.Background(),
		`SELECT connected FROM sessions WHERE client_id = $1`, r.id).Scan(&connected); err != nil {
		t.Fatalf("session row after the close: %v", err)
	}
	if !connected {
		t.Fatalf("the superseded connection ended the session on its way out")
	}
}

func TestSupersededSenderCannotClaim(t *testing.T) {
	t.Parallel()
	r := newFenceRig(t, "fence-claim", 1)
	ctx := context.Background()

	rotateToken(t, r.mh.Pool, r.id)
	r.pub.Publish(t, "fence/a", []byte("x"), 1, false)
	rows := waitQueued(t, r.mh.Pool, r.id, 1)

	ok, err := r.conn.ClaimInflightForTest(ctx, rows[0].id)
	if ok || !errors.Is(err, engine.ErrNotOwner) {
		t.Fatalf("claim by a superseded connection: ok=%v err=%v, want not owner", ok, err)
	}
	assertUntouched(t, deliveriesOf(t, r.mh.Pool, r.id), 1)

	n, err := r.conn.DrainBatchForTest(ctx)
	if n != 0 || err != nil {
		t.Fatalf("drainBatch: disposed=%d err=%v, want 0 and no error", n, err)
	}
	assertUntouched(t, deliveriesOf(t, r.mh.Pool, r.id), 1)
	assertClosedAsTakenOver(t, r)
}

// TestClaimWaitsForATakeoverInProgress: checking the token is not
// enough. A statement reads the sessions row as of its own start, so a
// takeover that commits while it runs would go unnoticed. The claim has
// to take a lock that a takeover holds, and look again once it has it.
func TestClaimWaitsForATakeoverInProgress(t *testing.T) {
	t.Parallel()
	r := newFenceRig(t, "fence-lock", 1)
	ctx := context.Background()

	r.pub.Publish(t, "fence/a", []byte("x"), 1, false)
	rows := waitQueued(t, r.mh.Pool, r.id, 1)

	// The first half of takeOwnership, held open.
	tx, err := r.mh.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT 1 FROM sessions WHERE client_id = $1 FOR UPDATE`, r.id); err != nil {
		t.Fatalf("lock session row: %v", err)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE sessions SET session_token = gen_random_uuid() WHERE client_id = $1`, r.id); err != nil {
		t.Fatalf("rotate token: %v", err)
	}

	type result struct {
		ok  bool
		err error
	}
	done := make(chan result, 1)
	go func() {
		ok, err := r.conn.ClaimInflightForTest(ctx, rows[0].id)
		done <- result{ok, err}
	}()

	deadline := time.Now().Add(10 * time.Second)
	for {
		var waiting int
		if err := r.mh.Pool.QueryRow(ctx, `
			SELECT count(*) FROM pg_stat_activity
			 WHERE datname = current_database()
			   AND wait_event_type = 'Lock'
			   AND query LIKE '%UPDATE deliveries SET packet_id%'
			   AND pid <> pg_backend_pid()`).Scan(&waiting); err != nil {
			t.Fatalf("pg_stat_activity: %v", err)
		}
		if waiting == 1 {
			break
		}
		select {
		case res := <-done:
			t.Fatalf("claim returned (ok=%v err=%v) while a takeover held the session row; it must wait for it", res.ok, res.err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("claim neither returned nor waited on a lock")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit takeover: %v", err)
	}
	select {
	case res := <-done:
		if res.ok || !errors.Is(res.err, engine.ErrNotOwner) {
			t.Fatalf("claim after the takeover committed: ok=%v err=%v, want not owner", res.ok, res.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("claim still waiting after the takeover committed")
	}
	assertUntouched(t, deliveriesOf(t, r.mh.Pool, r.id), 1)
}

// TestSupersededSenderCannotDelete: the same fence on the two other
// things a sender does to queued rows. It deletes QoS 0 rows before
// writing them, and it deletes rows it cannot send at all, such as a
// message over its own client's Maximum Packet Size, which the
// connection that took the session over need not share.
func TestSupersededSenderCannotDelete(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		qos     byte
		payload int
		opt     func(*packets.Packet)
	}{
		{"qos0", 0, 1, func(*packets.Packet) {}},
		{"oversized", 1, 2000, func(p *packets.Packet) { p.Properties.MaximumPacketSize = 300 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newFenceRig(t, "fence-delete-"+tc.name, tc.qos, tc.opt)
			ctx := context.Background()

			rotateToken(t, r.mh.Pool, r.id)
			for i := 0; i < 2; i++ {
				r.pub.Publish(t, "fence/a", make([]byte, tc.payload), tc.qos, false)
			}
			rows := waitQueued(t, r.mh.Pool, r.id, 2)

			deleted, err := r.conn.DeleteQueuedForTest(ctx, []int64{rows[0].id, rows[1].id})
			if len(deleted) != 0 || !errors.Is(err, engine.ErrNotOwner) {
				t.Fatalf("delete by a superseded connection: deleted=%v err=%v, want not owner", deleted, err)
			}
			assertUntouched(t, deliveriesOf(t, r.mh.Pool, r.id), 2)

			n, err := r.conn.DrainBatchForTest(ctx)
			if n != 0 || err != nil {
				t.Fatalf("drainBatch: disposed=%d err=%v, want 0 and no error", n, err)
			}
			assertUntouched(t, deliveriesOf(t, r.mh.Pool, r.id), 2)
			assertClosedAsTakenOver(t, r)
		})
	}
}

// TestOwnerStillDisposesOfItsRows is the other half: the fence lets the
// owner through, and tells "not owner" from "row no longer queued".
func TestOwnerStillDisposesOfItsRows(t *testing.T) {
	t.Parallel()
	r := newFenceRig(t, "fence-owner", 1)
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		r.pub.Publish(t, "fence/a", []byte("x"), 1, false)
	}
	rows := waitQueued(t, r.mh.Pool, r.id, 3)

	if ok, err := r.conn.ClaimInflightForTest(ctx, rows[0].id); !ok || err != nil {
		t.Fatalf("owner's claim: ok=%v err=%v", ok, err)
	}
	if ok, err := r.conn.ClaimInflightForTest(ctx, rows[0].id); ok || err != nil {
		t.Fatalf("claim of a row already in flight: ok=%v err=%v, want false and no error", ok, err)
	}
	deleted, err := r.conn.DeleteQueuedForTest(ctx, []int64{rows[0].id, rows[1].id})
	if err != nil || len(deleted) != 1 || deleted[0] != rows[1].id {
		t.Fatalf("owner's delete: deleted=%v err=%v, want only the queued row %d", deleted, err, rows[1].id)
	}
	left := deliveriesOf(t, r.mh.Pool, r.id)
	if len(left) != 2 || left[0].state != 1 || left[0].packetID == nil || left[1].state != 0 {
		t.Fatalf("rows after the owner's claim and delete: %+v", left)
	}
	if closed, _ := r.conn.IsClosedForTest(); closed {
		t.Fatalf("the owner's connection was closed")
	}
}

// TestTakeoverUnderLoadStrandsNothing takes a session over while it is
// being published to, with the old socket left open, in the shapes that
// differ in how the old connection ends: the same broker or another,
// an old client that acknowledges or one that has gone silent, a
// Receive Maximum window, QoS 2. Afterwards every message has arrived,
// none twice on the new connection, in order, and no delivery is left.
//
// The race needs the old sender's claim to land after the new
// connection has read what is in flight. On its own that is rare, so
// the senders here pause before every claim, which makes it the usual
// case: without the fence a row is stranded in most rounds.
func TestTakeoverUnderLoadStrandsNothing(t *testing.T) {
	t.Parallel()
	const claimPause = 20 * time.Millisecond
	slowClaim := func(e *engine.Engine) func() {
		e.SetBeforeClaimForTest(func(clientID string) {
			if strings.HasSuffix(clientID, "-sub") {
				time.Sleep(claimPause)
			}
		})
		return nil
	}
	mh := enginetest.NewMultiHarness(t, 2, slowClaim)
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

	shapes := []takeoverShape{
		{name: "same-broker/v4/old-acks", v: 4, oldAcks: true, qos: 1},
		{name: "same-broker/v4/old-silent", v: 4, qos: 1},
		{name: "same-broker/v5-rm4/old-acks", v: 5, rm: 4, oldAcks: true, qos: 1},
		{name: "same-broker/v5-rm4/old-silent", v: 5, rm: 4, qos: 1},
		{name: "other-broker/v4/old-acks", cross: true, v: 4, oldAcks: true, qos: 1},
		{name: "other-broker/v4/old-silent", cross: true, v: 4, qos: 1},
		{name: "other-broker/v5-rm4/old-acks", cross: true, v: 5, rm: 4, oldAcks: true, qos: 1},
		{name: "other-broker/v5-rm4/old-silent", cross: true, v: 5, rm: 4, qos: 1},
		{name: "other-broker/v5-rm4/qos2/old-acks", cross: true, v: 5, rm: 4, oldAcks: true, qos: 2},
	}
	const rounds = 2
	for _, s := range shapes {
		for i := 0; i < rounds; i++ {
			t.Run(fmt.Sprintf("%s/%d", s.name, i), func(t *testing.T) {
				t.Parallel()
				takeoverRound(t, mh, s, fmt.Sprintf("to-%s-%d", strings.ReplaceAll(s.name, "/", "-"), i))
			})
		}
	}
}

type takeoverShape struct {
	name    string
	cross   bool   // the new connection goes to another broker than the old
	v       byte   // protocol version
	rm      uint16 // Receive Maximum (v5), 0 for unset
	oldAcks bool   // the old client acknowledges what it is sent
	qos     byte   // the subscription's QoS; publishes are QoS 1 or 2 to match
}

// ackFor answers a delivery as a client does: PUBACK or PUBREC for a
// PUBLISH, PUBCOMP for a PUBREL.
func ackFor(c *enginetest.TestClient, pk *packets.Packet) {
	var typ byte
	switch {
	case pk.FixedHeader.Type == packets.Publish && pk.FixedHeader.Qos == 1:
		typ = packets.Puback
	case pk.FixedHeader.Type == packets.Publish && pk.FixedHeader.Qos == 2:
		typ = packets.Pubrec
	case pk.FixedHeader.Type == packets.Pubrel:
		typ = packets.Pubcomp
	default:
		return
	}
	_ = c.WritePacket(&packets.Packet{FixedHeader: packets.FixedHeader{Type: typ}, PacketID: pk.PacketID})
}

func takeoverRound(t *testing.T, mh *enginetest.MultiHarness, s takeoverShape, base string) {
	id := base + "-sub"
	topic := base + "/t"
	opts := func(p *packets.Packet) {
		p.ProtocolVersion = s.v
		p.Connect.Clean = false
		p.Connect.Keepalive = 600
		if s.v == 5 {
			p.Properties.SessionExpiryInterval = 3600
			p.Properties.SessionExpiryIntervalFlag = true
			if s.rm > 0 {
				p.Properties.ReceiveMaximum = s.rm
			}
		}
	}
	oldPod, newPod := mh.Pods[0], mh.Pods[0]
	if s.cross {
		newPod = mh.Pods[1]
	}

	old := oldPod.Connect(t, id, opts)
	old.Subscribe(t, base+"/#", s.qos)

	// The publisher sends numbered messages at a rate the paused senders
	// keep up with, and waits for each acknowledgement.
	pub := mh.Pods[1].Connect(t, base+"-pub")
	stop := make(chan struct{})
	type pubResult struct {
		n   int
		err error
	}
	pubDone := make(chan pubResult, 1)
	go func() {
		n := 0
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				pubDone <- pubResult{n, nil}
				return
			case <-tick.C:
			}
			if err := pub.WritePacket(&packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
				TopicName:   topic,
				Payload:     []byte(strconv.Itoa(n + 1)),
				PacketID:    pub.NextPacketID(),
			}); err != nil {
				pubDone <- pubResult{n, fmt.Errorf("publish %d: %w", n+1, err)}
				return
			}
			_ = pub.Conn.SetReadDeadline(time.Now().Add(10 * time.Second))
			if ack, err := pub.NextRaw(); err != nil || ack.FixedHeader.Type != packets.Puback {
				pubDone <- pubResult{n, fmt.Errorf("puback for %d: type %d, %v", n+1, ack.FixedHeader.Type, err)}
				return
			}
			n++
		}
	}()

	// The old client keeps its socket open until the broker closes it.
	// What it acknowledged counts as delivered; what it only received
	// does not, and has to arrive on the new connection.
	var (
		mu       sync.Mutex
		oldAcked = map[int]bool{}
		oldDone  = make(chan struct{})
	)
	go func() {
		defer close(oldDone)
		for {
			pk, err := old.NextRaw()
			if err != nil {
				return
			}
			if !s.oldAcks {
				continue
			}
			if pk.FixedHeader.Type == packets.Publish {
				n, _ := strconv.Atoi(string(pk.Payload))
				mu.Lock()
				oldAcked[n] = true
				mu.Unlock()
			}
			ackFor(old, &pk)
		}
	}()

	time.Sleep(300 * time.Millisecond)
	nu := newPod.Connect(t, id, opts)
	defer nu.Kill()

	type received struct {
		n   int
		dup bool
		pid uint16
	}
	var seq []received
	// read takes one packet off the new connection, or reports that
	// none came in time.
	read := func(timeout time.Duration) bool {
		_ = nu.Conn.SetReadDeadline(time.Now().Add(timeout))
		pk, err := nu.NextRaw()
		if err != nil {
			if ne, ok := err.(interface{ Timeout() bool }); !ok || !ne.Timeout() {
				t.Fatalf("new connection: %v (received so far: %v)", err, seq)
			}
			return false
		}
		if pk.FixedHeader.Type == packets.Publish {
			n, _ := strconv.Atoi(string(pk.Payload))
			seq = append(seq, received{n, pk.FixedHeader.Dup, pk.PacketID})
		}
		ackFor(nu, &pk)
		return true
	}
	for deadline := time.Now().Add(500 * time.Millisecond); time.Now().Before(deadline); {
		read(100 * time.Millisecond)
	}
	close(stop)
	res := <-pubDone
	pub.Kill()
	if res.err != nil {
		t.Fatalf("publisher: %v", res.err)
	}
	total := res.n
	if total == 0 {
		t.Fatalf("nothing was published")
	}

	// Idle: read until the client has no deliveries left. A row that is
	// still there after the connection has been quiet for three seconds
	// is one nobody is going to send.
	var left []deliveryRow
	for quietSince := time.Now(); ; {
		if read(200 * time.Millisecond) {
			quietSince = time.Now()
			continue
		}
		left = deliveriesOf(t, mh.Pool, id)
		if len(left) == 0 || time.Since(quietSince) > 3*time.Second {
			break
		}
	}
	old.Kill()
	<-oldDone

	for _, d := range left {
		t.Errorf("delivery left behind: %s", d)
	}
	seen := map[int][]received{}
	last := 0
	for _, r := range seq {
		seen[r.n] = append(seen[r.n], r)
		if r.n < last {
			t.Errorf("out of order: %d (dup=%v) arrived after %d", r.n, r.dup, last)
		}
		last = max(last, r.n)
	}
	mu.Lock()
	defer mu.Unlock()
	for n := 1; n <= total; n++ {
		if len(seen[n]) == 0 && !oldAcked[n] {
			t.Errorf("message %d of %d was neither delivered on the new connection nor acknowledged on the old", n, total)
		}
		if len(seen[n]) > 1 {
			t.Errorf("message %d delivered %d times on the new connection: %+v", n, len(seen[n]), seen[n])
		}
	}
	if t.Failed() {
		t.Logf("published %d, new connection received %d, old acknowledged %d", total, len(seq), len(oldAcked))
	}
}
