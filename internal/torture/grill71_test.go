//go:build torture

package torture

import (
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

// Probes for #71 against two real brokers: clients send DISCONNECT while
// Postgres is down, so the end of their session cannot be recorded when
// it happens.

type leaver struct {
	name string
	opts Opts
	// leave is nil for a client that drops its connection without a DISCONNECT.
	leave    *packets.Packet
	wantWill bool
	// wantGone: the session must not exist afterwards.
	wantGone bool
}

func disconnect(reason byte, expiry *uint32) *packets.Packet {
	pk := &packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Disconnect}, ReasonCode: reason}
	if expiry != nil {
		pk.Properties.SessionExpiryInterval = *expiry
		pk.Properties.SessionExpiryIntervalFlag = true
	}
	return pk
}

func leavers() []leaver {
	zero, minute := uint32(0), uint32(60)
	return []leaver{
		{name: "v5-kept", opts: Opts{Props: se(3600)}, leave: disconnect(0, nil)},
		{name: "v5-ended", opts: Opts{Clean: true}, leave: disconnect(0, nil), wantGone: true},
		{name: "v3-persistent", opts: Opts{V: 4}, leave: disconnect(0, nil)},
		{name: "v3-clean", opts: Opts{V: 4, Clean: true}, leave: disconnect(0, nil), wantGone: true},
		{name: "v5-expiry-to-0", opts: Opts{Props: se(3600)}, leave: disconnect(0, &zero), wantGone: true},
		{name: "v5-expiry-to-60", opts: Opts{Props: se(3600)}, leave: disconnect(0, &minute)},
		{name: "v5-with-will", opts: Opts{Props: se(3600)}, leave: disconnect(4, nil), wantWill: true},
		{name: "v5-dropped", opts: Opts{Props: se(3600)}, wantWill: true},
	}
}

func pg(t *testing.T, args ...string) {
	t.Helper()
	if out, err := exec.Command("/workspace/tmp/pg.sh", args...).CombinedOutput(); err != nil {
		t.Fatalf("pg.sh %v: %v: %s", args, err, out)
	}
}

// leaveDuringOutage connects every leaver to each of addrs, stops
// Postgres, has them leave, runs during (still without Postgres) and
// starts Postgres again after outage.
func leaveDuringOutage(t *testing.T, base string, addrs []string, outage time.Duration, during func()) {
	type conn struct {
		c *Client
		l leaver
	}
	var conns []conn
	for bi, addr := range addrs {
		for _, l := range leavers() {
			o := l.opts
			o.ID = base + "-" + l.name + "-" + string(rune('1'+bi))
			o.KA = 600
			o.Will = &packets.Packet{TopicName: base + "/will/" + o.ID, Payload: []byte("offline"),
				FixedHeader: packets.FixedHeader{Qos: 1, Retain: true}}
			c, _ := Connect(t, addr, o)
			c.Sub(1, base+"/data/"+o.ID)
			conns = append(conns, conn{c, l})
		}
	}
	pg(t, "stop")
	stopped := time.Now()
	time.Sleep(200 * time.Millisecond)
	for _, x := range conns {
		if x.l.leave != nil {
			x.c.Send(x.l.leave)
		}
		x.c.Kill()
	}
	if during != nil {
		during()
	}
	time.Sleep(time.Until(stopped.Add(outage)))
	pg(t, "start")
	t.Logf("Postgres was down for %v", time.Since(stopped).Round(100*time.Millisecond))
}

func checkLeavers(t *testing.T, base string, brokers int) {
	for bi := 0; bi < brokers; bi++ {
		for _, l := range leavers() {
			id := base + "-" + l.name + "-" + string(rune('1'+bi))
			will := q(t, `SELECT count(*)::text FROM retained WHERE topic=$1`, base+"/will/"+id) == "1"
			row := q(t, `SELECT concat_ws(' ', 'connected='||connected, 'owned='||(broker_id IS NOT NULL),
				'will='||(will_topic IS NOT NULL), 'expires_in='||round(extract(epoch FROM session_expires_at - now())),
				'subs='||(SELECT count(*) FROM subscriptions s WHERE s.client_id=sessions.client_id))
				FROM sessions WHERE client_id=$1`, id)
			gone := strings.HasPrefix(row, "ERR:")
			verdict := "ok"
			switch {
			case will != l.wantWill:
				verdict = "WRONG WILL"
			case gone != l.wantGone:
				verdict = "WRONG SESSION"
			case !gone && (strings.Contains(row, "owned=true") || strings.Contains(row, "connected=true")):
				verdict = "NOT ENDED"
			case l.name == "v5-expiry-to-60" && !strings.Contains(row, "expires_in=5") && !strings.Contains(row, "expires_in=4") && !strings.Contains(row, "expires_in=3") && !strings.Contains(row, "expires_in=2") && !strings.Contains(row, "expires_in=1"):
				verdict = "WRONG EXPIRY"
			}
			if gone {
				row = "no row"
			}
			t.Logf("%-28s will published=%-5v (want %-5v) %s: %s", id, will, l.wantWill, row, verdict)
			if verdict != "ok" {
				t.Errorf("%s: %s", id, verdict)
			}
		}
	}
}

// TestGrill71Outage: Postgres is down for a few seconds, which both
// brokers survive, and each ends the sessions it could not end at the
// time once Postgres is back.
func TestGrill71Outage(t *testing.T) {
	base := uid("g71")
	leaveDuringOutage(t, base, []string{B1, B2}, 4*time.Second, nil)
	// The orphan sweep waits for a row to be 20 s old and runs every 5 s.
	time.Sleep(30 * time.Second)
	checkLeavers(t, base, 2)
}

// TestGrill71BrokerDies: the broker is killed during the outage, so what
// its clients asked for at DISCONNECT is in no memory and in no row when
// the other broker reaps it.
func TestGrill71BrokerDies(t *testing.T) {
	base := uid("g71k")
	leaveDuringOutage(t, base, []string{B1}, 4*time.Second, func() {
		time.Sleep(time.Second)
		if err := syscall.Kill(pid(t, "1"), syscall.SIGKILL); err != nil {
			t.Fatalf("kill broker 1: %v", err)
		}
	})
	defer startB1(t)
	// A dead broker is reaped 30 to 35 s after its lock is free.
	time.Sleep(45 * time.Second)
	checkLeavers(t, base, 1)
}

func startB1(t *testing.T) {
	if out, err := exec.Command("/workspace/tmp/brokers.sh", "start1").CombinedOutput(); err != nil {
		t.Errorf("start broker 1: %v: %s", err, out)
	}
}

// TestGrill71ReconnectElsewhere: the clients are back on the other broker
// as soon as Postgres is, before their old broker has recorded how they
// left. Logged, not asserted, apart from the will.
func TestGrill71ReconnectElsewhere(t *testing.T) {
	base := uid("g71r")
	leaveDuringOutage(t, base, []string{B1}, 3*time.Second, nil)
	for _, l := range leavers() {
		id := base + "-" + l.name + "-1"
		o := Opts{ID: id, V: l.opts.V, NoExpect: true}
		if o.V != 4 {
			o.Props = se(3600)
		}
		var ack *packets.Packet
		var c *Client
		for i := 0; i < 20 && ack == nil; i++ {
			c, ack = Connect(t, B2, o)
			if ack == nil {
				time.Sleep(100 * time.Millisecond)
			}
		}
		if ack == nil {
			t.Errorf("%s: could not reconnect", id)
			continue
		}
		defer c.Disconnect()
		time.Sleep(200 * time.Millisecond)
		will := q(t, `SELECT count(*)::text FROM retained WHERE topic=$1`, base+"/will/"+id) == "1"
		t.Logf("%-28s session present=%-5v (old session should be gone: %-5v) will published=%-5v (want %v)",
			id, ack.SessionPresent, l.wantGone, will, l.wantWill)
	}
	time.Sleep(8 * time.Second)
	for _, l := range leavers() {
		id := base + "-" + l.name + "-1"
		will := q(t, `SELECT count(*)::text FROM retained WHERE topic=$1`, base+"/will/"+id) == "1"
		if will && !l.wantWill {
			t.Errorf("%s: discarded will was published", id)
		}
		t.Logf("%-28s after the old broker's sweep: will published=%v", id, will)
	}
}

// TestLossyFailover71: the clients leave while Postgres is up and
// the end of each session is recorded, on a primary whose standby has
// stopped receiving. The standby is then promoted, so the rows are back
// as they were while the clients were connected. Needs the standby
// (pgha.sh rebuild) and brokers started with both hosts in their URL.
func TestLossyFailover71(t *testing.T) {
	base := uid("g71f")
	type conn struct {
		c *Client
		l leaver
	}
	var conns []conn
	for bi, addr := range []string{B1, B2} {
		for _, l := range leavers() {
			o := l.opts
			o.ID = base + "-" + l.name + "-" + string(rune('1'+bi))
			o.KA = 600
			o.Will = &packets.Packet{TopicName: base + "/will/" + o.ID, Payload: []byte("offline"),
				FixedHeader: packets.FixedHeader{Qos: 1, Retain: true}}
			c, _ := Connect(t, addr, o)
			c.Sub(1, base+"/data/"+o.ID)
			conns = append(conns, conn{c, l})
		}
	}
	time.Sleep(time.Second)
	out, err := exec.Command("/workspace/tmp/pgha.sh", "cut").CombinedOutput()
	t.Logf("cut: %s (%v)", strings.TrimSpace(string(out)), err)
	for _, x := range conns {
		if x.l.leave != nil {
			x.c.Send(x.l.leave)
		}
		x.c.Kill()
	}
	time.Sleep(500 * time.Millisecond)
	t.Logf("on the old primary, sessions still owned: %s",
		q(t, `SELECT count(*)::text FROM sessions WHERE client_id LIKE $1 AND broker_id IS NOT NULL`, base+"-%"))
	out, err = exec.Command("/workspace/tmp/pgha.sh", "failover", "immediate").CombinedOutput()
	t.Logf("failover: %s (%v)", strings.TrimSpace(string(out)), err)
	time.Sleep(40 * time.Second)
	checkLeavers(t, base, 2)
}
