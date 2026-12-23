//go:build torture

package torture

import (
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

// st reports a client's state: "alive", "NO-PINGRESP", or "CLOSED(...)" with
// the DISCONNECT reason code the server sent first, if any. Publishes seen on
// the way are appended to pubs.
func st(c *Client, pubs *[]string) string {
	disc := "bare"
	take := func(pk *packets.Packet) {
		switch pk.FixedHeader.Type {
		case packets.Disconnect:
			disc = fmt.Sprintf("DISCONNECT 0x%02x %q", pk.ReasonCode, pk.Properties.ReasonString)
		case packets.Publish:
			*pubs = append(*pubs, pk.TopicName[strings.LastIndex(pk.TopicName, "/")+1:]+"="+string(pk.Payload))
			c.Ack(pk)
		}
	}
	for {
		pk := c.Recv(200 * time.Millisecond)
		if pk == nil {
			break
		}
		take(pk)
	}
	if c.Closed(0) {
		return "CLOSED(" + disc + ")"
	}
	c.Send(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}})
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		pk := c.Recv(time.Until(deadline))
		if pk == nil {
			break
		}
		if pk.FixedHeader.Type == packets.Pingresp {
			return "alive"
		}
		take(pk)
	}
	if c.Closed(0) {
		return "CLOSED(" + disc + ")"
	}
	return "NO-PINGRESP"
}

func row(t *testing.T, id string) string {
	return q(t, `select 'connected='||connected||' broker='||coalesce((select 'b'||row_number from (select broker_id b, row_number() over (order by broker_id) from (select distinct broker_id from sessions where broker_id is not null) x) y where b=broker_id)::text,'NULL')||' will='||(will_topic is not null) from sessions where client_id=$1`, id) +
		" subs=" + q(t, `select coalesce(string_agg(regexp_replace(topic_filter,'.*/',''), ',' order by topic_filter),'none') from subscriptions where client_id=$1`, id)
}

func scenario59(t *testing.T, lossy bool) {
	base := uid("f59")
	se := packets.Properties{SessionExpiryInterval: 3600, SessionExpiryIntervalFlag: true}
	will := func(id string, delay uint32) *packets.Packet {
		pk := &packets.Packet{TopicName: base + "/will/" + id, Payload: []byte("offline"), FixedHeader: packets.FixedHeader{Qos: 1}}
		if delay > 0 {
			pk.Properties.WillDelayInterval = delay
		}
		return pk
	}
	cl := map[string]*Client{}
	conn := func(id, addr string, o Opts) *packets.Packet {
		o.ID = base + "-" + id
		if o.KA == 0 {
			o.KA = 600
		}
		c, ack := Connect(t, addr, o)
		cl[id] = c
		return ack
	}
	wills := func(d time.Duration) []string {
		var out []string
		for _, p := range drainPubs(cl["w"], d) {
			out = append(out, p[strings.LastIndex(p, "/")+1:])
		}
		sort.Strings(out)
		return out
	}

	// Before the cut.
	conn("w", B2, Opts{Clean: true, Props: se})
	cl["w"].Sub(1, base+"/will/#")
	for id, addr := range map[string]string{"s1": B1, "s2": B2, "a": B1, "r": B1, "r1": B1} {
		conn(id, addr, Opts{Props: se, Will: will(id, 0)})
		cl[id].Sub(1, base+"/"+id)
	}
	conn("d", B1, Opts{Props: se})
	cl["d"].Sub(1, base+"/d")
	cl["d"].Disconnect()
	time.Sleep(1500 * time.Millisecond) // let it replicate
	if lossy {
		sh(t, "cut")
	}

	// After the cut: all of this is lost in a lossy failover.
	conn("n", B1, Opts{Props: se, Will: will("n", 0)})                                // new v5 session
	conn("n4", B1, Opts{V: 4, Will: will("n4", 0)})                                   // new 3.1.1 persistent session
	conn("nd", B2, Opts{Props: se, Will: will("nd", 30)})                             // new v5 session, will delay 30 s
	conn("nc", B1, Opts{Clean: true, Will: will("nc", 0)})                            // new v5 session, expiry 0
	conn("nw", B2, Opts{Props: se})                                                   // new v5 session, no will
	for _, id := range []string{"n", "n4", "nd", "nc", "nw"} {
		cl[id].Sub(1, base+"/"+id)
	}
	cl["r"].Kill()
	cl["r1"].Kill()
	time.Sleep(300 * time.Millisecond)
	t.Logf("wills from killing r and r1 (expected): %v", wills(2*time.Second))
	t.Logf("r reconnects on the other broker: %s", desc(conn("r", B2, Opts{Props: se, Will: will("r", 0)})))
	t.Logf("r1 reconnects on the same broker: %s", desc(conn("r1", B1, Opts{Props: se, Will: will("r1", 0)})))
	t.Logf("d (disconnected before the cut) connects: %s", desc(conn("d", B1, Opts{Props: se, Will: will("d", 0)})))
	cl["a"].Sub(1, base+"/a2")
	time.Sleep(500 * time.Millisecond)

	sh(t, "failover", "immediate")
	t0 := time.Now()
	ids := []string{"s1", "s2", "a", "n", "n4", "nd", "nc", "nw", "r", "r1", "d", "w"}
	got := map[string]*[]string{}
	for _, id := range ids {
		got[id] = &[]string{}
	}
	report := func(label string) map[string]string {
		states := map[string]string{}
		for _, id := range ids {
			if id == "w" {
				states[id] = "alive" // checked at the end; its publishes are the wills
				continue
			}
			states[id] = st(cl[id], got[id])
			t.Logf("%s %-3s %-28s row: %s", label, id, states[id], row(t, base+"-"+id))
		}
		return states
	}
	time.Sleep(12 * time.Second)
	s12 := report("+12s")
	w12 := wills(2 * time.Second)
	t.Logf("+12s wills: %v", w12)

	p, _ := Connect(t, B2, Opts{ID: base + "-p", Clean: true})
	pubAll := func(payload string) {
		for _, tp := range []string{"s1", "s2", "a", "a2", "n", "n4", "nd", "nc", "nw", "r", "r1", "d"} {
			p.Pub(base+"/"+tp, []byte(payload), 1, false)
			if p.RecvType(packets.Puback, 5*time.Second) == nil {
				t.Errorf("publish %s to %s not acked", payload, tp)
			}
		}
	}
	pubAll("post")
	time.Sleep(2 * time.Second)
	time.Sleep(time.Until(t0.Add(55 * time.Second))) // past dead-broker grace and orphan sweeps
	s55 := report("+55s")
	w55 := wills(2 * time.Second)
	t.Logf("+55s wills (since +12s): %v", w55)
	for _, id := range ids {
		t.Logf("received by %-3s %v", id, *got[id])
	}

	// What reconnecting gives each closed client.
	for _, id := range ids {
		if !strings.HasPrefix(s55[id], "CLOSED") {
			continue
		}
		o := Opts{Props: se}
		if id == "n4" {
			o = Opts{V: 4}
		}
		ack := conn(id, B1, o)
		t.Logf("reconnect %-3s sp=%v row: %s", id, ack.SessionPresent, row(t, base+"-"+id))
	}

	if s := alive(cl["w"]); s != "alive" {
		t.Errorf("watcher is %s", s)
	}
	allWills := append(append([]string{}, w12...), w55...)
	sort.Strings(allWills)
	if !lossy {
		for _, id := range ids {
			if s55[id] != "alive" {
				t.Errorf("clean failover: %s is %s, want alive", id, s55[id])
			}
		}
		if len(allWills) != 0 {
			t.Errorf("clean failover: wills %v, want none", allWills)
		}
		return
	}
	for _, id := range []string{"s1", "s2", "a", "w"} {
		if s55[id] != "alive" {
			t.Errorf("%s is %s, want alive", id, s55[id])
		}
	}
	for _, id := range []string{"n", "n4", "nd", "nc", "nw", "r", "r1", "d"} {
		if !strings.HasPrefix(s12[id], "CLOSED") {
			t.Errorf("%s is %s at +12s, want closed", id, s12[id])
		}
	}
	t.Logf("all wills after failover: %v", allWills)
}

func TestLossy59(t *testing.T) { scenario59(t, true) }
func TestClean59(t *testing.T) { scenario59(t, false) }
