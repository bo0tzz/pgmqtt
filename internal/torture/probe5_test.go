//go:build torture

package torture

import (
	"os/exec"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

func sh(t *testing.T, args ...string) {
	out, err := exec.Command("/workspace/tmp/pgha.sh", args...).CombinedOutput()
	t.Logf("pgha %v: %s (err=%v)", args, out, err)
}

func alive(c *Client) string {
	if c.Closed(0) {
		return "CLOSED"
	}
	c.Send(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}})
	if c.RecvType(packets.Pingresp, 3*time.Second) == nil {
		return "NO-PINGRESP"
	}
	return "alive"
}

func drainPubs(c *Client, d time.Duration) (out []string) {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		pk := c.Recv(time.Until(deadline))
		if pk == nil {
			if c.Closed(0) {
				break
			}
			continue
		}
		if pk.FixedHeader.Type == packets.Publish {
			out = append(out, pk.TopicName+"="+string(pk.Payload))
			c.Ack(pk)
		}
	}
	return
}

// mode: "lossy" (standby cut off before the last writes) or "clean"
func failoverScenario(t *testing.T, lossy bool) {
	base := uid("fo")
	se := packets.Properties{SessionExpiryInterval: 3600, SessionExpiryIntervalFlag: true}
	will := func(id string) *packets.Packet {
		return &packets.Packet{TopicName: base + "/will/" + id, Payload: []byte("offline"), FixedHeader: packets.FixedHeader{Qos: 1}}
	}
	// before the cut: watcher on B2, A (persistent sub) on B1, R on B1 which will reconnect after the cut
	w, _ := Connect(t, B2, Opts{ID: base + "-w", Clean: true, Props: se, KA: 600})
	w.Sub(1, base+"/will/#")
	a, _ := Connect(t, B1, Opts{ID: base + "-a", Clean: false, Props: se, Will: will("a"), KA: 600})
	a.Sub(1, base+"/a")
	r, _ := Connect(t, B1, Opts{ID: base + "-r", Clean: false, Props: se, Will: will("r"), KA: 600})
	r.Sub(1, base+"/r")
	time.Sleep(1500 * time.Millisecond) // let it replicate
	if lossy {
		sh(t, "cut")
	}
	// after the cut (lost if lossy): N is a new session; R reconnects (token rotates); A adds a subscription
	n, _ := Connect(t, B1, Opts{ID: base + "-n", Clean: false, Props: se, Will: will("n"), KA: 600})
	n.Sub(1, base+"/n")
	r.Kill()
	time.Sleep(300 * time.Millisecond)
	for drainPubs(w, 1500*time.Millisecond) != nil {
	} // r's will from the kill
	r, _ = Connect(t, B2, Opts{ID: base + "-r", Clean: false, Props: se, Will: will("r"), KA: 600})
	a.Sub(1, base+"/a2")
	p, _ := Connect(t, B2, Opts{ID: base + "-p", Clean: true, KA: 600})
	p.Pub(base+"/a", []byte("pre-failover"), 1, false)
	t.Logf("pre-failover publish ack: %s", desc(p.RecvType(packets.Puback, 3*time.Second)))
	t.Logf("pre-failover a got: %v", drainPubs(a, time.Second))

	sh(t, "failover", "immediate")
	time.Sleep(12 * time.Second)

	t.Logf("after failover: a=%s r=%s n=%s w=%s p=%s", alive(a), alive(r), alive(n), alive(w), alive(p))
	t.Logf("wills seen by watcher (all three clients are still connected, so any will is false): %v", drainPubs(w, 2*time.Second))
	for _, id := range []string{"a", "r", "n", "w"} {
		t.Logf("row %s: %s | subs=%s", id,
			q(t, `select 'connected='||connected||' broker_set='||(broker_id is not null) from sessions where client_id=$1`, base+"-"+id),
			q(t, `select coalesce(string_agg(topic_filter, ','),'none') from subscriptions where client_id=$1`, base+"-"+id))
	}
	p2, _ := Connect(t, B2, Opts{ID: base + "-p2", Clean: true})
	for _, tp := range []string{"a", "a2", "r", "n"} {
		p2.Pub(base+"/"+tp, []byte("post-failover"), 1, false)
		if p2.RecvType(packets.Puback, 5*time.Second) == nil {
			t.Errorf("post-failover publish to %s not acked", tp)
		}
	}
	t.Logf("post-failover: a got %v", drainPubs(a, 3*time.Second))
	t.Logf("post-failover: r got %v", drainPubs(r, time.Second))
	t.Logf("post-failover: n got %v", drainPubs(n, time.Second))
	time.Sleep(40 * time.Second) // past dead-broker grace and orphan sweeps
	t.Logf("+40s: a=%s r=%s n=%s", alive(a), alive(r), alive(n))
	t.Logf("+40s wills seen by watcher: %v", drainPubs(w, 2*time.Second))
	for _, tp := range []string{"a", "a2", "r", "n"} {
		p2.Pub(base+"/"+tp, []byte("late"), 1, false)
		p2.RecvType(packets.Puback, 5*time.Second)
	}
	t.Logf("+40s: a got %v", drainPubs(a, 3*time.Second))
	t.Logf("+40s: r got %v", drainPubs(r, time.Second))
	t.Logf("+40s: n got %v", drainPubs(n, time.Second))
	for _, id := range []string{"a", "r", "n"} {
		t.Logf("row %s: %s | subs=%s", id,
			q(t, `select 'connected='||connected||' broker_set='||(broker_id is not null) from sessions where client_id=$1`, base+"-"+id),
			q(t, `select coalesce(string_agg(topic_filter, ','),'none') from subscriptions where client_id=$1`, base+"-"+id))
	}
}

func TestFailoverLossy(t *testing.T) { failoverScenario(t, true) }
func TestFailoverClean(t *testing.T) { failoverScenario(t, false) }
