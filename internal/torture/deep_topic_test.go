//go:build torture

package torture

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

// The probes for #70 expect the issue's 20,000 non-matching subscriptions
// to be in the database already (see the issue's repro SQL).

func deepTopic(levels int) string { return strings.Repeat("a/", levels-1) + "b" }

func TestDeepTopicPublish(t *testing.T) {
	for _, pv := range []byte{5, 4} {
		for _, levels := range []int{3, 128, 1000, 32768} {
			c, _ := Connect(t, B1, Opts{ID: fmt.Sprintf("p70-pub-%d-%d", pv, levels), V: pv, Clean: true})
			start := time.Now()
			c.Pub(deepTopic(levels), []byte("x"), 1, false)
			pk := c.Recv(30 * time.Second)
			t.Logf("v%d %5d levels: %v after %v; closed=%v", pv, levels, desc(pk), time.Since(start).Round(time.Millisecond), c.Closed(time.Second))
			c.Kill()
		}
	}
}

func TestDeepTopicWill(t *testing.T) {
	levels := 32768
	watch, _ := Connect(t, B1, Opts{ID: "p70-watch", Clean: true})
	watch.Sub(1, "#")
	w, ack := Connect(t, B1, Opts{ID: "p70-will", Clean: true, Will: &packets.Packet{
		FixedHeader: packets.FixedHeader{Qos: 1}, TopicName: deepTopic(levels), Payload: []byte("gone")}})
	t.Logf("CONNECT with a %d-level will: %v", levels, desc(ack))
	// A second client's will, 1 s delayed and on a short topic, shows
	// whether the janitor still gets to other work meanwhile.
	o, _ := Connect(t, B1, Opts{ID: "p70-other", Clean: true,
		Props: packets.Properties{SessionExpiryInterval: 60, SessionExpiryIntervalFlag: true},
		Will: &packets.Packet{TopicName: "p70/other", Payload: []byte("other"),
			Properties: packets.Properties{WillDelayInterval: 1}}})
	start := time.Now()
	w.Kill()
	o.Kill()
	deadline := start.Add(45 * time.Second)
	for time.Now().Before(deadline) {
		pk := watch.Recv(time.Until(deadline))
		if pk == nil {
			break
		}
		if pk.FixedHeader.Type == packets.Publish {
			topic := pk.TopicName
			if len(topic) > 20 {
				topic = fmt.Sprintf("%s… (%d bytes)", topic[:20], len(topic))
			}
			t.Logf("will on %s after %v", topic, time.Since(start).Round(time.Millisecond))
			watch.Ack(pk)
		}
	}
	t.Logf("after %v: session row of p70-will: %s", time.Since(start).Round(time.Second),
		q(t, `SELECT format('connected=%s broker=%s will=%s fire_at=%s retry_at=%s', connected, broker_id IS NOT NULL, will_topic IS NOT NULL, will_fire_at - now(), will_retry_at - now()) FROM sessions WHERE client_id='p70-will'`))
}

// A subscriber with many filters receives messages on a deep topic: the
// drain query matches each delivery against each of its filters. Run it
// without the 20,000 subscriptions, so that the publish itself is quick.
func TestDeepTopicDrain(t *testing.T) {
	v, _ := Connect(t, B1, Opts{ID: "p70-victim", Clean: true})
	for i := 0; i < 10; i++ {
		var fs []string
		for j := 0; j < 100; j++ {
			fs = append(fs, fmt.Sprintf("v/%d/%d", i, j))
		}
		v.Sub(1, fs...)
	}
	v.Sub(1, "deep/#")
	p, _ := Connect(t, B1, Opts{ID: "p70-drain-pub", Clean: true})
	for _, levels := range []int{4, 1000, 32766} {
		const n = 20
		start := time.Now()
		for i := 0; i < n; i++ {
			p.Pub("deep/"+deepTopic(levels-1), []byte("x"), 0, false)
		}
		got := 0
		for got < n {
			pk := v.Recv(60 * time.Second)
			if pk == nil {
				break
			}
			if pk.FixedHeader.Type == packets.Publish {
				got++
				v.Ack(pk)
			}
		}
		t.Logf("%5d levels: victim got %d/%d in %v (publisher closed=%v)", levels, got, n, time.Since(start).Round(time.Millisecond), p.Closed(0))
	}
}
