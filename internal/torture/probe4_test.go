//go:build torture

package torture

import (
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

func TestEmptyWillPayload(t *testing.T) {
	for _, v := range []byte{4, 5} {
		topic := uid("ew") + "/status"
		w, _ := Connect(t, B2, Opts{ID: uid("w"), Clean: true})
		w.Sub(1, topic)
		p, _ := Connect(t, B1, Opts{ID: uid("p"), Clean: true})
		p.Pub(topic, []byte("online"), 1, true)
		w.RecvType(packets.Publish, 2*time.Second)
		id := uid("ew")
		c, _ := Connect(t, B1, Opts{ID: id, V: v, Clean: true, Will: &packets.Packet{TopicName: topic, Payload: nil, FixedHeader: packets.FixedHeader{Retain: true, Qos: 1}}})
		c.Kill()
		got := w.RecvType(packets.Publish, 12*time.Second)
		t.Logf("v%d empty retained will: delivered=%s; session row: %s; retained rows=%s", v, desc(got),
			q(t, `select 'connected='||connected||' broker_set='||(broker_id is not null) from sessions where client_id=$1`, id),
			q(t, `select count(*)::text from retained where topic=$1`, topic))
	}
}

func TestV3SubackCodes(t *testing.T) {
	c, _ := Connect(t, B1, Opts{ID: uid("v3s"), V: 4, Clean: true})
	ack := c.Sub(1, "$share/g/t", "a/#/b", "ok/t")
	t.Logf("v3.1.1 SUBACK for [$share/g/t, a/#/b, ok/t]: %s closed=%v", desc(ack), c.Closed(300*time.Millisecond))
}
