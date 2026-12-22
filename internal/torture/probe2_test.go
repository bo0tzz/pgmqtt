//go:build torture

package torture

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

func TestWillOnLongTopic(t *testing.T) {
	rnd := make([]byte, 2500)
	rand.Read(rnd)
	long := "longwill/" + hex.EncodeToString(rnd)
	id := uid("lw")
	c, ack := Connect(t, B1, Opts{ID: id, V: 4, Clean: true, Will: &packets.Packet{TopicName: long, Payload: []byte("dead"), FixedHeader: packets.FixedHeader{Retain: true, Qos: 1}}})
	t.Logf("connack %s", desc(ack))
	c.Kill()
	for i := 0; i < 4; i++ {
		time.Sleep(8 * time.Second)
		t.Logf("after %ds: session row: %s", (i+1)*8, q(t, `select 'connected='||connected||' broker='||coalesce(broker_id::text,'null')||' will='||(will_topic is not null) from sessions where client_id=$1`, id))
	}
}

func TestRetainedQoS1Expiry(t *testing.T) {
	topic := uid("retexp") + "/a"
	p, _ := Connect(t, B1, Opts{ID: uid("p"), Clean: true})
	pk := &packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1, Retain: true}, TopicName: topic, Payload: []byte("x"), PacketID: 1}
	pk.Properties.MessageExpiryInterval = 10
	p.Send(pk)
	p.RecvType(packets.Puback, 3*time.Second)
	time.Sleep(4 * time.Second)
	for _, qos := range []byte{0, 1} {
		s, _ := Connect(t, B1, Opts{ID: uid("s"), Clean: true})
		s.Sub(qos, topic)
		got := s.RecvType(packets.Publish, 3*time.Second)
		if got == nil {
			t.Errorf("sub qos%d: no retained", qos)
			continue
		}
		t.Logf("sub qos%d: retained after 4s of 10s expiry: MEI=%d retain=%v", qos, got.Properties.MessageExpiryInterval, got.FixedHeader.Retain)
		s.Kill()
	}
	// offline persistent subscriber: QoS1 retained copy queued, then expiry passes
	id := uid("off")
	s, _ := Connect(t, B1, Opts{ID: id, Clean: true, Props: packets.Properties{SessionExpiryInterval: 300, SessionExpiryIntervalFlag: true, ReceiveMaximum: 1}})
	// fill receive max with one unacked msg so retained copy stays queued
	s.Sub(1, "blk/"+id)
	p.Pub("blk/"+id, []byte("blocker"), 1, false)
	s.RecvType(packets.Publish, 3*time.Second)
	s.Sub(1, topic)
	time.Sleep(8 * time.Second) // retained now expired (4+8 > 10)
	t.Logf("queued copy rows: %s", q(t, `select count(*)::text||' expires_at='||coalesce(max(m.expires_at)::text,'NULL') from deliveries d join messages m on m.id=d.message_id where d.client_id=$1 and d.retained`, id))
	// ack the blocker → retained copy is sent although expired?
	s.Send(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Puback}, PacketID: 1})
	got := s.RecvType(packets.Publish, 3*time.Second)
	t.Logf("after expiry, queued retained copy delivered? %s MEI=%d", desc(got), func() uint32 {
		if got == nil {
			return 0
		}
		return got.Properties.MessageExpiryInterval
	}())
}

func TestExpiredSessionResume(t *testing.T) {
	// session with expiry 1s; reconnect at ~1.2..1.9s must give sessionPresent=false
	resumed := 0
	const n = 30
	for i := 0; i < n; i++ {
		id := uid("exp")
		c, _ := Connect(t, B1, Opts{ID: id, Clean: true, Props: packets.Properties{SessionExpiryInterval: 1, SessionExpiryIntervalFlag: true}})
		c.Sub(1, "exp/"+id)
		c.Disconnect()
		time.Sleep(1100*time.Millisecond + time.Duration(i*25)*time.Millisecond)
		c2, ack := Connect(t, B2, Opts{ID: id, Clean: false, Props: packets.Properties{SessionExpiryInterval: 1, SessionExpiryIntervalFlag: true}})
		if ack.SessionPresent {
			resumed++
			t.Logf("i=%d sleep=%dms: sessionPresent=TRUE after expiry", i, 1100+i*25)
		}
		c2.Disconnect()
	}
	t.Logf("expired sessions resumed: %d/%d", resumed, n)
}

func TestWillDelayVsSessionExpiry(t *testing.T) {
	topic := uid("wd") + "/will"
	s, _ := Connect(t, B2, Opts{ID: uid("s"), Clean: true})
	s.Sub(1, topic)
	w := &packets.Packet{TopicName: topic, Payload: []byte("dead"), FixedHeader: packets.FixedHeader{Qos: 1}}
	w.Properties.WillDelayInterval = 30
	c, _ := Connect(t, B1, Opts{ID: uid("c"), Clean: true, Will: w, Props: packets.Properties{SessionExpiryInterval: 2, SessionExpiryIntervalFlag: true}})
	start := time.Now()
	c.Kill()
	got := s.RecvType(packets.Publish, 8*time.Second)
	t.Logf("will delay 30 / session expiry 2: will after %v: %s", time.Since(start).Round(100*time.Millisecond), desc(got))
	if got == nil {
		t.Errorf("will lost")
	}
}

func TestClientReceiveMaximum(t *testing.T) {
	topic := uid("rm")
	s, _ := Connect(t, B1, Opts{ID: uid("s"), Clean: true, Props: packets.Properties{ReceiveMaximum: 3}})
	s.Sub(2, topic)
	p, _ := Connect(t, B2, Opts{ID: uid("p"), Clean: true})
	for i := 0; i < 10; i++ {
		p.Pub(topic, []byte{byte('0' + i)}, byte(1+i%2), false)
	}
	time.Sleep(2 * time.Second)
	n := 0
	var first []*packets.Packet
	for {
		pk := s.Recv(300 * time.Millisecond)
		if pk == nil {
			break
		}
		n++
		first = append(first, pk)
	}
	t.Logf("RM=3, 10 published unacked: received %d", n)
	if n != 3 {
		t.Errorf("receive maximum violated: %d", n)
	}
	// ack all gradually and check order and that window never exceeds 3
	order := ""
	pending := first
	for len(order) < 10 && len(pending) > 0 {
		pk := pending[0]
		pending = pending[1:]
		order += string(pk.Payload)
		if pk.FixedHeader.Qos == 1 {
			s.Ack(pk)
		} else {
			s.Ack(pk) // PUBREC
			rel := s.RecvType(packets.Pubrel, 2*time.Second)
			if rel == nil {
				t.Fatalf("no PUBREL")
			}
			s.Send(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubcomp}, PacketID: pk.PacketID})
		}
		for {
			nx := s.Recv(400 * time.Millisecond)
			if nx == nil {
				break
			}
			if nx.FixedHeader.Type == packets.Publish {
				pending = append(pending, nx)
			}
		}
		if len(pending) > 3 {
			t.Errorf("window exceeded: %d pending", len(pending))
		}
	}
	t.Logf("order=%s", order)
	if order != "0123456789" {
		t.Errorf("bad order")
	}
}

func TestTopicMatchDifferential(t *testing.T) {
	// reference matcher per MQTT spec 4.7
	ref := func(filter, topic string) bool {
		f := split(filter)
		tp := split(topic)
		if len(topic) > 0 && topic[0] == '$' && (f[0] == "#" || f[0] == "+") {
			return false
		}
		for i := 0; i < len(f); i++ {
			if f[i] == "#" {
				return true
			}
			if i >= len(tp) {
				return false
			}
			if f[i] != "+" && f[i] != tp[i] {
				return false
			}
		}
		return len(f) == len(tp)
	}
	levels := []string{"a", "b", "", "$SYS", "+", "#"}
	var filters, topics []string
	var gen func(prefix string, depth int, wild bool, out *[]string)
	gen = func(prefix string, depth int, wild bool, out *[]string) {
		for _, l := range levels {
			if !wild && (l == "+" || l == "#") {
				continue
			}
			s := l
			if prefix != "\x01" {
				s = prefix + "/" + l
			}
			if !(wild && containsHashNotLast(s)) {
				*out = append(*out, s)
			}
			if depth > 1 && l != "#" {
				gen(s, depth-1, wild, out)
			}
		}
	}
	gen("\x01", 3, true, &filters)
	gen("\x01", 4, false, &topics)
	rows, err := pool.Query(context.Background(), `select f, t, mqtt_topic_match(f,t) from unnest($1::text[]) f, unnest($2::text[]) t where t <> ''`, filters, topics)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	n, bad := 0, 0
	for rows.Next() {
		var f, tp string
		var m bool
		rows.Scan(&f, &tp, &m)
		n++
		if f == "" {
			continue
		}
		if m != ref(f, tp) {
			bad++
			if bad < 15 {
				t.Errorf("mismatch filter=%q topic=%q sql=%v ref=%v", f, tp, m, ref(f, tp))
			}
		}
	}
	t.Logf("compared %d pairs, %d mismatches", n, bad)
}

func split(s string) []string {
	var out []string
	cur := ""
	for _, r := range s {
		if r == '/' {
			out = append(out, cur)
			cur = ""
		} else {
			cur += string(r)
		}
	}
	return append(out, cur)
}

func containsHashNotLast(s string) bool {
	for i, r := range s {
		if r == '#' && i != len(s)-1 {
			return true
		}
	}
	return false
}
