//go:build torture

package torture

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

func uid(p string) string {
	b := make([]byte, 4)
	rand.Read(b)
	return p + "-" + hex.EncodeToString(b)
}

// raw CONNECT builder allowing arbitrary bytes in client id
func rawConnect(v byte, clientID []byte) []byte {
	var vh bytes.Buffer
	vh.Write([]byte{0, 4, 'M', 'Q', 'T', 'T', v, 0x02, 0, 30})
	if v == 5 {
		vh.WriteByte(0)
	}
	vh.Write([]byte{byte(len(clientID) >> 8), byte(len(clientID))})
	vh.Write(clientID)
	return append([]byte{0x10, byte(vh.Len())}, vh.Bytes()...)
}

func TestNulAndBadUTF8ClientID(t *testing.T) {
	for _, id := range [][]byte{[]byte("a\x00b"), {0xff, 0xfe}, []byte("ok\xc3")} {
		for _, v := range []byte{4, 5} {
			nc := rawDial(t, B1)
			c := wrap(t, nc, v)
			c.Raw(rawConnect(v, id))
			ack := c.Recv(3 * time.Second)
			t.Logf("v%d id=%q -> %s closed=%v", v, id, desc(ack), c.Closed(time.Second))
			nc.Close()
		}
	}
}

func rawPublish(topic []byte, payload []byte) []byte {
	var b bytes.Buffer
	b.Write([]byte{byte(len(topic) >> 8), byte(len(topic))})
	b.Write(topic)
	b.Write(payload)
	return append([]byte{0x30, byte(b.Len())}, b.Bytes()...)
}

func TestNulTopic(t *testing.T) {
	for _, topic := range [][]byte{[]byte("a\x00b"), {0xff, 0xfe}, []byte("a/\xed\xa0\x80")} {
		c, _ := Connect(t, B1, Opts{ID: uid("nul"), V: 4, Clean: true})
		c.Raw(rawPublish(topic, []byte("x")))
		c.Send(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}})
		pk := c.Recv(3 * time.Second)
		t.Logf("topic=%q -> %s closed=%v", topic, desc(pk), c.Closed(time.Second))
		c.Kill()
	}
}

func TestV5UserPropertyNul(t *testing.T) {
	sub, _ := Connect(t, B1, Opts{ID: uid("s"), Clean: true})
	sub.Sub(0, "nulprop/#")
	c, _ := Connect(t, B1, Opts{ID: uid("p"), Clean: true})
	pk := &packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, TopicName: "nulprop/a", Payload: []byte("x"), PacketID: 1}
	pk.Properties.User = []packets.UserProperty{{Key: "k", Val: "a\x00b"}}
	c.Send(pk)
	r := c.Recv(3 * time.Second)
	t.Logf("user prop NUL -> %s closed=%v", desc(r), c.Closed(time.Second))
	c2, _ := Connect(t, B1, Opts{ID: uid("p"), Clean: true})
	pk = &packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, TopicName: "nulprop/a", Payload: []byte("x"), PacketID: 1}
	pk.Properties.ContentType = "bad\xff\xfeutf"
	pk.Properties.ResponseTopic = "resp/#"
	pk.Properties.CorrelationData = []byte{0, 1, 2, 0xff}
	c2.Send(pk)
	r = c2.Recv(3 * time.Second)
	t.Logf("bad utf8 content-type + wildcard response topic -> %s closed=%v", desc(r), c2.Closed(time.Second))
	got := sub.Recv(2 * time.Second)
	if got != nil {
		t.Logf("subscriber got: %s ct=%q rt=%q cd=%v", desc(got), got.Properties.ContentType, got.Properties.ResponseTopic, got.Properties.CorrelationData)
	}
}

func TestLongTopics(t *testing.T) {
	rnd := make([]byte, 2500)
	rand.Read(rnd)
	long := "long/" + hex.EncodeToString(rnd) // 5005 incompressible-ish chars
	for _, v := range []byte{4, 5} {
		c, _ := Connect(t, B1, Opts{ID: uid("long"), V: v, Clean: true})
		ack := c.Sub(1, long)
		t.Logf("v%d subscribe 5k filter -> %s closed=%v", v, desc(ack), c.Closed(500*time.Millisecond))
		c.Kill()
		c, _ = Connect(t, B1, Opts{ID: uid("long"), V: v, Clean: true})
		c.Pub(long, []byte("x"), 1, true)
		r := c.Recv(3 * time.Second)
		t.Logf("v%d retained publish to 5k topic -> %s closed=%v", v, desc(r), c.Closed(500*time.Millisecond))
		c.Kill()
		c, _ = Connect(t, B1, Opts{ID: uid("long"), V: v, Clean: true})
		c.Pub(long, []byte("x"), 1, false)
		r = c.Recv(3 * time.Second)
		t.Logf("v%d plain publish to 5k topic -> %s closed=%v", v, desc(r), c.Closed(500*time.Millisecond))
		c.Kill()
	}
	// 65535-byte topic
	huge := strings.Repeat("a", 65535)
	c, _ := Connect(t, B1, Opts{ID: uid("long"), V: 5, Clean: true})
	c.Pub(huge, []byte("x"), 1, true)
	r := c.Recv(3 * time.Second)
	t.Logf("v5 retained publish 65535 'a' topic -> %s closed=%v", desc(r), c.Closed(500*time.Millisecond))
}

func TestSubscribeQoS3(t *testing.T) {
	for _, v := range []byte{4, 5} {
		c, _ := Connect(t, B1, Opts{ID: uid("q3"), V: v, Clean: true})
		// raw SUBSCRIBE pid=1 filter "q3/x" opts=3
		var b bytes.Buffer
		b.Write([]byte{0, 1})
		if v == 5 {
			b.WriteByte(0)
		}
		b.Write([]byte{0, 4, 'q', '3', '/', 'x', 3})
		c.Raw(append([]byte{0x82, byte(b.Len())}, b.Bytes()...))
		r := c.Recv(3 * time.Second)
		t.Logf("v%d SUBSCRIBE qos=3 -> %s closed=%v rows=%s", v, desc(r), c.Closed(500*time.Millisecond),
			q(t, `select count(*)::text from subscriptions where topic_filter='q3/x'`))
		c.Kill()
	}
}
