package engine_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
	mqttwire "github.com/bo0tzz/pgmqtt/internal/mqtt"
)

// longTopic returns a topic of exactly n bytes that does not compress
// below the btree entry limit.
func longTopic(t *testing.T, prefix string, n int) string {
	t.Helper()
	rnd := make([]byte, n)
	if _, err := rand.Read(rnd); err != nil {
		t.Fatal(err)
	}
	return (prefix + hex.EncodeToString(rnd))[:n]
}

// PROBE for the #61 grill: every stored use of a 65,535-byte topic.
func TestProbeLongTopics(t *testing.T) {
	mh := enginetest.NewMultiHarness(t, 1, nil)
	pod := mh.Pods[0]
	ctx := context.Background()

	for _, pv := range []byte{mqttwire.ProtocolMQTT311, mqttwire.ProtocolMQTT5} {
		pv := pv
		ver := func(p *packets.Packet) { p.ProtocolVersion = pv }
		t.Run(fmt.Sprintf("v%d", pv), func(t *testing.T) {
			id := func(s string) string { return fmt.Sprintf("lt-%s-%d", s, pv) }
			topic := longTopic(t, fmt.Sprintf("lt%d/", pv), 65535)
			// Differs from topic in its last byte only.
			sibling := topic[:65534] + "z"
			if sibling == topic {
				sibling = topic[:65534] + "y"
			}

			sub := pod.Connect(t, id("sub"), ver)
			defer sub.Close()
			for i := 0; i < 2; i++ {
				if codes := sub.Subscribe(t, topic, 1); len(codes) != 1 || codes[0] != 1 {
					t.Fatalf("subscribe #%d: codes=%v", i, codes)
				}
			}
			if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id=$1`, id("sub")); n != 1 {
				t.Fatalf("resubscribe: want 1 row, got %d", n)
			}
			if codes := sub.Subscribe(t, sibling, 1); codes[0] != 1 {
				t.Fatalf("subscribe sibling: %v", codes)
			}
			if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id=$1`, id("sub")); n != 2 {
				t.Fatalf("sibling filter: want 2 rows, got %d", n)
			}

			pub := pod.Connect(t, id("pub"), ver)
			defer pub.Close()
			pub.Publish(t, topic, []byte("plain"), 1, false)
			if pk := sub.Read(t, 5*time.Second); pk.TopicName != topic || string(pk.Payload) != "plain" {
				t.Fatalf("plain publish: got %d bytes of topic, payload %q", len(pk.TopicName), pk.Payload)
			}
			ack(t, sub, pk1ID(t, sub, nil))

			// Retained: store, replace, replay, clear.
			pub.Publish(t, topic, []byte("r1"), 1, true)
			drainOne(t, sub, "r1")
			pub.Publish(t, topic, []byte("r2"), 1, true)
			drainOne(t, sub, "r2")
			pub.Publish(t, sibling, []byte("s1"), 1, true)
			drainOne(t, sub, "s1")
			if n := countRows(t, mh, `SELECT count(*) FROM retained WHERE topic IN ($1,$2)`, topic, sibling); n != 2 {
				t.Fatalf("retained: want 2 rows, got %d", n)
			}
			var payload []byte
			if err := mh.Pool.QueryRow(ctx, `SELECT payload FROM retained WHERE topic=$1`, topic).Scan(&payload); err != nil || string(payload) != "r2" {
				t.Fatalf("retained replace: payload=%q err=%v", payload, err)
			}
			late := pod.Connect(t, id("late"), ver)
			defer late.Close()
			if codes := late.Subscribe(t, fmt.Sprintf("lt%d/#", pv), 1); codes[0] != 1 {
				t.Fatalf("late subscribe: %v", codes)
			}
			got := map[string]bool{}
			for i := 0; i < 2; i++ {
				pk := late.Read(t, 5*time.Second)
				if !pk.FixedHeader.Retain {
					t.Errorf("replay without RETAIN")
				}
				got[string(pk.Payload)] = true
				ackPk(t, late, &pk)
			}
			if !got["r2"] || !got["s1"] {
				t.Fatalf("retained replay: got %v", got)
			}
			pub.Publish(t, topic, nil, 1, true)
			drainOne(t, sub, "")
			drainOne(t, late, "")
			if n := countRows(t, mh, `SELECT count(*) FROM retained WHERE topic=$1`, topic); n != 0 {
				t.Fatalf("retained clear: %d rows left", n)
			}
			if n := countRows(t, mh, `SELECT count(*) FROM retained WHERE topic=$1`, sibling); n != 1 {
				t.Fatalf("retained clear removed the sibling")
			}

			// UNSUBSCRIBE.
			unsub := func() []byte {
				if err := sub.WritePacket(&packets.Packet{
					FixedHeader:     packets.FixedHeader{Type: packets.Unsubscribe, Qos: 1},
					ProtocolVersion: pv,
					PacketID:        sub.NextPacketID(),
					Filters:         packets.Subscriptions{{Filter: topic}},
				}); err != nil {
					t.Fatal(err)
				}
				pk := sub.Read(t, 5*time.Second)
				if pk.FixedHeader.Type != packets.Unsuback {
					t.Fatalf("want UNSUBACK got %d", pk.FixedHeader.Type)
				}
				return pk.ReasonCodes
			}
			c1 := unsub()
			c2 := unsub()
			if pv == mqttwire.ProtocolMQTT5 && (c1[0] != 0 || c2[0] != 0x11) {
				t.Fatalf("unsubscribe codes: %v then %v", c1, c2)
			}
			if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id=$1`, id("sub")); n != 1 {
				t.Fatalf("unsubscribe: want the sibling left, got %d rows", n)
			}

			// A retained will on a long topic, with a long Response Topic.
			willTopic := longTopic(t, fmt.Sprintf("lt%d/will/", pv), 65535)
			willer := pod.Connect(t, id("will"), ver, func(p *packets.Packet) {
				p.Connect.WillFlag = true
				p.Connect.WillTopic = willTopic
				p.Connect.WillPayload = []byte("gone")
				p.Connect.WillQos = 1
				p.Connect.WillRetain = true
				if pv == mqttwire.ProtocolMQTT5 {
					p.Connect.WillProperties.ResponseTopic = topic
				}
			})
			willer.Kill()
			pk := late.Read(t, 10*time.Second)
			if pk.TopicName != willTopic || string(pk.Payload) != "gone" {
				t.Fatalf("will: got %d bytes of topic, payload %q", len(pk.TopicName), pk.Payload)
			}
			if pv == mqttwire.ProtocolMQTT5 && pk.Properties.ResponseTopic != topic {
				t.Errorf("will: Response Topic lost (%d bytes)", len(pk.Properties.ResponseTopic))
			}
			if n := countRows(t, mh, `SELECT count(*) FROM retained WHERE topic=$1`, willTopic); n != 1 {
				t.Fatalf("retained will not stored")
			}
			if n := countRows(t, mh, `SELECT count(*) FROM sessions WHERE client_id=$1 AND (connected OR will_topic IS NOT NULL)`, id("will")); n != 0 {
				t.Fatalf("will session is wedged")
			}
		})
	}

	// The hash is of the topic's bytes: text that bytea input would read
	// as an escape is neither rejected nor confused with what it escapes.
	t.Run("escapes", func(t *testing.T) {
		c := pod.Connect(t, "lt-esc")
		defer c.Close()
		for _, tp := range []string{`esc/\x41`, `esc/A`, `esc/a\b`, `esc/\\`, `esc/\101`} {
			c.Publish(t, tp, []byte(tp), 1, true)
		}
		if n := countRows(t, mh, `SELECT count(*) FROM retained WHERE topic LIKE 'esc/%' AND convert_from(payload,'UTF8') = topic`); n != 5 {
			t.Fatalf("want 5 distinct retained rows, got %d", n)
		}
	})
}

func pk1ID(t *testing.T, c *enginetest.TestClient, _ *packets.Packet) uint16 { return 0 }

func ack(t *testing.T, c *enginetest.TestClient, _ uint16) {}

// ackPk acknowledges a QoS 1 PUBLISH.
func ackPk(t *testing.T, c *enginetest.TestClient, pk *packets.Packet) {
	t.Helper()
	if pk.FixedHeader.Qos != 1 {
		return
	}
	if err := c.WritePacket(&packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Puback},
		PacketID:    pk.PacketID,
	}); err != nil {
		t.Fatal(err)
	}
}

// drainOne reads one PUBLISH with the given payload and acknowledges it.
func drainOne(t *testing.T, c *enginetest.TestClient, payload string) {
	t.Helper()
	pk := c.Read(t, 5*time.Second)
	if pk.FixedHeader.Type != packets.Publish || string(pk.Payload) != payload {
		t.Fatalf("want PUBLISH %q, got type=%d payload=%q", payload, pk.FixedHeader.Type, pk.Payload)
	}
	ackPk(t, c, &pk)
}
