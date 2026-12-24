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

func readPublish(t *testing.T, c *enginetest.TestClient, topic, payload string) packets.Packet {
	t.Helper()
	pk := c.Read(t, 5*time.Second)
	if pk.FixedHeader.Type != packets.Publish || pk.TopicName != topic || string(pk.Payload) != payload {
		t.Fatalf("want PUBLISH %q on a %d-byte topic, got type=%d payload=%q on a %d-byte topic (same topic: %v)",
			payload, len(topic), pk.FixedHeader.Type, pk.Payload, len(pk.TopicName), pk.TopicName == topic)
	}
	return pk
}

func unsubscribe(t *testing.T, c *enginetest.TestClient, pv byte, filter string) []byte {
	t.Helper()
	if err := c.WritePacket(&packets.Packet{
		FixedHeader:     packets.FixedHeader{Type: packets.Unsubscribe, Qos: 1},
		ProtocolVersion: pv,
		PacketID:        c.NextPacketID(),
		Filters:         packets.Subscriptions{{Filter: filter}},
	}); err != nil {
		t.Fatal(err)
	}
	pk := c.Read(t, 5*time.Second)
	if pk.FixedHeader.Type != packets.Unsuback {
		t.Fatalf("want UNSUBACK, got type %d", pk.FixedHeader.Type)
	}
	return pk.ReasonCodes
}

// TestLongTopics runs every stored use of a topic of the longest length
// MQTT allows, which no btree index on the topic's text can hold.
func TestLongTopics(t *testing.T) {
	mh := enginetest.NewMultiHarness(t, 1, nil)
	pod := mh.Pods[0]
	ctx := context.Background()

	for _, pv := range []byte{mqttwire.ProtocolMQTT311, mqttwire.ProtocolMQTT5} {
		ver := func(p *packets.Packet) { p.ProtocolVersion = pv }
		t.Run(fmt.Sprintf("v%d", pv), func(t *testing.T) {
			id := func(s string) string { return fmt.Sprintf("lt-%s-%d", s, pv) }
			subRows := func() int {
				return countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id=$1`, id("sub"))
			}
			topic := longTopic(t, fmt.Sprintf("lt%d/", pv), 65535)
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
			if n := subRows(); n != 1 {
				t.Fatalf("resubscribe: want 1 row, got %d", n)
			}
			if codes := sub.Subscribe(t, sibling, 1); len(codes) != 1 || codes[0] != 1 {
				t.Fatalf("subscribe sibling: %v", codes)
			}
			if n := subRows(); n != 2 {
				t.Fatalf("sibling filter: want 2 rows, got %d", n)
			}

			pub := pod.Connect(t, id("pub"), ver)
			defer pub.Close()
			pub.Publish(t, topic, []byte("plain"), 1, false)
			readPublish(t, sub, topic, "plain")

			pub.Publish(t, topic, []byte("r1"), 1, true)
			readPublish(t, sub, topic, "r1")
			pub.Publish(t, topic, []byte("r2"), 1, true)
			readPublish(t, sub, topic, "r2")
			pub.Publish(t, sibling, []byte("s1"), 1, true)
			readPublish(t, sub, sibling, "s1")
			if n := countRows(t, mh, `SELECT count(*) FROM retained WHERE topic IN ($1,$2)`, topic, sibling); n != 2 {
				t.Fatalf("retained: want 2 rows, got %d", n)
			}
			var payload []byte
			if err := mh.Pool.QueryRow(ctx, `SELECT payload FROM retained WHERE topic=$1`, topic).Scan(&payload); err != nil || string(payload) != "r2" {
				t.Fatalf("retained replace: payload=%q err=%v", payload, err)
			}

			late := pod.Connect(t, id("late"), ver)
			defer late.Close()
			if codes := late.Subscribe(t, fmt.Sprintf("lt%d/#", pv), 1); len(codes) != 1 || codes[0] != 1 {
				t.Fatalf("late subscribe: %v", codes)
			}
			replayed := map[string]string{}
			for i := 0; i < 2; i++ {
				pk := late.Read(t, 5*time.Second)
				if pk.FixedHeader.Type != packets.Publish || !pk.FixedHeader.Retain {
					t.Fatalf("replay: want a retained PUBLISH, got type=%d retain=%v", pk.FixedHeader.Type, pk.FixedHeader.Retain)
				}
				replayed[pk.TopicName] = string(pk.Payload)
			}
			if replayed[topic] != "r2" || replayed[sibling] != "s1" {
				t.Fatalf("retained replay: wrong payloads (%d topics)", len(replayed))
			}

			pub.Publish(t, topic, nil, 1, true)
			readPublish(t, sub, topic, "")
			readPublish(t, late, topic, "")
			if n := countRows(t, mh, `SELECT count(*) FROM retained WHERE topic=$1`, topic); n != 0 {
				t.Fatalf("retained clear: %d rows left", n)
			}
			if n := countRows(t, mh, `SELECT count(*) FROM retained WHERE topic=$1`, sibling); n != 1 {
				t.Fatalf("retained clear removed the sibling")
			}

			first := unsubscribe(t, sub, pv, topic)
			second := unsubscribe(t, sub, pv, topic)
			if pv == mqttwire.ProtocolMQTT5 && (len(first) != 1 || first[0] != 0 || len(second) != 1 || second[0] != 0x11) {
				t.Fatalf("unsubscribe codes: %v then %v", first, second)
			}
			if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id=$1 AND topic_filter=$2`, id("sub"), sibling); n != 1 || subRows() != 1 {
				t.Fatalf("unsubscribe: want only the sibling left, got %d rows, %d of them the sibling", subRows(), n)
			}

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
				t.Fatalf("will session still connected or still holding its will")
			}
		})
	}
}

// TestTopicsWithBackslashes guards the hash's input: bytea input syntax
// would read `\x41` as `A` and reject `a\b`.
func TestTopicsWithBackslashes(t *testing.T) {
	mh := enginetest.NewMultiHarness(t, 1, nil)
	c := mh.Pods[0].Connect(t, "lt-esc", func(p *packets.Packet) { p.ProtocolVersion = mqttwire.ProtocolMQTT5 })
	defer c.Close()

	topics := []string{`esc/\x41`, `esc/A`, `esc/a\b`, `esc/\\`, `esc/\101`, `esc/\`}
	for _, tp := range topics {
		c.Publish(t, tp, []byte(tp), 1, true)
	}
	if n := countRows(t, mh, `SELECT count(*) FROM retained WHERE topic LIKE 'esc/%' AND convert_from(payload,'UTF8') = topic`); n != len(topics) {
		t.Fatalf("want %d retained rows, each holding its own topic, got %d", len(topics), n)
	}

	for _, tp := range topics {
		if codes := c.Subscribe(t, tp, 0); len(codes) != 1 || codes[0] != 0 {
			t.Fatalf("subscribe %q: %v", tp, codes)
		}
		readPublish(t, c, tp, tp)
	}
	if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id='lt-esc'`); n != len(topics) {
		t.Fatalf("want %d subscriptions, got %d", len(topics), n)
	}
	if codes := unsubscribe(t, c, mqttwire.ProtocolMQTT5, `esc/\x41`); len(codes) != 1 || codes[0] != 0 {
		t.Fatalf("unsubscribe: %v", codes)
	}
	if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id='lt-esc' AND topic_filter='esc/A'`); n != 1 {
		t.Fatalf("unsubscribing `esc/\\x41` removed `esc/A`")
	}

	c.Publish(t, `esc/\x41`, nil, 1, true)
	if n := countRows(t, mh, `SELECT count(*) FROM retained WHERE topic LIKE 'esc/%'`); n != len(topics)-1 {
		t.Fatalf("clearing one topic left %d of %d rows", n, len(topics))
	}
}
