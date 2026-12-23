package engine_test

// Probes for the #62 grill: Message Expiry on retained replays that go
// through the delivery queue. Not meant to merge as they are; the fix
// item ports what it needs.

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
	"github.com/bo0tzz/pgmqtt/internal/janitor"
)

func publishRetainedMEI(t *testing.T, c *enginetest.TestClient, topic string, qos byte, mei uint32) {
	t.Helper()
	pk := &packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: qos, Retain: true},
		TopicName:   topic, Payload: []byte("r:" + topic),
	}
	if qos > 0 {
		pk.PacketID = c.NextPacketID()
	}
	if mei > 0 {
		pk.Properties.MessageExpiryInterval = mei
	}
	if err := c.WritePacket(pk); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if qos == 1 {
		if got := c.TryRead(3 * time.Second); got == nil || got.FixedHeader.Type != packets.Puback {
			t.Fatalf("no PUBACK: %+v", got)
		}
	}
	if qos == 2 {
		if got := c.TryRead(3 * time.Second); got == nil || got.FixedHeader.Type != packets.Pubrec {
			t.Fatalf("no PUBREC: %+v", got)
		}
		_ = c.WritePacket(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubrel, Qos: 1}, PacketID: pk.PacketID})
		if got := c.TryRead(3 * time.Second); got == nil || got.FixedHeader.Type != packets.Pubcomp {
			t.Fatalf("no PUBCOMP: %+v", got)
		}
	}
}


func queuedRetained(t *testing.T, h *enginetest.Harness, client string) (n int, withExpiry int) {
	t.Helper()
	if err := h.Pool.QueryRow(context.Background(), `
		SELECT count(*), count(m.expires_at)
		  FROM deliveries d JOIN messages m ON m.id = d.message_id
		 WHERE d.client_id = $1 AND d.retained`, client).Scan(&n, &withExpiry); err != nil {
		t.Fatal(err)
	}
	return
}

// Replay at each subscription QoS reports what is left of the interval.
func TestGrill62ReplayMEIAtEveryQoS(t *testing.T) {
	t.Parallel()
	h := enginetest.NewHarness(t)
	pub := h.Connect(t, "g62a-pub")
	defer pub.Close()
	const mei = 30
	publishRetainedMEI(t, pub, "g62a/q2", 2, mei)
	publishRetainedMEI(t, pub, "g62a/noexp", 1, 0)
	time.Sleep(3 * time.Second)

	for _, qos := range []byte{0, 1, 2} {
		sub := h.Connect(t, "g62a-sub"+string('0'+qos))
		sub.Subscribe(t, "g62a/#", qos)
		seen := 0
		for seen < 2 {
			pk := nextUnacked(sub, 2*time.Second)
			if pk == nil {
				break
			}
			seen++
			got := pk.Properties.MessageExpiryInterval
			t.Logf("sub qos%d: %s qos=%d retain=%v MEI=%d", qos, pk.TopicName, pk.FixedHeader.Qos, pk.FixedHeader.Retain, got)
			switch pk.TopicName {
			case "g62a/q2":
				if got == 0 || got > mei-2 {
					t.Errorf("sub qos%d: MEI=%d after 3 s of %d", qos, got, mei)
				}
			case "g62a/noexp":
				if got != 0 {
					t.Errorf("sub qos%d: message without expiry got MEI=%d", qos, got)
				}
			}
			if !pk.FixedHeader.Retain {
				t.Errorf("sub qos%d: replay without RETAIN", qos)
			}
		}
		if seen != 2 {
			t.Errorf("sub qos%d: %d replays, want 2", qos, seen)
		}
		sub.Kill()
	}
}

// A replay held back by Receive Maximum past its expiry is not sent, on
// either protocol version.
func TestGrill62QueuedBehindReceiveMaximum(t *testing.T) {
	t.Parallel()
	h := enginetest.NewHarness(t)
	pub := h.Connect(t, "g62b-pub")
	defer pub.Close()
	publishRetainedMEI(t, pub, "g62b/ret", 1, 3)
	publishRetainedMEI(t, pub, "g62b/keep", 1, 0)

	sub := h.Connect(t, "g62b-sub", func(p *packets.Packet) { p.Properties.ReceiveMaximum = 1 })
	defer sub.Close()
	sub.Subscribe(t, "g62b/blk", 1)
	pub.Publish(t, "g62b/blk", []byte("blocker"), 1, false)
	blocker := nextUnacked(sub, 2*time.Second)
	if blocker == nil {
		t.Fatal("no blocker")
	}
	sub.Subscribe(t, "g62b/ret", 1)
	sub.Subscribe(t, "g62b/keep", 1)
	if pk := nextUnacked(sub, 500*time.Millisecond); pk != nil {
		t.Fatalf("window is full, yet got %s", pk.TopicName)
	}
	n, withExp := queuedRetained(t, h, "g62b-sub")
	t.Logf("queued retained copies: %d, with expires_at: %d", n, withExp)
	time.Sleep(3500 * time.Millisecond)
	puback(t, sub, blocker)
	pk := nextUnacked(sub, 2*time.Second)
	if pk == nil {
		t.Fatal("nothing after the ack; the unexpired replay is owed")
	}
	t.Logf("after expiry and ack: %s MEI=%d", pk.TopicName, pk.Properties.MessageExpiryInterval)
	if pk.TopicName != "g62b/keep" {
		t.Errorf("expired replay was delivered: %s MEI=%d", pk.TopicName, pk.Properties.MessageExpiryInterval)
	}
}

// A replay queued for a client that then goes away: the janitor removes
// it once expired, and a reconnect (to another broker) gets nothing.
func TestGrill62QueuedForOfflineClient(t *testing.T) {
	t.Parallel()
	for _, version := range []byte{5, 4} {
		mh := enginetest.NewMultiHarness(t, 2, nil)
		h := &enginetest.Harness{Pool: mh.Pool}
		id := "g62c-sub" + string('0'+version)
		opts := func(p *packets.Packet) {
			p.ProtocolVersion = version
			p.Connect.Clean = false
			if version == 5 {
				p.Properties.SessionExpiryInterval = 3600
				p.Properties.SessionExpiryIntervalFlag = true
				p.Properties.ReceiveMaximum = 1
			}
		}
		pub := mh.Pods[0].Connect(t, "g62c-pub")
		publishRetainedMEI(t, pub, "g62c/ret", 1, 3)

		sub := mh.Pods[0].Connect(t, id, opts)
		if version == 5 {
			sub.Subscribe(t, "g62c/blk", 1)
			pub.Publish(t, "g62c/blk", []byte("blocker"), 1, false)
			if nextUnacked(sub, 2*time.Second) == nil {
				t.Fatal("no blocker")
			}
			sub.Subscribe(t, "g62c/ret", 1)
			sub.Kill()
		} else {
			// 3.1.1 has no Receive Maximum: queue the copy as the
			// subscribe path does, for a client that is away.
			sub.Subscribe(t, "g62c/other", 1)
			sub.Kill()
			time.Sleep(300 * time.Millisecond)
			if _, err := mh.Pool.Exec(context.Background(), `
				WITH m AS (INSERT INTO messages(topic, payload, qos, retain, properties, expires_at)
				           SELECT topic, payload, qos, true, properties, expires_at FROM retained WHERE topic='g62c/ret'
				           RETURNING id)
				INSERT INTO deliveries(client_id, message_id, qos, state, retained) SELECT $1, id, 1, 0, true FROM m`, id); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(300 * time.Millisecond)
		n, withExp := queuedRetained(t, h, id)
		t.Logf("v%d: queued retained copies: %d, with expires_at: %d", version, n, withExp)
		if n != 1 {
			t.Fatalf("v%d: setup: %d queued retained copies", version, n)
		}
		time.Sleep(3500 * time.Millisecond)

		if version == 5 {
			jt := janitor.New(mh.Pool, mh.Pods[1].Engine, slog.New(slog.DiscardHandler))
			if err := jt.Tick(context.Background()); err != nil {
				t.Logf("janitor tick: %v", err)
			}
			if n, _ := queuedRetained(t, h, id); n != 0 {
				t.Errorf("v%d: janitor left %d expired queued replay(s)", version, n)
			}
		}
		sub = mh.Pods[1].Connect(t, id, opts)
		for {
			pk := nextUnacked(sub, 1500*time.Millisecond)
			if pk == nil {
				break
			}
			t.Logf("v%d: on reconnect: %s dup=%v MEI=%d", version, pk.TopicName, pk.FixedHeader.Dup, pk.Properties.MessageExpiryInterval)
			if pk.TopicName == "g62c/ret" {
				t.Errorf("v%d: expired replay delivered on reconnect", version)
			}
			_ = sub.WritePacket(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Puback}, PacketID: pk.PacketID})
		}
		sub.Close()
		pub.Close()
		mh.Stop()
	}
}

// A replay that was sent in time and not acknowledged: what happens on
// resume after its expiry. Reports; the spec leaves this open.
func TestGrill62InFlightPastExpiry(t *testing.T) {
	t.Parallel()
	h := enginetest.NewHarness(t)
	pub := h.Connect(t, "g62d-pub")
	defer pub.Close()
	publishRetainedMEI(t, pub, "g62d/ret", 1, 3)
	sub := h.Connect(t, "g62d-sub", persistent)
	sub.Subscribe(t, "g62d/ret", 1)
	first := nextUnacked(sub, 2*time.Second)
	if first == nil {
		t.Fatal("no replay")
	}
	t.Logf("first send: MEI=%d", first.Properties.MessageExpiryInterval)
	sub.Kill()
	time.Sleep(3500 * time.Millisecond)
	jt := janitor.New(h.Pool, h.Engine, slog.New(slog.DiscardHandler))
	_ = jt.Tick(context.Background())
	sub = h.Connect(t, "g62d-sub", persistent)
	defer sub.Close()
	pk := nextUnacked(sub, 2*time.Second)
	if pk == nil {
		t.Logf("in flight past expiry: not resent")
		return
	}
	t.Logf("in flight past expiry: resent dup=%v retain=%v MEI=%d", pk.FixedHeader.Dup, pk.FixedHeader.Retain, pk.Properties.MessageExpiryInterval)
}

