package engine_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
)

func sendSubscribe(t *testing.T, c *enginetest.TestClient, filters ...string) {
	t.Helper()
	subs := make(packets.Subscriptions, 0, len(filters))
	for _, f := range filters {
		subs = append(subs, packets.Subscription{Filter: f, Qos: 1})
	}
	if err := c.WritePacket(&packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Subscribe, Qos: 1},
		PacketID:    c.NextPacketID(),
		Filters:     subs,
	}); err != nil {
		t.Fatalf("write subscribe: %v", err)
	}
}

func subackCodes(t *testing.T, c *enginetest.TestClient) []byte {
	t.Helper()
	pk := c.Read(t, 5*time.Second)
	if pk.FixedHeader.Type != packets.Suback {
		t.Fatalf("expected SUBACK, got type=%d", pk.FixedHeader.Type)
	}
	return pk.ReasonCodes
}

func expectClosedWithoutPacket(t *testing.T, c *enginetest.TestClient) {
	t.Helper()
	if err := c.Conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}
	pk, err := c.NextRaw()
	if err == nil {
		t.Fatalf("expected the connection to close, got packet type=%d codes=%#x",
			pk.FixedHeader.Type, pk.ReasonCodes)
	}
	if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
		t.Fatalf("connection still open after 5s")
	}
}

func storedFilters(t *testing.T, h *enginetest.Harness, clientID string) []string {
	t.Helper()
	rows, err := h.Pool.Query(context.Background(),
		`SELECT topic_filter FROM subscriptions WHERE client_id=$1 ORDER BY topic_filter`, clientID)
	if err != nil {
		t.Fatalf("query subscriptions: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var f string
		if err := rows.Scan(&f); err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, f)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return out
}

// 3.1.1 has no SUBACK code for a malformed filter, and the connection
// has to be closed [MQTT-4.7.1-2], [MQTT-4.8.0-1].
func TestV311SubscribeMalformedFilterClosesConnection(t *testing.T) {
	t.Parallel()
	h := enginetest.NewHarness(t)

	for i, bad := range []string{"a/#/b", "a+/b", "a/b#", "$share/g/a/#/b", ""} {
		id := "sub311-bad-" + itoa(i)
		c := h.Connect(t, id, v311, persistent)
		sendSubscribe(t, c, "ok/before", bad, "ok/after")
		expectClosedWithoutPacket(t, c)
		c.Kill()
		if got := storedFilters(t, h, id); len(got) != 0 {
			t.Errorf("filter %q: packet stored %q, want nothing", bad, got)
		}
	}
}

// [MQTT-3.9.3-2]: a 3.1.1 SUBACK carries only 0x00, 0x01, 0x02 and 0x80.
func TestV311SubscribeSharedFilterRefusedWith0x80(t *testing.T) {
	t.Parallel()
	h := enginetest.NewHarness(t)

	shared := []string{"$share/g/t", "$share/g", "$share//t", "$share/+/t", "$share/", "$share/g/#"}
	for i, f := range shared {
		id := "sub311-share-" + itoa(i)
		c := h.Connect(t, id, v311, persistent)
		sendSubscribe(t, c, f, "ok/t")
		if got := subackCodes(t, c); !bytes.Equal(got, []byte{0x80, 0x01}) {
			t.Errorf("filter %q: SUBACK codes %#x, want [0x80 0x01]", f, got)
		}
		if got := storedFilters(t, h, id); len(got) != 1 || got[0] != "ok/t" {
			t.Errorf("filter %q: stored %q, want only ok/t", f, got)
		}
		c.Close()
	}

	c := h.Connect(t, "sub311-share-all", v311)
	defer c.Close()
	sendSubscribe(t, c, append(shared, "ok/#", "$SYS/#")...)
	for i, code := range subackCodes(t, c) {
		if code > 0x02 && code != 0x80 {
			t.Errorf("position %d: code %#x is not a 3.1.1 return code", i, code)
		}
	}
}

func TestV5SubscribeRefusalCodes(t *testing.T) {
	t.Parallel()
	h := enginetest.NewHarness(t)

	c := h.Connect(t, "sub5-codes", persistent)
	defer c.Close()
	sendSubscribe(t, c, "$share/g/t", "$share/g", "$share//t", "$share/g/a/#/b", "a/#/b", "a+/b", "ok/t")
	want := []byte{0x9E, 0x9E, 0x9E, 0x9E, 0x8F, 0x8F, 0x01}
	if got := subackCodes(t, c); !bytes.Equal(got, want) {
		t.Errorf("SUBACK codes %#x, want %#x", got, want)
	}
	if got := storedFilters(t, h, "sub5-codes"); len(got) != 1 || got[0] != "ok/t" {
		t.Errorf("stored %q, want only ok/t", got)
	}
}

// 3.1.1 has no DISCONNECT from the server, so a protocol error can only
// close the connection.
func TestV311SubscribeEmptyFiltersClosesWithoutDisconnect(t *testing.T) {
	t.Parallel()
	h := enginetest.NewHarness(t)

	c := h.Connect(t, "sub311-empty", v311)
	defer c.Kill()
	sendSubscribe(t, c)
	expectClosedWithoutPacket(t, c)
}
