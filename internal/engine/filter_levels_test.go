package engine_test

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/bo0tzz/pgmqtt/internal/config"
	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
	mqttwire "github.com/bo0tzz/pgmqtt/internal/mqtt"
)

func filterOfLevels(n int) string {
	return strings.TrimSuffix(strings.Repeat("+/", n), "/")
}

func harnessWithMaxFilterLevels(t *testing.T, max int) *enginetest.Harness {
	t.Helper()
	return enginetest.NewHarnessConfig(t, func(c *config.Config) { c.MaxFilterLevels = max }, nil)
}

func TestSubscribeFilterLevelCap(t *testing.T) {
	t.Parallel()
	h := harnessWithMaxFilterLevels(t, 128)
	atCap, overCap := filterOfLevels(128), filterOfLevels(129)
	// Empty levels count: this one has 129 too.
	emptyLevels := strings.Repeat("/", 128)

	for _, tc := range []struct {
		name    string
		id      string
		opts    []func(*packets.Packet)
		refused byte
	}{
		{"v5", "levels-v5", []func(*packets.Packet){persistent}, 0x8F},
		{"v311", "levels-v311", []func(*packets.Packet){v311, persistent}, 0x80},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := h.Connect(t, tc.id, tc.opts...)
			defer c.Close()
			sendSubscribe(t, c, "ok/a", overCap, atCap, emptyLevels, "ok/#")
			want := []byte{0x01, tc.refused, 0x01, tc.refused, 0x01}
			if got := subackCodes(t, c); !bytes.Equal(got, want) {
				t.Errorf("SUBACK codes %#x, want %#x", got, want)
			}
			wantStored := []string{atCap, "ok/#", "ok/a"}
			if got := storedFilters(t, h, tc.id); !equalStrings(got, wantStored) {
				t.Errorf("stored %d filters, want the three granted ones", len(got))
			}
		})
	}
}

func TestSubscribeFilterLevelCapZeroMeansNone(t *testing.T) {
	t.Parallel()
	h := harnessWithMaxFilterLevels(t, 0)
	deep := filterOfLevels(30000)

	for _, tc := range []struct {
		id   string
		opts []func(*packets.Packet)
	}{
		{"nocap-v5", []func(*packets.Packet){persistent}},
		{"nocap-v311", []func(*packets.Packet){v311, persistent}},
	} {
		c := h.Connect(t, tc.id, tc.opts...)
		sendSubscribe(t, c, deep)
		if got := subackCodes(t, c); !bytes.Equal(got, []byte{0x01}) {
			t.Errorf("%s: SUBACK codes %#x, want [0x01]", tc.id, got)
		}
		if got := storedFilters(t, h, tc.id); len(got) != 1 || got[0] != deep {
			t.Errorf("%s: stored %d filters, want the deep one", tc.id, len(got))
		}
		c.Close()
	}
}

// A filter stored by a version without the cap has to stay removable.
func TestUnsubscribeIsNotCappedByFilterLevels(t *testing.T) {
	t.Parallel()
	h := harnessWithMaxFilterLevels(t, 128)
	overCap := filterOfLevels(129)

	for _, tc := range []struct {
		id      string
		pv      byte
		opts    []func(*packets.Packet)
		refused byte
	}{
		{"unsub-v5", mqttwire.ProtocolMQTT5, []func(*packets.Packet){persistent}, 0x8F},
		{"unsub-v311", mqttwire.ProtocolMQTT311, []func(*packets.Packet){v311, persistent}, 0x80},
	} {
		c := h.Connect(t, tc.id, tc.opts...)
		if _, err := h.Pool.Exec(context.Background(),
			`INSERT INTO subscriptions (client_id, topic_filter, qos) VALUES ($1, $2, 0)`,
			tc.id, overCap); err != nil {
			t.Fatalf("%s: insert subscription: %v", tc.id, err)
		}

		sendSubscribe(t, c, overCap)
		if got := subackCodes(t, c); !bytes.Equal(got, []byte{tc.refused}) {
			t.Errorf("%s: SUBACK codes %#x, want [%#x]", tc.id, got, tc.refused)
		}
		var qos int
		if err := h.Pool.QueryRow(context.Background(),
			`SELECT qos FROM subscriptions WHERE client_id=$1`, tc.id).Scan(&qos); err != nil || qos != 0 {
			t.Errorf("%s: refused SUBSCRIBE changed the stored row: qos=%d err=%v", tc.id, qos, err)
		}

		codes := unsubscribe(t, c, tc.pv, overCap)
		if tc.pv == mqttwire.ProtocolMQTT5 && !bytes.Equal(codes, []byte{0x00}) {
			t.Errorf("%s: UNSUBACK codes %#x, want [0x00]", tc.id, codes)
		}
		if got := storedFilters(t, h, tc.id); len(got) != 0 {
			t.Errorf("%s: %d filters still stored after UNSUBSCRIBE", tc.id, len(got))
		}
		c.Close()
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
