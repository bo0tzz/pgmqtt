package engine_test

import (
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
	mqttwire "github.com/bo0tzz/pgmqtt/internal/mqtt"
)

func withWill(topic string, delay uint32, v byte, expiry uint32) func(*packets.Packet) {
	return func(p *packets.Packet) {
		p.ProtocolVersion = v
		p.Connect.Clean = false
		p.Connect.WillFlag = true
		p.Connect.WillTopic = topic
		p.Connect.WillPayload = []byte("offline")
		p.Connect.WillQos = 1
		if v == 5 {
			p.Properties.SessionExpiryInterval = expiry
			p.Properties.SessionExpiryIntervalFlag = true
			p.Connect.WillProperties.WillDelayInterval = delay
		}
	}
}

// A connected client whose sessions row disappears (what a failover that
// lost the CONNECT leaves behind) is closed, its will is published once,
// and its next CONNECT starts a new session.
func TestLostSessionRowClosesConnection(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		v     byte
		delay uint32
	}{{"v5", 5, 0}, {"v5 will delay", 5, 300}, {"v311", 4, 0}} {
		t.Run(tc.name, func(t *testing.T) {
			h := enginetest.NewHarness(t)
			ctx := context.Background()
			w := h.Connect(t, "watcher")
			defer w.Close()
			w.Subscribe(t, "will/#", 1)

			c := h.Connect(t, "victim", withWill("will/victim", tc.delay, tc.v, 3600))
			c.Subscribe(t, "x", 1)
			if _, err := h.Pool.Exec(ctx, `DELETE FROM sessions WHERE client_id='victim'`); err != nil {
				t.Fatal(err)
			}
			if err := h.Engine.SweepOrphanedSocketsForTest(ctx); err != nil {
				t.Fatal(err)
			}
			pk, err := c.NextRaw()
			if tc.v == 5 {
				if err != nil || pk.FixedHeader.Type != packets.Disconnect || pk.ReasonCode != 0x98 {
					t.Fatalf("want DISCONNECT 0x98, got type=%d rc=0x%02x err=%v", pk.FixedHeader.Type, pk.ReasonCode, err)
				}
				_, err = c.NextRaw()
			}
			if err == nil {
				t.Fatalf("connection still open")
			}
			will := w.TryRead(3 * time.Second)
			if will == nil || will.TopicName != "will/victim" {
				t.Fatalf("will not published: %+v", will)
			}
			if extra := w.TryRead(1500 * time.Millisecond); extra != nil {
				t.Fatalf("second will: %+v", extra)
			}
			var n int
			_ = h.Pool.QueryRow(ctx, `SELECT count(*) FROM sessions WHERE client_id='victim'`).Scan(&n)
			if n != 0 {
				t.Fatalf("a sessions row was left behind")
			}
			// A second sweep must not do anything more.
			_ = h.Engine.SweepOrphanedSocketsForTest(ctx)
			if extra := w.TryRead(500 * time.Millisecond); extra != nil {
				t.Fatalf("will after second sweep: %+v", extra)
			}
		})
	}
}

// A CONNECT whose row is not committed yet is not registered, so the sweep
// cannot see it, let alone close it.
func TestSweepLeavesConnectInProgressAlone(t *testing.T) {
	t.Parallel()
	h := enginetest.NewHarness(t)
	ctx := context.Background()
	// Hold the client id's key: the CONNECT's INSERT waits on it.
	tx, err := h.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `INSERT INTO sessions(client_id, connected, protocol_version, clean_start) VALUES ('mid', false, 5, false)`); err != nil {
		t.Fatal(err)
	}
	done := make(chan *enginetest.TestClient, 1)
	go func() { done <- h.Connect(t, "mid", withWill("will/mid", 0, 5, 3600)) }()
	for i := 0; i < 20; i++ {
		if err := h.Engine.SweepOrphanedSocketsForTest(ctx); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	select {
	case <-done:
		t.Fatal("CONNECT finished while its key was held; the test did not hold it in takeOwnership")
	default:
	}
	_ = tx.Rollback(ctx)
	c := <-done
	defer c.Close()
	_ = h.Engine.SweepOrphanedSocketsForTest(ctx)
	if got := c.Subscribe(t, "x", 1); len(got) != 1 || got[0] != 1 {
		t.Fatalf("subscribe after CONNECT: %v", got)
	}
}

// With the sweep running flat out, clients that connect, take each other
// over and disconnect normally are never told their session is lost, and no
// will is published.
func TestSweepUnderChurnClosesNothing(t *testing.T) {
	h := enginetest.NewHarness(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := h.Connect(t, "watcher")
	defer w.Close()
	w.Subscribe(t, "will/#", 1)

	var sweeps atomic.Int64
	go func() {
		for ctx.Err() == nil {
			_ = h.Engine.SweepOrphanedSocketsForTest(ctx)
			sweeps.Add(1)
		}
	}()
	var lost, cycles atomic.Int64
	var wg sync.WaitGroup
	deadline := time.Now().Add(8 * time.Second)
	connect := func(id string, clean bool) (net.Conn, *mqttwire.Reader, error) {
		nc, err := net.DialTimeout("tcp", h.TCPAddr(), 2*time.Second)
		if err != nil {
			return nil, nil, err
		}
		pk := &packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Connect}, ProtocolVersion: 5,
			Connect: packets.ConnectParams{ProtocolName: []byte("MQTT"), Clean: clean, Keepalive: 60, ClientIdentifier: id,
				Username: []byte("test"), UsernameFlag: true, Password: []byte("test"), PasswordFlag: true,
				WillFlag: true, WillTopic: "will/" + id, WillPayload: []byte("offline"), WillQos: 1}}
		pk.Properties.SessionExpiryInterval = 60
		pk.Properties.SessionExpiryIntervalFlag = !clean
		if err := mqttwire.Write(nc, pk); err != nil {
			return nil, nil, err
		}
		r := mqttwire.NewReader(nc)
		r.ProtocolVersion = 5
		// Wait for the CONNACK, or the takeover below could arrive first
		// and be the one taken over.
		if ack, err := r.Read(); err != nil || ack.FixedHeader.Type != packets.Connack {
			_ = nc.Close()
			return nil, nil, fmt.Errorf("no CONNACK: %v", err)
		}
		return nc, r, nil
	}
	// watch reads until the connection ends and counts a 0x98.
	watch := func(r *mqttwire.Reader) {
		for {
			pk, err := r.Read()
			if err != nil {
				return
			}
			if pk.FixedHeader.Type == packets.Disconnect && pk.ReasonCode == 0x98 {
				lost.Add(1)
			}
		}
	}
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; time.Now().Before(deadline); i++ {
				id := fmt.Sprintf("churn-%d-%d", g, i%3)
				a, ar, err := connect(id, i%2 == 0)
				if err != nil {
					continue
				}
				go watch(ar)
				// Take it over, then leave normally.
				b, br, err := connect(id, false)
				if err == nil {
					var bw sync.WaitGroup
					bw.Add(1)
					go func() { defer bw.Done(); watch(br) }()
					time.Sleep(time.Duration(i%5) * time.Millisecond)
					_ = mqttwire.Write(b, &packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Disconnect}, ProtocolVersion: 5})
					bw.Wait()
					_ = b.Close()
				}
				_ = a.Close()
				cycles.Add(1)
			}
		}(g)
	}
	wg.Wait()
	cancel()
	t.Logf("%d connect/takeover/disconnect cycles against %d sweeps", cycles.Load(), sweeps.Load())
	if n := lost.Load(); n != 0 {
		t.Errorf("%d connections were told their session was lost", n)
	}
	if pk := w.TryRead(2 * time.Second); pk != nil {
		t.Errorf("a will was published: %s", pk.TopicName)
	}
}

// A client whose row is gone and that sends SUBSCRIBE before any sweep has
// run gets the same treatment: Postgres refusing the write is the finding.
func TestLostSessionRowFoundBySubscribe(t *testing.T) {
	t.Parallel()
	h := enginetest.NewHarness(t)
	ctx := context.Background()
	w := h.Connect(t, "watcher")
	defer w.Close()
	w.Subscribe(t, "will/#", 1)
	c := h.Connect(t, "victim", withWill("will/victim", 0, 5, 3600))
	if _, err := h.Pool.Exec(ctx, `DELETE FROM sessions WHERE client_id='victim'`); err != nil {
		t.Fatal(err)
	}
	_ = c.WritePacket(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Subscribe, Qos: 1}, ProtocolVersion: 5,
		PacketID: 1, Filters: packets.Subscriptions{{Filter: "x", Qos: 1}}})
	pk, err := c.NextRaw()
	if err != nil || pk.FixedHeader.Type != packets.Disconnect || pk.ReasonCode != 0x98 {
		t.Fatalf("want DISCONNECT 0x98, got type=%d rc=0x%02x err=%v", pk.FixedHeader.Type, pk.ReasonCode, err)
	}
	if will := w.TryRead(3 * time.Second); will == nil || will.TopicName != "will/victim" {
		t.Fatalf("will not published: %+v", will)
	}
}
