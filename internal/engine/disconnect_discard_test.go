package engine_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
	mqttwire "github.com/bo0tzz/pgmqtt/internal/mqtt"
)

// failSessionEndOf makes every attempt to end clientID's session fail
// inside Postgres, as an unreachable database would, and returns a func
// that lets them through again.
func failSessionEndOf(t *testing.T, mh *enginetest.MultiHarness, clientID string) (heal func()) {
	t.Helper()
	ctx := context.Background()
	if _, err := mh.Pool.Exec(ctx, `
		CREATE FUNCTION test_fail_session_end() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF OLD.client_id = TG_ARGV[0] AND OLD.broker_id IS NOT NULL
			   AND (TG_OP = 'DELETE' OR NEW.broker_id IS NULL) THEN
				RAISE EXCEPTION 'injected session end failure';
			END IF;
			IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
			RETURN NEW;
		END $$`); err != nil {
		t.Fatalf("create function: %v", err)
	}
	if _, err := mh.Pool.Exec(ctx,
		`CREATE TRIGGER test_fail_session_end BEFORE UPDATE OR DELETE ON sessions
		 FOR EACH ROW EXECUTE FUNCTION test_fail_session_end('`+clientID+`')`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	return func() {
		t.Helper()
		if _, err := mh.Pool.Exec(ctx, `DROP TRIGGER test_fail_session_end ON sessions`); err != nil {
			t.Fatalf("drop trigger: %v", err)
		}
	}
}

// leaveWithFailedSessionEnd has the client send its DISCONNECT while the
// end of its session cannot be recorded, and returns once the broker has
// given up on it: the row still names the broker, with no connection.
func leaveWithFailedSessionEnd(t *testing.T, mh *enginetest.MultiHarness, pod *enginetest.Pod,
	c *enginetest.TestClient, clientID string, disconnect ...func(*packets.Packet)) {
	t.Helper()
	heal := failSessionEndOf(t, mh, clientID)
	c.Disconnect(t, disconnect...)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, ok := pod.Engine.ConnFor(clientID); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("connection still registered after DISCONNECT")
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond)
	heal()
	if s := snapshotSession(t, mh, clientID); !s.exists || s.brokerID == nil {
		t.Fatalf("the session end was not made to fail: %+v", s)
	}
	if _, err := mh.Pool.Exec(context.Background(),
		`UPDATE sessions SET last_seen = now() - interval '1 hour' WHERE client_id=$1`, clientID); err != nil {
		t.Fatalf("backdate: %v", err)
	}
}

func asV311(persistent bool) func(*packets.Packet) {
	return func(p *packets.Packet) {
		p.ProtocolVersion = 4
		p.Connect.Clean = !persistent
	}
}

// TestDiscardedWillNotFiredLater: a client that sent a normal DISCONNECT
// has discarded its will. If the end of its session could not be recorded
// then, the broker must not publish that will when it records it later.
func TestDiscardedWillNotFiredLater(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		connect  []func(*packets.Packet)
		wantGone bool
	}{
		{"v5 kept", []func(*packets.Packet){withExpiry(3600)}, false},
		{"v5 ended", nil, true},
		{"v3 persistent", []func(*packets.Packet){asV311(true)}, false},
		{"v3 clean", []func(*packets.Packet){asV311(false)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mh := enginetest.NewMultiHarness(t, 1, nil)
			pod := mh.Pods[0]
			c := pod.Connect(t, "leaver", append([]func(*packets.Packet){withRetainedWill("leaver/state")}, tc.connect...)...)
			leaveWithFailedSessionEnd(t, mh, pod, c, "leaver")

			if err := pod.Engine.EndOrphanedSessionsForTest(context.Background()); err != nil {
				t.Fatalf("sweep: %v", err)
			}

			s := snapshotSession(t, mh, "leaver")
			if s.exists == tc.wantGone || s.brokerID != nil || s.willTopic != nil {
				t.Errorf("session after the sweep (want gone: %v): %+v", tc.wantGone, s)
			}
			if got := retainedPayload(t, mh, "leaver/state"); got != "" {
				t.Errorf("discarded will was published: retained payload %q", got)
			}
		})
	}
}

// TestReconnectFindsUnrecordedDisconnect: the client is back before the
// broker has managed to record how it left. Its CONNECT must find the
// session as the DISCONNECT left it.
func TestReconnectFindsUnrecordedDisconnect(t *testing.T) {
	t.Parallel()
	t.Run("session ended", func(t *testing.T) {
		t.Parallel()
		mh := enginetest.NewMultiHarness(t, 1, nil)
		pod := mh.Pods[0]
		c := pod.Connect(t, "leaver", withRetainedWill("leaver/state"), withExpiry(3600))
		c.Subscribe(t, "leaver/in", 1)
		leaveWithFailedSessionEnd(t, mh, pod, c, "leaver", func(p *packets.Packet) {
			p.Properties.SessionExpiryInterval = 0
			p.Properties.SessionExpiryIntervalFlag = true
		})

		again := pod.Connect(t, "leaver", withExpiry(3600))
		defer again.Close()
		if again.SessionPresent {
			t.Error("Session Present 1 for a session that ended at DISCONNECT")
		}
		if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id='leaver'`); n != 0 {
			t.Errorf("new session has %d subscriptions of the one that ended", n)
		}
		if got := retainedPayload(t, mh, "leaver/state"); got != "" {
			t.Errorf("discarded will was published: retained payload %q", got)
		}
	})
	t.Run("end still failing", func(t *testing.T) {
		t.Parallel()
		mh := enginetest.NewMultiHarness(t, 1, nil)
		pod := mh.Pods[0]
		c := pod.Connect(t, "leaver", withExpiry(3600))
		c.Subscribe(t, "leaver/in", 1)
		heal := failSessionEndOf(t, mh, "leaver")
		c.Disconnect(t, func(p *packets.Packet) {
			p.Properties.SessionExpiryInterval = 0
			p.Properties.SessionExpiryIntervalFlag = true
		})
		deadline := time.Now().Add(5 * time.Second)
		for {
			if _, ok := pod.Engine.ConnFor("leaver"); !ok {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("connection still registered after DISCONNECT")
			}
			time.Sleep(10 * time.Millisecond)
		}

		nc, err := net.DialTimeout("tcp", pod.TCPAddr, 2*time.Second)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer nc.Close()
		connect := &packets.Packet{
			FixedHeader:     packets.FixedHeader{Type: packets.Connect},
			ProtocolVersion: mqttwire.ProtocolMQTT5,
			Connect: packets.ConnectParams{
				ProtocolName:     []byte("MQTT"),
				Keepalive:        60,
				ClientIdentifier: "leaver",
				Username:         []byte("test"),
				UsernameFlag:     true,
				Password:         []byte("test"),
				PasswordFlag:     true,
			},
		}
		withExpiry(3600)(connect)
		if err := mqttwire.Write(nc, connect); err != nil {
			t.Fatalf("write connect: %v", err)
		}
		_ = nc.SetReadDeadline(time.Now().Add(10 * time.Second))
		r := mqttwire.NewReader(nc)
		r.ProtocolVersion = mqttwire.ProtocolMQTT5
		if resp, err := r.Read(); err == nil {
			t.Fatalf("CONNECT answered (type %d, reason %d, Session Present %v) while the end of the last connection could not be recorded",
				resp.FixedHeader.Type, resp.ReasonCode, resp.SessionPresent)
		}

		heal()
		again := pod.Connect(t, "leaver", withExpiry(3600))
		defer again.Close()
		if again.SessionPresent {
			t.Error("Session Present 1 for a session that ended at DISCONNECT")
		}
		if n := countRows(t, mh, `SELECT count(*) FROM subscriptions WHERE client_id='leaver'`); n != 0 {
			t.Errorf("new session has %d subscriptions of the one that ended", n)
		}
	})
	t.Run("will asked for", func(t *testing.T) {
		t.Parallel()
		mh := enginetest.NewMultiHarness(t, 1, nil)
		pod := mh.Pods[0]
		c := pod.Connect(t, "leaver", withRetainedWill("leaver/state"), withExpiry(3600))
		leaveWithFailedSessionEnd(t, mh, pod, c, "leaver", func(p *packets.Packet) { p.ReasonCode = 0x04 })

		again := pod.Connect(t, "leaver", withExpiry(3600))
		defer again.Close()
		if !again.SessionPresent {
			t.Error("Session Present 0 for a session that had an hour left")
		}
		if got := retainedPayload(t, mh, "leaver/state"); got != "offline" {
			t.Errorf("will asked for with DISCONNECT 0x04 not published: retained payload %q", got)
		}
	})
}

// TestDisconnectWithWillFiredLater: DISCONNECT
// 0x04 asks for the will, so the later session end has to publish it.
func TestDisconnectWithWillFiredLater(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	pod := mh.Pods[0]
	c := pod.Connect(t, "leaver", withRetainedWill("leaver/state"), withExpiry(3600))
	leaveWithFailedSessionEnd(t, mh, pod, c, "leaver", func(p *packets.Packet) { p.ReasonCode = 0x04 })

	if err := pod.Engine.EndOrphanedSessionsForTest(context.Background()); err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if got := retainedPayload(t, mh, "leaver/state"); got != "offline" {
		t.Errorf("will asked for with DISCONNECT 0x04 not published: retained payload %q", got)
	}
}

// TestDisconnectExpiryAppliedLater: a Session Expiry
// Interval given in DISCONNECT replaces the one from CONNECT, also when
// the session is ended later from its row.
func TestDisconnectExpiryAppliedLater(t *testing.T) {
	t.Parallel()
	setExpiry := func(seconds uint32) func(*packets.Packet) {
		return func(p *packets.Packet) {
			p.Properties.SessionExpiryInterval = seconds
			p.Properties.SessionExpiryIntervalFlag = true
		}
	}
	t.Run("shortened", func(t *testing.T) {
		t.Parallel()
		mh := enginetest.NewMultiHarness(t, 1, nil)
		pod := mh.Pods[0]
		c := pod.Connect(t, "leaver", withExpiry(3600))
		leaveWithFailedSessionEnd(t, mh, pod, c, "leaver", setExpiry(60))
		if err := pod.Engine.EndOrphanedSessionsForTest(context.Background()); err != nil {
			t.Fatalf("sweep: %v", err)
		}
		if s := snapshotSession(t, mh, "leaver"); !s.exists || s.brokerID != nil || !near(s.expiresIn, 60, 30) {
			t.Errorf("want the session to expire in ~60s, got %+v (expiresIn %v)", s, deref(s.expiresIn))
		}
	})
	t.Run("to zero", func(t *testing.T) {
		t.Parallel()
		mh := enginetest.NewMultiHarness(t, 1, nil)
		pod := mh.Pods[0]
		c := pod.Connect(t, "leaver", withExpiry(3600))
		c.Subscribe(t, "leaver/in", 1)
		leaveWithFailedSessionEnd(t, mh, pod, c, "leaver", setExpiry(0))
		if err := pod.Engine.EndOrphanedSessionsForTest(context.Background()); err != nil {
			t.Fatalf("sweep: %v", err)
		}
		if s := snapshotSession(t, mh, "leaver"); s.exists {
			t.Errorf("session ended by DISCONNECT with expiry 0 survives: %+v (expiresIn %v)", s, deref(s.expiresIn))
		}
	})
}

// TestLostSessionEndKeepsDisconnect: a failover to a standby that
// had not received the transaction recording a session's end brings the
// row back as it was before: owned by this broker, with the will and the
// expiry from CONNECT. The orphan sweep then ends it from the row, and
// must still apply what the DISCONNECT changed.
func TestLostSessionEndKeepsDisconnect(t *testing.T) {
	t.Parallel()
	setExpiry := func(seconds uint32) func(*packets.Packet) {
		return func(p *packets.Packet) {
			p.Properties.SessionExpiryInterval = seconds
			p.Properties.SessionExpiryIntervalFlag = true
		}
	}
	for _, tc := range []struct {
		name       string
		connect    []func(*packets.Packet)
		disconnect []func(*packets.Packet)
		wantGone   bool
		wantWill   string
		wantExpiry float64
		// again: the client connects and leaves once more before the row comes back.
		again bool
		wait  time.Duration
	}{
		{name: "kept",
			connect: []func(*packets.Packet){withExpiry(3600)}, wantExpiry: 3600},
		{name: "ended", wantGone: true},
		{name: "v3 persistent",
			connect: []func(*packets.Packet){asV311(true)}},
		{name: "expiry shortened",
			connect:    []func(*packets.Packet){withExpiry(3600)},
			disconnect: []func(*packets.Packet){setExpiry(60)}, wantExpiry: 60},
		{name: "expiry to zero",
			connect:    []func(*packets.Packet){withExpiry(3600)},
			disconnect: []func(*packets.Packet){setExpiry(0)}, wantGone: true},
		{name: "expiry elapsed",
			connect:    []func(*packets.Packet){withExpiry(3600)},
			disconnect: []func(*packets.Packet){setExpiry(1)},
			wait:       2100 * time.Millisecond, wantGone: true},
		{name: "left twice",
			connect: []func(*packets.Packet){withExpiry(3600)},
			again:   true, wantExpiry: 3600},
		{name: "will asked for",
			connect:    []func(*packets.Packet){withExpiry(3600)},
			disconnect: []func(*packets.Packet){func(p *packets.Packet) { p.ReasonCode = 0x04 }},
			wantWill:   "offline", wantExpiry: 3600},
	} {
		for _, reconnect := range []bool{false, true} {
			name := tc.name
			if reconnect {
				// A CONNECT that finds its row connected publishes no will.
				if tc.wantWill != "" {
					continue
				}
				name += "+connect"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				ctx := context.Background()
				mh := enginetest.NewMultiHarness(t, 1, nil)
				pod := mh.Pods[0]
				c := pod.Connect(t, "leaver", append([]func(*packets.Packet){withRetainedWill("leaver/state")}, tc.connect...)...)
				if _, err := mh.Pool.Exec(ctx,
					`CREATE TABLE sessions_before_end AS SELECT * FROM sessions WHERE client_id='leaver'`); err != nil {
					t.Fatalf("save row: %v", err)
				}
				c.Disconnect(t, tc.disconnect...)
				waitEnded := func() {
					t.Helper()
					deadline := time.Now().Add(5 * time.Second)
					for {
						if s := snapshotSession(t, mh, "leaver"); !s.exists || s.brokerID == nil {
							return
						}
						if time.Now().After(deadline) {
							t.Fatal("session end not recorded after DISCONNECT")
						}
						time.Sleep(10 * time.Millisecond)
					}
				}
				waitEnded()
				if tc.again {
					pod.Connect(t, "leaver", tc.connect...).Disconnect(t)
					waitEnded()
				}
				time.Sleep(tc.wait)

				if _, err := mh.Pool.Exec(ctx, `DELETE FROM sessions WHERE client_id='leaver'`); err != nil {
					t.Fatalf("drop ended row: %v", err)
				}
				if _, err := mh.Pool.Exec(ctx, `DELETE FROM retained WHERE topic='leaver/state'`); err != nil {
					t.Fatalf("drop will: %v", err)
				}
				if _, err := mh.Pool.Exec(ctx, `INSERT INTO sessions SELECT * FROM sessions_before_end`); err != nil {
					t.Fatalf("restore row: %v", err)
				}
				// Recent, so that the broker's own sweep leaves the row to the CONNECT.
				lastSeen := "now()"
				if !reconnect {
					lastSeen = "now() - interval '1 hour'"
				}
				if _, err := mh.Pool.Exec(ctx,
					`UPDATE sessions SET last_seen = `+lastSeen+` WHERE client_id='leaver'`); err != nil {
					t.Fatalf("backdate: %v", err)
				}
				if s := snapshotSession(t, mh, "leaver"); s.brokerID == nil || s.willTopic == nil {
					t.Fatalf("row not back as it was: %+v", s)
				}

				if reconnect {
					again := pod.Connect(t, "leaver", tc.connect...)
					defer again.Close()
					if again.SessionPresent == tc.wantGone {
						t.Errorf("Session Present %v, want gone: %v", again.SessionPresent, tc.wantGone)
					}
					if got := retainedPayload(t, mh, "leaver/state"); got != tc.wantWill {
						t.Errorf("retained will payload %q, want %q", got, tc.wantWill)
					}
					return
				}

				if err := pod.Engine.EndOrphanedSessionsForTest(ctx); err != nil {
					t.Fatalf("sweep: %v", err)
				}

				s := snapshotSession(t, mh, "leaver")
				if s.exists == tc.wantGone || s.brokerID != nil || s.willTopic != nil {
					t.Errorf("session after the sweep (want gone: %v): %+v", tc.wantGone, s)
				}
				if tc.wantExpiry != 0 && !near(s.expiresIn, tc.wantExpiry, 30) {
					t.Errorf("want the session to expire in ~%vs, got %v", tc.wantExpiry, deref(s.expiresIn))
				}
				if got := retainedPayload(t, mh, "leaver/state"); got != tc.wantWill {
					t.Errorf("retained will payload %q, want %q", got, tc.wantWill)
				}
			})
		}
	}
}
