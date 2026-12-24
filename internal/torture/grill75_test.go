//go:build torture

package torture

import (
	"fmt"
	"math/rand"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

// Probes for the grill of #75 against two real brokers with their janitors.
// They log what happened; the invariants that must hold whatever the
// policy (no will twice, none from a connection that is still open) are
// errors.

func se(n uint32) packets.Properties {
	return packets.Properties{SessionExpiryInterval: n, SessionExpiryIntervalFlag: true}
}

// payloads collects the payloads published under prefix, with counts.
func payloads(t *testing.T, prefix string) (count func(payload string) int, all func() map[string]int, stop func()) {
	obs, _ := Connect(t, B2, Opts{ID: uid("obs"), Clean: true})
	obs.Sub(1, prefix+"/#")
	var mu sync.Mutex
	seen := map[string]int{}
	go func() {
		for {
			pk := obs.Recv(time.Hour)
			if pk == nil {
				return
			}
			if pk.FixedHeader.Type == packets.Publish {
				mu.Lock()
				seen[string(pk.Payload)]++
				mu.Unlock()
				obs.Ack(pk)
			}
		}
	}()
	return func(p string) int { mu.Lock(); defer mu.Unlock(); return seen[p] },
		func() map[string]int {
			mu.Lock()
			defer mu.Unlock()
			out := map[string]int{}
			for k, v := range seen {
				out[k] = v
			}
			return out
		},
		obs.Disconnect
}

func will(topic, payload string, delay uint32) *packets.Packet {
	w := &packets.Packet{TopicName: topic, Payload: []byte(payload), FixedHeader: packets.FixedHeader{Qos: 1}}
	w.Properties.WillDelayInterval = delay
	return w
}

func TestGrill75Matrix(t *testing.T) {
	type shape struct {
		name     string
		v        byte
		oldProps packets.Properties
		oldClean bool
		delay    uint32
		newClean bool
		sameNode bool
	}
	var shapes []shape
	for _, same := range []bool{false, true} {
		shapes = append(shapes,
			shape{"v5 expiry 3600, delay 0; Clean Start 0", 5, se(3600), true, 0, false, same},
			shape{"v5 expiry 3600, delay 30; Clean Start 0", 5, se(3600), true, 30, false, same},
			shape{"v5 expiry 3600, delay 0; Clean Start 1", 5, se(3600), true, 0, true, same},
			shape{"v5 expiry 3600, delay 30; Clean Start 1", 5, se(3600), true, 30, true, same},
			shape{"v5 expiry 0, delay 0; Clean Start 0", 5, se(0), true, 0, false, same},
			shape{"v5 expiry 0, delay 30; Clean Start 0", 5, se(0), true, 30, false, same},
			shape{"3.1.1 CleanSession 1; CleanSession 0", 4, packets.Properties{}, true, 0, false, same},
			shape{"3.1.1 CleanSession 0; CleanSession 0", 4, packets.Properties{}, false, 0, false, same},
		)
	}
	for _, s := range shapes {
		id := uid("to")
		count, _, stop := payloads(t, id)
		c, _ := Connect(t, B1, Opts{ID: id, V: s.v, Clean: s.oldClean, Will: will(id+"/will", "old", s.delay), Props: s.oldProps})
		c.Sub(1, id+"/data")
		addr := B2
		if s.sameNode {
			addr = B1
		}
		props := s.oldProps
		if s.v == 5 {
			props = se(3600)
		}
		c2, ack := Connect(t, addr, Opts{ID: id, V: s.v, Clean: s.newClean, Props: props, Will: will(id+"/will", "new", 0)})
		time.Sleep(2500 * time.Millisecond)
		subs := q(t, `SELECT count(*)::text FROM subscriptions WHERE client_id=$1`, id)
		where := "other broker"
		if s.sameNode {
			where = "same broker"
		}
		t.Logf("| %s | %s | %d | %v | %s | closed=%v", s.name, where, count("old"), ack.SessionPresent, subs, c.Closed(0))
		if count("new") != 0 || count("old") > 1 {
			t.Errorf("%s: old will %d times, new will %d times", s.name, count("old"), count("new"))
		}
		c2.Disconnect()
		c.Kill()
		stop()
	}
}

// TestGrill75BrokerKill: broker 1 is killed with clients on it, and they
// come back on broker 2 at offsets on both sides of the reap.
func TestGrill75BrokerKill(t *testing.T) {
	const n = 40
	prefix := uid("bk")
	count, _, stop := payloads(t, prefix)
	defer stop()
	type cl struct {
		id     string
		expiry uint32
		offset time.Duration
		sp     bool
		reaped bool
	}
	cls := make([]*cl, n)
	for i := range cls {
		c := &cl{id: fmt.Sprintf("%s-%d", prefix, i), offset: time.Duration(i) * 1100 * time.Millisecond}
		if i%2 == 0 {
			c.expiry = 3600
		}
		cls[i] = c
		conn, _ := Connect(t, B1, Opts{ID: c.id, Clean: true, Props: se(c.expiry), Will: will(prefix+"/"+c.id, c.id, 0)})
		conn.Sub(1, c.id+"/data")
	}
	if out, err := exec.Command("/workspace/repo/internal/torture/brokers.sh", "kill1").CombinedOutput(); err != nil {
		t.Fatalf("kill: %v %s", err, out)
	}
	killed := time.Now()
	var wg sync.WaitGroup
	for _, c := range cls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(time.Until(killed.Add(c.offset)))
			c.reaped = q(t, `SELECT (NOT connected)::text FROM sessions WHERE client_id=$1 UNION ALL SELECT 'true' LIMIT 1`, c.id) == "true"
			conn, ack := Connect(t, B2, Opts{ID: c.id, Clean: false, Props: se(c.expiry), Will: will(prefix+"/"+c.id, "second-"+c.id, 0)})
			c.sp = ack.SessionPresent
			time.Sleep(time.Until(killed.Add(55 * time.Second)))
			conn.Disconnect()
		}()
	}
	wg.Wait()
	exec.Command("/workspace/repo/internal/torture/brokers.sh", "start1").Run()
	tally := map[string]int{}
	for _, c := range cls {
		w := count(c.id)
		key := fmt.Sprintf("expiry=%d reconnect %s the reap: wills=%d sessionPresent=%v", c.expiry,
			map[bool]string{true: "after", false: "before"}[c.reaped], w, c.sp)
		tally[key]++
		if w > 1 {
			t.Errorf("%s: will published %d times", c.id, w)
		}
		if count("second-"+c.id) != 0 {
			t.Errorf("%s: will of the new connection published", c.id)
		}
	}
	for k, v := range tally {
		t.Logf("%2d clients: %s", v, k)
	}
}

// TestGrill75Flap: two devices share a client id and take the session
// from each other for ten seconds, on both brokers. Every connection has
// its own will payload.
func TestGrill75Flap(t *testing.T) {
	id := uid("flap")
	count, all, stop := payloads(t, id)
	defer stop()
	var (
		mu      sync.Mutex
		acked   []string
		attempt int
		last    = map[int]*Client{}
	)
	deadline := time.Now().Add(10 * time.Second)
	var wg sync.WaitGroup
	for dev := 0; dev < 2; dev++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(dev)))
			for time.Now().Before(deadline) {
				mu.Lock()
				attempt++
				payload := fmt.Sprintf("conn-%d", attempt)
				mu.Unlock()
				addr := []string{B1, B2}[r.Intn(2)]
				c, ack := Connect(t, addr, Opts{ID: id, Clean: false, Props: se(3600), Will: will(id+"/will", payload, 0), NoExpect: true})
				if ack == nil || ack.FixedHeader.Type != packets.Connack {
					c.Kill()
					continue
				}
				mu.Lock()
				acked = append(acked, payload)
				last[dev] = c
				mu.Unlock()
				for !c.Closed(50*time.Millisecond) && time.Now().Before(deadline) {
				}
				time.Sleep(time.Duration(r.Intn(40)) * time.Millisecond)
			}
		}()
	}
	wg.Wait()
	time.Sleep(7 * time.Second)
	open := map[string]bool{}
	for dev, c := range last {
		if !c.Closed(0) {
			open[acked[len(acked)-1]] = true
			_ = dev
		}
	}
	stillOpen := 0
	for _, c := range last {
		if !c.Closed(0) {
			stillOpen++
		}
	}
	missing, twice := 0, 0
	for _, p := range acked {
		switch n := count(p); {
		case n > 1:
			twice++
		case n == 0:
			missing++
		}
	}
	t.Logf("attempts=%d acked=%d connections still open=%d; acked connections whose will was never published=%d, published twice=%d; distinct wills seen=%d",
		attempt, len(acked), stillOpen, missing, twice, len(all()))
	if twice != 0 {
		t.Errorf("%d wills published twice", twice)
	}
	if stillOpen > 1 {
		t.Errorf("%d connections open for one client id", stillOpen)
	}
	for _, c := range last {
		c.Kill()
	}
}

var uidN int64

func uid(p string) string {
	uidN++
	return fmt.Sprintf("%s-%d-%d", p, time.Now().UnixNano()%1e9, uidN)
}

// TestGrill75CleanLeave: a client sends DISCONNECT on broker 1 and then
// connects again. How often does the CONNECT find the row still connected
// and publish the will the DISCONNECT discarded? "racing" sends the CONNECT
// on a connection opened beforehand, right behind the DISCONNECT;
// "reconnect" closes the socket and dials, as a client library does.
func TestGrill75CleanLeave(t *testing.T) {
	const rounds = 1500
	prefix := uid("cl")
	count, _, stop := payloads(t, prefix)
	defer stop()
	for _, racing := range []bool{true, false} {
		for _, sameBroker := range []bool{false, true} {
			for _, expiry := range []uint32{3600, 0} {
				var ids []string
				for i := 0; i < rounds; i++ {
					id := fmt.Sprintf("%s-%v-%v-%d-%d", prefix, racing, sameBroker, expiry, i)
					ids = append(ids, id)
					c, _ := Connect(t, B1, Opts{ID: id, Clean: true, Props: se(expiry), Will: will(prefix+"/"+id, id, 0)})
					addr := B2
					if sameBroker {
						addr = B1
					}
					bye := &packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Disconnect}}
					var c2 *Client
					if racing {
						c2 = wrap(t, rawDial(t, addr), 5)
						pk := &packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Connect}, ProtocolVersion: 5}
						pk.Connect.ProtocolName = []byte("MQTT")
						pk.Connect.ClientIdentifier = id
						pk.Properties = se(expiry)
						c.Send(bye)
						c2.Send(pk)
						if ack := c2.Recv(5 * time.Second); ack == nil {
							t.Fatalf("%s: no CONNACK", id)
						}
						c.Kill()
					} else {
						c.Send(bye)
						c.Kill()
						c2, _ = Connect(t, addr, Opts{ID: id, Props: se(expiry)})
					}
					c2.Disconnect()
				}
				time.Sleep(time.Second)
				published := 0
				for _, id := range ids {
					published += count(id)
				}
				t.Logf("racing=%v same broker=%v expiry=%d: discarded will published in %d of %d rounds", racing, sameBroker, expiry, published, rounds)
			}
		}
	}
}
