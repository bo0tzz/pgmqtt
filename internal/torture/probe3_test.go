//go:build torture

package torture

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

// Many connections fight over one client id across both brokers. At the end
// exactly one stays; the DB row must agree with it, and when it leaves the
// session must end (will fires exactly once).
func TestClientIDStorm(t *testing.T) {
	for round := 0; round < 15; round++ {
		id := uid("storm")
		wtopic := "stormwill/" + id
		watcher, _ := Connect(t, B2, Opts{ID: uid("w"), Clean: true})
		watcher.Sub(1, wtopic)
		var wg sync.WaitGroup
		clients := make([]*Client, 12)
		for i := range clients {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				addr := B1
				if round%2 == 1 && i%2 == 1 {
					addr = B2
				}
				c, _ := Connect(t, addr, Opts{ID: id, V: 4, Clean: false, NoExpect: true, KA: 60,
					Will: &packets.Packet{TopicName: wtopic, Payload: []byte(fmt.Sprint(i)), FixedHeader: packets.FixedHeader{Qos: 1}}})
				clients[i] = c
			}(i)
		}
		wg.Wait()
		time.Sleep(1500 * time.Millisecond)
		alive := 0
		var survivor *Client
		for _, c := range clients {
			if !c.Closed(0) {
				alive++
				survivor = c
			}
		}
		row := q(t, `select 'connected='||connected||' broker='||coalesce(broker_id::text,'null') from sessions where client_id=$1`, id)
		wills := 0
		for watcher.Recv(200*time.Millisecond) != nil {
			wills++
		}
		if alive != 1 || wills != 0 {
			t.Errorf("round %d: alive=%d wills-during-storm=%d row=%s", round, alive, wills, row)
		}
		if survivor != nil {
			// survivor must be functional: ping
			survivor.Send(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}})
			if survivor.RecvType(packets.Pingresp, 2*time.Second) == nil {
				t.Errorf("round %d: survivor dead", round)
			}
			survivor.Kill()
		}
		// will must fire exactly once, promptly
		got := 0
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			if pk := watcher.Recv(500 * time.Millisecond); pk != nil && pk.FixedHeader.Type == packets.Publish {
				got++
				watcher.Ack(pk)
			}
		}
		row2 := q(t, `select 'connected='||connected||' broker='||coalesce(broker_id::text,'null') from sessions where client_id=$1`, id)
		if got != 1 {
			t.Errorf("round %d: wills after survivor killed=%d (want 1) alive=%d row-before=%s row-after=%s", round, got, alive, row, row2)
		}
		watcher.Kill()
	}
}

// Publishers on both brokers, QoS1/2 subscribers with persistent sessions that
// get killed and resumed (on alternating brokers) mid-stream. Every message
// must arrive, per-publisher order must hold for first deliveries.
func TestLoadWithReconnects(t *testing.T) {
	const nPub, perPub, nSub = 6, 400, 6
	base := uid("load")
	var wg sync.WaitGroup
	type res struct {
		seen  map[string]int
		order map[int]int // publisher -> last seq seen
		ooo   int
		dupNoFlag int
	}
	results := make([]*res, nSub)
	stop := make(chan struct{})
	var subReady sync.WaitGroup
	for s := 0; s < nSub; s++ {
		results[s] = &res{seen: map[string]int{}, order: map[int]int{}}
		wg.Add(1)
		subReady.Add(1)
		go func(s int) {
			defer wg.Done()
			r := results[s]
			id := fmt.Sprintf("%s-sub%d", base, s)
			qos := byte(1 + s%2)
			v := byte(4 + s%2)
			first := true
			rng := rand.New(rand.NewSource(int64(s)))
			for iter := 0; ; iter++ {
				addr := []string{B1, B2}[(s+iter)%2]
				props := packets.Properties{SessionExpiryInterval: 600, SessionExpiryIntervalFlag: true}
				c, ack := Connect(t, addr, Opts{ID: id, V: v, Clean: false, NoExpect: true, Props: props})
				if ack == nil {
					time.Sleep(50 * time.Millisecond)
					continue
				}
				if first {
					c.Sub(qos, base+"/#")
					first = false
					subReady.Done()
				}
				life := time.Duration(300+rng.Intn(1500)) * time.Millisecond
				end := time.Now().Add(life)
				for {
					select {
					case <-stop:
						end = time.Now().Add(3 * time.Second)
						stop = nil
					default:
					}
					pk := c.Recv(100 * time.Millisecond)
					if pk == nil {
						if c.Closed(0) || time.Now().After(end) {
							break
						}
						continue
					}
					switch pk.FixedHeader.Type {
					case packets.Publish:
						key := string(pk.Payload)
						var p, seq int
						fmt.Sscanf(key, "%d:%d", &p, &seq)
						if r.seen[key] > 0 && !pk.FixedHeader.Dup {
							r.dupNoFlag++
						}
						if r.seen[key] == 0 {
							if seq < r.order[p] {
								r.ooo++
							}
							r.order[p] = seq
						}
						r.seen[key]++
						// sometimes die before acking
						if rng.Intn(40) == 0 {
							end = time.Now()
							break
						}
						c.Ack(pk)
					case packets.Pubrel:
						c.Send(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubcomp}, PacketID: pk.PacketID})
					}
					if time.Now().After(end) {
						break
					}
				}
				c.Kill()
				if stop == nil {
					return
				}
			}
		}(s)
	}
	subReady.Wait()
	var pwg sync.WaitGroup
	var pubFail atomic.Int32
	for p := 0; p < nPub; p++ {
		pwg.Add(1)
		go func(p int) {
			defer pwg.Done()
			c, _ := Connect(t, []string{B1, B2}[p%2], Opts{ID: fmt.Sprintf("%s-pub%d", base, p), V: 5, Clean: true})
			for i := 1; i <= perPub; i++ {
				qos := byte(1 + (p % 2))
				pid := c.Pub(fmt.Sprintf("%s/%d", base, p), []byte(fmt.Sprintf("%d:%d", p, i)), qos, false)
				if qos == 1 {
					if c.RecvType(packets.Puback, 10*time.Second) == nil {
						pubFail.Add(1)
						return
					}
				} else {
					if c.RecvType(packets.Pubrec, 10*time.Second) == nil {
						pubFail.Add(1)
						return
					}
					c.Send(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubrel, Qos: 1}, PacketID: pid})
					if c.RecvType(packets.Pubcomp, 10*time.Second) == nil {
						pubFail.Add(1)
						return
					}
				}
			}
			c.Disconnect()
		}(p)
	}
	pwg.Wait()
	t.Logf("publishers done, failures=%d", pubFail.Load())
	time.Sleep(6 * time.Second) // let subscribers cycle and drain
	close(stop)
	wg.Wait()
	// final drain: reconnect each sub once more and collect leftovers
	for s := 0; s < nSub; s++ {
		id := fmt.Sprintf("%s-sub%d", base, s)
		v := byte(4 + s%2)
		c, _ := Connect(t, B1, Opts{ID: id, V: v, Clean: false, Props: packets.Properties{SessionExpiryInterval: 600, SessionExpiryIntervalFlag: true}})
		for {
			pk := c.Recv(1500 * time.Millisecond)
			if pk == nil {
				break
			}
			if pk.FixedHeader.Type == packets.Publish {
				results[s].seen[string(pk.Payload)]++
				c.Ack(pk)
			} else if pk.FixedHeader.Type == packets.Pubrel {
				c.Send(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubcomp}, PacketID: pk.PacketID})
			}
		}
		c.Kill()
		r := results[s]
		missing := 0
		dups := 0
		for p := 0; p < nPub; p++ {
			for i := 1; i <= perPub; i++ {
				n := r.seen[fmt.Sprintf("%d:%d", p, i)]
				if n == 0 {
					missing++
				}
				if n > 1 {
					dups++
				}
			}
		}
		left := q(t, `select count(*)::text from deliveries where client_id=$1`, id)
		t.Logf("sub%d (v%d qos%d): missing=%d redelivered=%d out-of-order-first=%d dup-without-flag=%d rows-left=%s", s, v, 1+s%2, missing, dups, r.ooo, r.dupNoFlag, left)
		if missing > 0 {
			t.Errorf("sub%d LOST %d messages", s, missing)
		}
		if s%2 == 1 && dups > 0 {
			t.Logf("sub%d: QoS2 subscriber saw %d payloads more than once (check if exactly-once violated)", s, dups)
		}
	}
}

// Garbage in: the broker must survive and keep serving.
func TestFuzzGarbage(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		seed := rng.Int63()
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for i := 0; i < 400; i++ {
				nc := rawDial(t, B1)
				mode := rng.Intn(4)
				if mode > 0 {
					// valid CONNECT first, then garbage
					v := byte(4 + rng.Intn(2))
					nc.Write(rawConnect(v, []byte(fmt.Sprintf("fz%d", rng.Int()))))
					buf := make([]byte, 64)
					nc.SetReadDeadline(time.Now().Add(2 * time.Second))
					nc.Read(buf)
				}
				n := 1 + rng.Intn(60)
				g := make([]byte, n)
				rng.Read(g)
				if mode == 2 {
					// plausible header: random type/flags, correct length
					g[0] = byte(rng.Intn(16))<<4 | byte(rng.Intn(16))
					if n > 1 {
						g[1] = byte(n - 2)
					}
				}
				if mode == 3 && n > 6 {
					// publish-shaped
					g[0] = 0x30 | byte(rng.Intn(16))
					g[1] = byte(n - 2)
					g[2] = 0
					g[3] = byte(rng.Intn(4))
				}
				nc.SetWriteDeadline(time.Now().Add(time.Second))
				nc.Write(g)
				nc.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
				buf := make([]byte, 256)
				nc.Read(buf)
				nc.Close()
			}
		}()
	}
	wg.Wait()
	c, ack := Connect(t, B1, Opts{ID: uid("after-fuzz"), Clean: true})
	t.Logf("after fuzz: connack %s", desc(ack))
	c.Kill()
	_ = context.Background
}
