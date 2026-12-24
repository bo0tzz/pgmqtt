//go:build torture

package torture

import (
	"bytes"
	"fmt"
	"os/exec"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

// Probes for #60 against two real brokers, each with its janitor running.
// Clients reconnect at offsets spread around the moment their session
// expires or their will falls due, so CONNECT and the janitor meet on the
// same row.

func se(n uint32) packets.Properties {
	return packets.Properties{SessionExpiryInterval: n, SessionExpiryIntervalFlag: true}
}

// collect reads PUBLISHes on c until it is closed and counts them by topic.
func collect(c *Client) (count func(topic string) int) {
	var mu sync.Mutex
	seen := map[string]int{}
	go func() {
		for {
			pk := c.Recv(time.Hour)
			if pk == nil {
				return
			}
			if pk.FixedHeader.Type == packets.Publish {
				mu.Lock()
				seen[pk.TopicName]++
				mu.Unlock()
				c.Ack(pk)
			}
		}
	}()
	return func(topic string) int {
		mu.Lock()
		defer mu.Unlock()
		return seen[topic]
	}
}

// TestGrill60ExpiryAndWill: Session Expiry 1 s, Will Delay 30 s, so the will
// falls due when the session expires. The client is killed and reconnects
// with Clean Start 0 between 0.6 and 1.6 s later. Whatever the timing:
//
//   - Session Present 0 if and only if the will was published;
//   - the will is published at most once;
//   - a reconnect clearly after the expiry gets Session Present 0, one
//     clearly before gets 1;
//   - a new session has none of the old one's subscriptions.
func TestGrill60ExpiryAndWill(t *testing.T) {
	const n = 60
	base := uid("g60")
	obs, _ := Connect(t, B2, Opts{ID: uid("obs"), Clean: true})
	obs.Sub(1, base+"/will/#")
	count := collect(obs)

	var wg sync.WaitGroup
	var mu sync.Mutex
	late, lateResumed, earlyLost, mismatch, dup, leaked := 0, 0, 0, 0, 0, 0
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := uid("c")
			topic := base + "/will/" + id
			w := &packets.Packet{TopicName: topic, Payload: []byte("dead"), FixedHeader: packets.FixedHeader{Qos: 1}}
			w.Properties.WillDelayInterval = 30
			addr, other := B1, B2
			if i%2 == 1 {
				addr, other = B2, B1
			}
			c, _ := Connect(t, addr, Opts{ID: id, Clean: true, Will: w, Props: se(1)})
			c.Sub(1, base+"/data/"+id)
			// A round trip, so the broker has processed everything before the kill.
			c.Pub(base+"/sync/"+id, []byte("x"), 1, false)
			c.RecvType(packets.Puback, 2*time.Second)
			c.Kill()
			killed := time.Now()
			wait := 600*time.Millisecond + time.Duration(i)*1000*time.Millisecond/n
			time.Sleep(wait)
			if i%3 == 0 {
				other = addr
			}
			c2, ack := Connect(t, other, Opts{ID: id, Clean: false, Props: se(1)})
			after := time.Since(killed)
			time.Sleep(1500 * time.Millisecond) // let a will that is on its way arrive
			wills := count(topic)
			subs := q(t, `SELECT count(*)::text FROM subscriptions WHERE client_id=$1`, id)
			c2.Disconnect()

			mu.Lock()
			defer mu.Unlock()
			if wills > 1 {
				dup++
				t.Errorf("%s: will published %d times", id, wills)
			}
			if ack.SessionPresent == (wills == 1) {
				mismatch++
				t.Errorf("%s: reconnect after %v: sessionPresent=%v but will published %d times", id, after.Round(time.Millisecond), ack.SessionPresent, wills)
			}
			if !ack.SessionPresent && subs != "0" {
				leaked++
				t.Errorf("%s: new session has %s subscriptions of the old one", id, subs)
			}
			// 150 ms of slack either side for the time between the kill and
			// the broker recording it, and for CONNECT's own latency.
			if wait > 1150*time.Millisecond {
				late++
				if ack.SessionPresent {
					lateResumed++
					t.Errorf("%s: session resumed %v after a 1 s expiry", id, after.Round(time.Millisecond))
				}
			}
			if after < 850*time.Millisecond && !ack.SessionPresent {
				earlyLost++
				t.Errorf("%s: session gone %v after the kill, expiry is 1 s", id, after.Round(time.Millisecond))
			}
		}()
		time.Sleep(15 * time.Millisecond)
	}
	wg.Wait()
	t.Logf("%d clients: %d reconnected clearly late, %d of those resumed; early sessions lost %d; present/will mismatches %d; duplicate wills %d; leaked subscriptions %d",
		n, late, lateResumed, earlyLost, mismatch, dup, leaked)
}

// TestGrill60DueWill: Will Delay 1 s, session lasts an hour. Reconnects
// between 0.6 and 1.6 s after the kill. The will is published at most once,
// always when the reconnect is clearly after the delay, never when it is
// clearly before, and the session is always resumed.
func TestGrill60DueWill(t *testing.T) {
	const n = 60
	base := uid("g60d")
	obs, _ := Connect(t, B1, Opts{ID: uid("obs"), Clean: true})
	obs.Sub(1, base+"/will/#")
	count := collect(obs)

	var wg sync.WaitGroup
	var mu sync.Mutex
	lateLost, earlyFired, dup, notResumed, late := 0, 0, 0, 0, 0
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := uid("c")
			topic := base + "/will/" + id
			w := &packets.Packet{TopicName: topic, Payload: []byte("dead"), FixedHeader: packets.FixedHeader{Qos: 1}}
			w.Properties.WillDelayInterval = 1
			addr, other := B1, B2
			if i%2 == 1 {
				addr, other = B2, B1
			}
			c, _ := Connect(t, addr, Opts{ID: id, Clean: true, Will: w, Props: se(3600)})
			c.Pub(base+"/sync/"+id, []byte("x"), 1, false)
			c.RecvType(packets.Puback, 2*time.Second)
			c.Kill()
			killed := time.Now()
			wait := 600*time.Millisecond + time.Duration(i)*1000*time.Millisecond/n
			time.Sleep(wait)
			c2, ack := Connect(t, other, Opts{ID: id, Clean: false, Props: se(3600)})
			after := time.Since(killed)
			time.Sleep(1500 * time.Millisecond)
			wills := count(topic)
			c2.Disconnect()

			mu.Lock()
			defer mu.Unlock()
			if !ack.SessionPresent {
				notResumed++
				t.Errorf("%s: session not resumed", id)
			}
			if wills > 1 {
				dup++
				t.Errorf("%s: will published %d times", id, wills)
			}
			if wait > 1150*time.Millisecond {
				late++
				if wills == 0 {
					lateLost++
					t.Errorf("%s: reconnect %v after the kill cancelled a will that was due after 1 s", id, after.Round(time.Millisecond))
				}
			}
			if after < 850*time.Millisecond && wills != 0 {
				earlyFired++
				t.Errorf("%s: will published although the client was back after %v", id, after.Round(time.Millisecond))
			}
		}()
		time.Sleep(15 * time.Millisecond)
	}
	wg.Wait()
	t.Logf("%d clients: %d reconnected clearly late, %d of those lost their will; fired early %d; duplicates %d; not resumed %d",
		n, late, lateLost, earlyFired, dup, notResumed)
}

// TestGrill60NoJanitor: with every janitor stalled, nothing sweeps. Run it
// against brokers started with PGMQTT_JANITOR_INTERVAL_MS=3600000.
func TestGrill60NoJanitor(t *testing.T) {
	id := uid("nj")
	topic := id + "/will"
	obs, _ := Connect(t, B2, Opts{ID: uid("obs"), Clean: true})
	obs.Sub(1, topic)
	w := &packets.Packet{TopicName: topic, Payload: []byte("dead"), FixedHeader: packets.FixedHeader{Qos: 1}}
	w.Properties.WillDelayInterval = 30
	c, _ := Connect(t, B1, Opts{ID: id, Clean: true, Will: w, Props: se(2)})
	c.Sub(1, id+"/data")
	c.Pub(id+"/sync", []byte("x"), 1, false)
	c.RecvType(packets.Puback, 2*time.Second)
	c.Kill()
	time.Sleep(6 * time.Second)
	if got := obs.RecvType(packets.Publish, 100*time.Millisecond); got != nil {
		t.Fatalf("a janitor is running: the will arrived before the reconnect")
	}
	c2, ack := Connect(t, B2, Opts{ID: id, Clean: false, Props: se(2)})
	defer c2.Disconnect()
	if ack.SessionPresent {
		t.Errorf("session resumed 6 s after a 2 s expiry")
	}
	if got := obs.RecvType(packets.Publish, 2*time.Second); got == nil {
		t.Errorf("will not published")
	}
}

// TestGrill60Takeover logs what a second connection with the same client id
// does to a connection that is still open: is the old connection's will
// published, and is a session that was to end with that connection resumed?
// It asserts nothing; it records today's behaviour for the note.
func TestGrill60Takeover(t *testing.T) {
	type shape struct {
		name      string
		v         byte
		oldProps  packets.Properties
		oldClean  bool
		delay     uint32
		newClean  bool
		sameNode  bool
	}
	shapes := []shape{
		{"v5 expiry 3600, will delay 0, Clean Start 0", 5, se(3600), true, 0, false, false},
		{"v5 expiry 3600, will delay 0, Clean Start 0, same broker", 5, se(3600), true, 0, false, true},
		{"v5 expiry 3600, will delay 30, Clean Start 0", 5, se(3600), true, 30, false, false},
		{"v5 expiry 3600, will delay 30, Clean Start 1", 5, se(3600), true, 30, true, false},
		{"v5 expiry 0, will delay 0, Clean Start 0", 5, se(0), true, 0, false, false},
		{"v5 expiry 0, will delay 0, Clean Start 0, same broker", 5, se(0), true, 0, false, true},
		{"v3.1.1 CleanSession 1 taken over with CleanSession 0", 4, packets.Properties{}, true, 0, false, false},
		{"v3.1.1 CleanSession 0 taken over with CleanSession 0", 4, packets.Properties{}, false, 0, false, false},
	}
	for _, s := range shapes {
		id := uid("to")
		topic := id + "/will"
		obs, _ := Connect(t, B2, Opts{ID: uid("obs"), Clean: true})
		obs.Sub(1, topic)
		w := &packets.Packet{TopicName: topic, Payload: []byte("dead"), FixedHeader: packets.FixedHeader{Qos: 1}}
		w.Properties.WillDelayInterval = s.delay
		c, _ := Connect(t, B1, Opts{ID: id, V: s.v, Clean: s.oldClean, Will: w, Props: s.oldProps})
		c.Sub(1, id+"/data")
		addr := B2
		if s.sameNode {
			addr = B1
		}
		c2, ack := Connect(t, addr, Opts{ID: id, V: s.v, Clean: s.newClean, Props: s.oldProps})
		will := obs.RecvType(packets.Publish, 2500*time.Millisecond) != nil
		subs := q(t, `SELECT count(*)::text FROM subscriptions WHERE client_id=$1`, id)
		t.Logf("%-58s will published=%-5v sessionPresent=%-5v old subscriptions kept=%s", s.name+":", will, ack.SessionPresent, subs)
		c2.Disconnect()
		c.Kill()
		obs.Disconnect()
	}
}

// TestGrill60ConnectCost logs the median time from CONNECT to CONNACK for
// the common reconnects: a new client id, and resuming a session.
func TestGrill60ConnectCost(t *testing.T) {
	median := func(f func(i int) time.Duration) time.Duration {
		const n = 400
		d := make([]time.Duration, n)
		for i := range d {
			d[i] = f(i)
		}
		sort.Slice(d, func(a, b int) bool { return d[a] < d[b] })
		return d[n/2]
	}
	base := uid("cost")
	fresh := median(func(i int) time.Duration {
		start := time.Now()
		c, _ := Connect(t, B1, Opts{ID: fmt.Sprintf("%s-f-%d", base, i), Clean: true, Props: se(60)})
		el := time.Since(start)
		c.Disconnect()
		return el
	})
	id := base + "-r"
	c, _ := Connect(t, B1, Opts{ID: id, Clean: true, Props: se(3600)})
	c.Sub(1, id+"/#")
	c.Disconnect()
	time.Sleep(200 * time.Millisecond)
	resume := median(func(i int) time.Duration {
		start := time.Now()
		c, ack := Connect(t, B1, Opts{ID: id, Clean: false, Props: se(3600)})
		el := time.Since(start)
		if !ack.SessionPresent {
			t.Errorf("not resumed")
		}
		c.Disconnect()
		// The disconnect has to be recorded, or the next CONNECT is a takeover.
		for q(t, `SELECT connected::text FROM sessions WHERE client_id=$1`, id) != "false" {
			time.Sleep(time.Millisecond)
		}
		return el
	})
	t.Logf("median CONNECT to CONNACK: new client %v, resume %v", fresh.Round(10*time.Microsecond), resume.Round(10*time.Microsecond))
}

// TestGrill60Failover: the invariants of TestGrill60ExpiryAndWill across a
// clean Postgres failover (fast shutdown of the primary, standby promoted).
// Sessions have a 2 s expiry and a will that falls due with it. The clients
// are killed, Postgres fails over at once, and the clients come back between
// 1 and 5 s after the kill, retrying while there is no primary.
//
// Needs the standby from pgha.sh rebuild and brokers on the two-host URL.
func TestGrill60Failover(t *testing.T) {
	const n = 40
	base := uid("g60f")
	type cl struct {
		id, topic string
		c         *Client
	}
	var cls []cl
	for i := 0; i < n; i++ {
		id := uid("c")
		topic := base + "/will/" + id
		w := &packets.Packet{TopicName: topic, Payload: []byte("dead"), FixedHeader: packets.FixedHeader{Qos: 1}}
		w.Properties.WillDelayInterval = 30
		addr := B1
		if i%2 == 1 {
			addr = B2
		}
		c, _ := Connect(t, addr, Opts{ID: id, Clean: true, Will: w, Props: se(2)})
		c.Sub(1, base+"/data/"+id)
		c.Pub(base+"/sync/"+id, []byte("x"), 1, false)
		c.RecvType(packets.Puback, 2*time.Second)
		cls = append(cls, cl{id, topic, c})
	}
	for _, x := range cls {
		x.c.Kill()
	}
	killed := time.Now()
	time.Sleep(300 * time.Millisecond) // the disconnects are recorded and replicated
	out, err := exec.Command("/workspace/tmp/pgha.sh", "failover", "fast").CombinedOutput()
	t.Logf("failover after %v: %s (%v)", time.Since(killed).Round(time.Millisecond), bytes.TrimSpace(out), err)

	type res struct {
		id, topic string
		after     time.Duration
		present   bool
	}
	results := make(chan res, n)
	for i, x := range cls {
		go func() {
			time.Sleep(time.Until(killed.Add(1*time.Second + time.Duration(i)*4*time.Second/n)))
			for {
				addr := B2
				if i%2 == 1 {
					addr = B1
				}
				c2, ack := Connect(t, addr, Opts{ID: x.id, Clean: false, Props: se(3600), NoExpect: true})
				if ack != nil && ack.FixedHeader.Type == packets.Connack {
					results <- res{x.id, x.topic, time.Since(killed), ack.SessionPresent}
					_ = c2
					return
				}
				c2.Kill()
				time.Sleep(100 * time.Millisecond)
			}
		}()
	}
	var rs []res
	for range cls {
		select {
		case r := <-results:
			rs = append(rs, r)
		case <-time.After(60 * time.Second):
			t.Fatalf("only %d of %d clients got back in", len(rs), n)
		}
	}
	// Any will on its way is committed by now; read what was published from
	// the table, since an observer's connection would not survive either.
	time.Sleep(2 * time.Second)
	resumed, lateResumed, mismatch, dup := 0, 0, 0, 0
	for _, r := range rs {
		wills := q(t, `SELECT count(*)::text FROM messages WHERE topic=$1`, r.topic)
		if r.present {
			resumed++
		}
		if wills != "0" && wills != "1" {
			dup++
			t.Errorf("%s: will published %s times", r.id, wills)
		}
		if r.present == (wills == "1") {
			mismatch++
			t.Errorf("%s: back after %v: sessionPresent=%v, will published %s times", r.id, r.after.Round(time.Millisecond), r.present, wills)
		}
		if r.after > 2500*time.Millisecond && r.present {
			lateResumed++
			t.Errorf("%s: session resumed %v after the kill, expiry 2 s", r.id, r.after.Round(time.Millisecond))
		}
	}
	sort.Slice(rs, func(a, b int) bool { return rs[a].after < rs[b].after })
	t.Logf("%d clients back between %v and %v after the kill: %d resumed, %d resumed late, %d present/will mismatches, %d duplicate wills",
		n, rs[0].after.Round(time.Millisecond), rs[n-1].after.Round(time.Millisecond), resumed, lateResumed, mismatch, dup)
}
