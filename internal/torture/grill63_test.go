//go:build torture

package torture

import (
	"fmt"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

func envInt(k string, d int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return d
}

type stormRound struct {
	id      string
	wtopic  string
	watcher *Client
	clients []*Client
	acks    int
	spread  bool
}

func (r *stormRound) alive() (n int, last *Client) {
	for _, c := range r.clients {
		if !c.Closed(0) {
			n++
			last = c
		}
	}
	return
}

// Simultaneous first CONNECTs for a client id that has no session row.
// G63_SPREAD=1 puts every other connection on the second broker.
// Reports, per round: CONNACKs received, connections alive at 2 s, 8 s and
// (G63_LONG=1) 26 s, wills seen while one client is still connected, whether
// the survivor can receive a QoS 1 message, and wills after it is killed.
func TestG63FirstConnectStorm(t *testing.T) {
	rounds := envInt("G63_ROUNDS", 15)
	n := envInt("G63_N", 12)
	spread := os.Getenv("G63_SPREAD") == "1"
	clean := os.Getenv("G63_CLEAN") == "1"
	var rs []*stormRound
	for round := 0; round < rounds; round++ {
		r := &stormRound{id: uid("g63"), spread: spread}
		r.wtopic = "g63will/" + r.id
		r.watcher, _ = Connect(t, B2, Opts{ID: uid("w"), Clean: true})
		r.watcher.Sub(1, r.wtopic)
		r.clients = make([]*Client, n)
		start := make(chan struct{})
		var wg sync.WaitGroup
		var mu sync.Mutex
		for i := range r.clients {
			addr := B1
			if spread && i%2 == 1 {
				addr = B2
			}
			c := wrap(t, rawDial(t, addr), 4)
			r.clients[i] = c
			wg.Add(1)
			go func(i int, c *Client) {
				defer wg.Done()
				pk := &packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Connect}, ProtocolVersion: 4}
				pk.Connect.ProtocolName = []byte("MQTT")
				pk.Connect.ClientIdentifier = r.id
				pk.Connect.Clean = clean
				pk.Connect.Keepalive = 120
				pk.Connect.WillFlag = true
				pk.Connect.WillTopic = r.wtopic
				pk.Connect.WillPayload = []byte(fmt.Sprint(i))
				pk.Connect.WillQos = 1
				<-start
				c.Send(pk)
				if ack := c.Recv(5 * time.Second); ack != nil && ack.FixedHeader.Type == packets.Connack && ack.ReasonCode == 0 {
					mu.Lock()
					r.acks++
					mu.Unlock()
				}
			}(i, c)
		}
		close(start)
		wg.Wait()
		rs = append(rs, r)
	}
	bad := 0
	totalAcks := 0
	report := func(at string) {
		for i, r := range rs {
			a, _ := r.alive()
			wills := 0
			for r.watcher.Recv(20*time.Millisecond) != nil {
				wills++
			}
			if a != 1 || wills != 0 {
				bad++
				t.Logf("%s round %d: alive=%d wills-while-connected=%d row=%s", at, i, a, wills,
					q(t, `select 'connected='||connected||' broker='||coalesce(broker_id::text,'null') from sessions where client_id=$1`, r.id))
			}
		}
	}
	time.Sleep(2 * time.Second)
	for _, r := range rs {
		totalAcks += r.acks
	}
	t.Logf("CONNACKs: %d of %d", totalAcks, rounds*n)
	report("2s")
	time.Sleep(6 * time.Second)
	report("8s")
	if os.Getenv("G63_LONG") == "1" {
		time.Sleep(18 * time.Second)
		report("26s")
	}
	// survivors must own their session: a QoS 1 message has to reach them
	pub, _ := Connect(t, B2, Opts{ID: uid("p"), Clean: true})
	deaf, wrongWills := 0, 0
	for i, r := range rs {
		a, s := r.alive()
		if a != 1 {
			continue
		}
		topic := "g63msg/" + r.id
		if s.Sub(1, topic) == nil {
			deaf++
			t.Logf("round %d: survivor got no SUBACK", i)
			continue
		}
		pub.Pub(topic, []byte("x"), 1, false)
		if s.RecvType(packets.Publish, 3*time.Second) == nil {
			deaf++
			t.Logf("round %d: survivor did not receive a QoS 1 message (closed=%v)", i, s.Closed(0))
		}
		s.Kill()
	}
	time.Sleep(3 * time.Second)
	for i, r := range rs {
		got := 0
		for {
			pk := r.watcher.Recv(100 * time.Millisecond)
			if pk == nil {
				break
			}
			if pk.FixedHeader.Type == packets.Publish {
				got++
			}
		}
		if got != 1 {
			wrongWills++
			t.Logf("round %d: wills after the survivor was killed = %d", i, got)
		}
		r.watcher.Kill()
	}
	t.Logf("RESULT rounds=%d n=%d spread=%v clean=%v: CONNACKs %d/%d, bad-observations=%d, deaf-survivors=%d, rounds-with-will-count!=1: %d",
		rounds, n, spread, clean, totalAcks, rounds*n, bad, deaf, wrongWills)
}

// 3.1.1 SUBSCRIBE: what comes back for $share filters and malformed filters,
// and whether a publish to the literal topic "$share/g/t" is routed.
func TestG63V3Subscribe(t *testing.T) {
	for _, v := range []byte{4, 5} {
		for _, f := range []string{"$share/g/t", "$share/g", "$share//t", "$share/+/t", "a/#/b", "a+/b", "$SYS/#"} {
			c, _ := Connect(t, B1, Opts{ID: uid("g63s"), V: v, Clean: true})
			ack := c.Sub(1, f, "ok/"+c.t.Name())
			closed := c.Closed(300 * time.Millisecond)
			codes := "<none>"
			if ack != nil {
				codes = fmt.Sprintf("%#x", ack.ReasonCodes)
			}
			t.Logf("v%d SUBSCRIBE [%q, ok]: SUBACK codes=%s closed=%v", v, f, codes, closed)
			c.Kill()
		}
	}
	p, _ := Connect(t, B1, Opts{ID: uid("g63p"), V: 4, Clean: true})
	p.Pub("$share/g/t", []byte("x"), 1, false)
	t.Logf("3.1.1 PUBLISH to literal topic $share/g/t: %s closed=%v", desc(p.Recv(2*time.Second)), p.Closed(200*time.Millisecond))
}
