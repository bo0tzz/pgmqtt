//go:build torture

package torture

import (
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

type g58cfg struct {
	name    string
	target  string // broker the new connection goes to (old is on B1)
	oldAcks bool
	v       byte
	rm      uint16 // v5 Receive Maximum, 0 = unset
	qos     byte
}

type g58res struct {
	stranded, missing, nonDupDisorder, seqDisorder, dupOnNew, total, dupFlag int
	detail                                                                  string
}

func g58round(t *testing.T, c g58cfg) g58res {
	var r g58res
	base := uid("g58")
	id := base + "-sub"
	opts := Opts{ID: id, V: c.v, Clean: false, KA: 600}
	if c.v == 5 {
		opts.Props = packets.Properties{SessionExpiryInterval: 3600, SessionExpiryIntervalFlag: true}
		if c.rm > 0 {
			opts.Props.ReceiveMaximum = c.rm
		}
	}
	old, _ := Connect(t, B1, opts)
	old.Sub(c.qos, base+"/#")
	stop := make(chan struct{})
	done := make(chan int)
	go func() {
		p, _ := Connect(t, B2, Opts{ID: base + "-pub", Clean: true})
		n := 0
		for {
			select {
			case <-stop:
				done <- n
				p.Kill()
				return
			default:
			}
			n++
			p.Pub(base+"/t", []byte(fmt.Sprint(n)), 1, false)
			p.RecvType(packets.Puback, 5*time.Second)
		}
	}()
	var mu sync.Mutex
	oldAcked := map[int]bool{}
	var oldStop atomic.Bool
	go func() {
		for !oldStop.Load() {
			pk := old.Recv(1 * time.Second)
			if pk == nil {
				if old.Closed(0) {
					return
				}
				continue
			}
			if pk.FixedHeader.Type == packets.Publish && c.oldAcks {
				n, _ := strconv.Atoi(string(pk.Payload))
				mu.Lock()
				oldAcked[n] = true
				mu.Unlock()
				old.Ack(pk)
			}
			if pk.FixedHeader.Type == packets.Pubrel {
				old.Send(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubcomp}, PacketID: pk.PacketID})
			}
		}
	}()
	time.Sleep(300 * time.Millisecond)
	nu, _ := Connect(t, c.target, opts)
	type rec struct {
		n   int
		dup bool
		pid uint16
	}
	var seq []rec
	handle := func(pk *packets.Packet) {
		switch pk.FixedHeader.Type {
		case packets.Publish:
			n, _ := strconv.Atoi(string(pk.Payload))
			seq = append(seq, rec{n, pk.FixedHeader.Dup, pk.PacketID})
			nu.Ack(pk)
		case packets.Pubrel:
			nu.Send(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubcomp}, PacketID: pk.PacketID})
		}
	}
	deadline := time.Now().Add(700 * time.Millisecond)
	for time.Now().Before(deadline) {
		if pk := nu.Recv(100 * time.Millisecond); pk != nil {
			handle(pk)
		}
	}
	close(stop)
	r.total = <-done
	idle := 3 * time.Second
	if s := os.Getenv("G58_IDLE_MS"); s != "" {
		ms, _ := strconv.Atoi(s)
		idle = time.Duration(ms) * time.Millisecond
	}
	for {
		pk := nu.Recv(idle)
		if pk == nil {
			break
		}
		handle(pk)
	}
	oldStop.Store(true)
	left := q(t, `select count(*)::text||' states='||coalesce(string_agg(distinct state::text, ','),'')||' payloads='||coalesce(string_agg(convert_from(m.payload,'utf8'), ',' order by d.id),'') from deliveries d join messages m on m.id=d.message_id where d.client_id=$1`, id)
	if left[0] != '0' {
		r.stranded = 1
		r.detail += " left[" + left + "]"
	}
	seen := map[int]int{}
	lastAll, lastNonDup := 0, 0
	for _, s := range seq {
		seen[s.n]++
		if s.dup {
			r.dupFlag++
		}
		if s.n < lastAll {
			r.seqDisorder++
			r.detail += fmt.Sprintf(" seq:%d(dup=%v)after%d", s.n, s.dup, lastAll)
		}
		if s.n > lastAll {
			lastAll = s.n
		}
		if !s.dup {
			if s.n < lastNonDup {
				r.nonDupDisorder++
			}
			if s.n > lastNonDup {
				lastNonDup = s.n
			}
		}
	}
	mu.Lock()
	for n := 1; n <= r.total; n++ {
		if seen[n] == 0 && !oldAcked[n] {
			r.missing++
			if r.missing <= 5 {
				r.detail += fmt.Sprintf(" missing:%d", n)
			}
		}
		if seen[n] > 1 {
			r.dupOnNew++
			if r.dupOnNew <= 5 {
				r.detail += fmt.Sprintf(" twice:%d", n)
				for _, s := range seq {
					if s.n == n {
						r.detail += fmt.Sprintf("[pid=%d dup=%v]", s.pid, s.dup)
					}
				}
			}
		}
	}
	mu.Unlock()
	if !nu.Closed(0) && r.detail != "" {
		r.detail += " (new conn alive)"
	}
	nu.Kill()
	old.Kill()
	return r
}

// TestGrill58 runs takeovers under load in several shapes and reports, per
// shape: rounds with rows left behind, messages neither delivered on the new
// connection nor acknowledged on the old one, order violations on the new
// connection, and messages the new connection got twice.
func TestGrill58(t *testing.T) {
	rounds := 8
	if s := os.Getenv("G58_ROUNDS"); s != "" {
		rounds, _ = strconv.Atoi(s)
	}
	cfgs := []g58cfg{
		{"cross/v4/oldacks", B2, true, 4, 0, 1},
		{"cross/v4/oldsilent", B2, false, 4, 0, 1},
		{"cross/v5rm4/oldacks", B2, true, 5, 4, 1},
		{"cross/v5rm4/oldsilent", B2, false, 5, 4, 1},
		{"same/v4/oldacks", B1, true, 4, 0, 1},
		{"same/v4/oldsilent", B1, false, 4, 0, 1},
		{"same/v5rm4/oldacks", B1, true, 5, 4, 1},
		{"same/v5rm4/oldsilent", B1, false, 5, 4, 1},
		{"cross/v5rm4/qos2/oldacks", B2, true, 5, 4, 2},
	}
	label := os.Getenv("G58_LABEL")
	var wg sync.WaitGroup
	out := make([]g58res, len(cfgs))
	var omu sync.Mutex
	for i, c := range cfgs {
		for k := 0; k < rounds; k++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r := g58round(t, c)
				omu.Lock()
				defer omu.Unlock()
				o := &out[i]
				o.stranded += r.stranded
				o.missing += r.missing
				o.nonDupDisorder += r.nonDupDisorder
				o.seqDisorder += r.seqDisorder
				o.dupOnNew += r.dupOnNew
				o.total += r.total
				o.dupFlag += r.dupFlag
				if r.detail != "" && len(o.detail) < 600 {
					o.detail += " |" + r.detail
				}
			}()
		}
		wg.Wait()
	}
	for i, c := range cfgs {
		o := out[i]
		fmt.Printf("G58 %-6s %-26s rounds=%d published=%-6d stranded=%d missing=%d disorder(nondup)=%d disorder(all)=%d twice=%d dupflag=%d%s\n",
			label, c.name, rounds, o.total, o.stranded, o.missing, o.nonDupDisorder, o.seqDisorder, o.dupOnNew, o.dupFlag, trimDetail(o.detail))
	}
}

func trimDetail(s string) string {
	if len(s) > 700 {
		s = s[:700] + "…"
	}
	if s != "" {
		return "\n      " + s
	}
	return ""
}
