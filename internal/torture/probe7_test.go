//go:build torture

package torture

import (
	"fmt"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

// A client whose old socket is still open (half-open path, roaming device)
// reconnects on the other broker while messages are flowing. Afterwards the new
// connection acks everything it gets and stays up. Nothing may be left behind.
func TestTakeoverStrandsInflight(t *testing.T) {
	stranded := 0
	const rounds = 12
	for round := 0; round < rounds; round++ {
		base := uid("strand")
		id := base + "-sub"
		se := packets.Properties{SessionExpiryInterval: 3600, SessionExpiryIntervalFlag: true}
		old, _ := Connect(t, B1, Opts{ID: id, V: 4, Clean: false, KA: 600})
		old.Sub(1, base+"/#")
		_ = se
		stop := make(chan struct{})
		done := make(chan int)
		go func() {
			p, _ := Connect(t, B2, Opts{ID: base + "-pub", Clean: true})
			n := 0
			for {
				select {
				case <-stop:
					done <- n
					return
				default:
				}
				n++
				p.Pub(base+"/t", []byte(fmt.Sprint(n)), 1, false)
				p.RecvType(packets.Puback, 5*time.Second)
			}
		}()
		// old connection acks happily for a while
		go func() {
			for {
				pk := old.Recv(10 * time.Second)
				if pk == nil {
					return
				}
				if pk.FixedHeader.Type == packets.Publish {
					old.Ack(pk)
				}
			}
		}()
		time.Sleep(300 * time.Millisecond)
		// take over on the other broker; the old socket is left open
		nu, _ := Connect(t, B2, Opts{ID: id, V: 4, Clean: false, KA: 600})
		got := map[string]bool{}
		go func() {}()
		deadline := time.Now().Add(700 * time.Millisecond)
		for time.Now().Before(deadline) {
			if pk := nu.Recv(100 * time.Millisecond); pk != nil && pk.FixedHeader.Type == packets.Publish {
				got[string(pk.Payload)] = true
				nu.Ack(pk)
			}
		}
		close(stop)
		total := <-done
		// quiesce: keep acking until nothing arrives for 3s
		for {
			pk := nu.Recv(3 * time.Second)
			if pk == nil {
				break
			}
			if pk.FixedHeader.Type == packets.Publish {
				got[string(pk.Payload)] = true
				nu.Ack(pk)
			}
		}
		left := q(t, `select count(*)::text||' states='||coalesce(string_agg(distinct state::text, ','),'')||' payloads='||coalesce(string_agg(convert_from(m.payload,'utf8'), ',' order by d.id),'') from deliveries d join messages m on m.id=d.message_id where d.client_id=$1`, id)
		if left[0] != '0' {
			stranded++
			t.Logf("round %d: published=%d, new conn %s; rows still in the table after 3s idle: %s", round, total, alive(nu), left)
		}
		nu.Kill()
		old.Kill()
	}
	t.Logf("rounds with stranded in-flight deliveries: %d/%d", stranded, rounds)
}
