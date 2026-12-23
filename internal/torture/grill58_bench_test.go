//go:build torture

package torture

import (
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

// TestGrill58Throughput: 8 subscribers on B1, each fed by 4 pipelining QoS 1
// publishers on B2 for 15 s. Reports deliveries acknowledged per second.
func TestGrill58Throughput(t *testing.T) {
	const pairs, pubsPer, dur = 8, 4, 15 * time.Second
	var delivered atomic.Int64
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for i := 0; i < pairs; i++ {
		base := uid("thr")
		sub, _ := Connect(t, B1, Opts{ID: base + "-sub", V: 4, Clean: true, KA: 600})
		sub.Sub(1, base+"/#")
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				pk := sub.Recv(2 * time.Second)
				if pk == nil {
					select {
					case <-stop:
						sub.Kill()
						return
					default:
						continue
					}
				}
				if pk.FixedHeader.Type == packets.Publish {
					sub.Ack(pk)
					delivered.Add(1)
				}
			}
		}()
		for k := 0; k < pubsPer; k++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				p, _ := Connect(t, B2, Opts{ID: fmt.Sprintf("%s-pub%d", base, k), Clean: true})
				defer p.Kill()
				for {
					select {
					case <-stop:
						return
					default:
					}
					p.Pub(base+"/t", []byte("x"), 1, false)
					p.RecvType(packets.Puback, 5*time.Second)
				}
			}()
		}
	}
	time.Sleep(2 * time.Second)
	start := delivered.Load()
	time.Sleep(dur)
	n := delivered.Load() - start
	close(stop)
	wg.Wait()
	fmt.Printf("THR %-5s delivered+acked %.0f msg/s\n", os.Getenv("G58_LABEL"), float64(n)/dur.Seconds())
}
