//go:build torture

package torture

import (
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

func pid(t *testing.T, i string) int {
	b, _ := os.ReadFile("/workspace/tmp/broker" + i + ".pid")
	var p int
	for _, ch := range strings.TrimSpace(string(b)) {
		p = p*10 + int(ch-'0')
	}
	return p
}

// SIGKILL broker 1. Its clients' wills must fire (after the documented ~35s), exactly once;
// a persistent subscriber that moves to broker 2 must get everything published meanwhile.
func TestBrokerSIGKILL(t *testing.T) {
	base := uid("kill")
	se := packets.Properties{SessionExpiryInterval: 3600, SessionExpiryIntervalFlag: true}
	w, _ := Connect(t, B2, Opts{ID: base + "-w", Clean: true, KA: 600})
	w.Sub(1, base+"/will/#")
	mk := func(id string, v byte) *Client {
		c, _ := Connect(t, B1, Opts{ID: base + "-" + id, V: v, Clean: false, Props: se, KA: 600,
			Will: &packets.Packet{TopicName: base + "/will/" + id, Payload: []byte("offline"), FixedHeader: packets.FixedHeader{Qos: 1, Retain: true}}})
		c.Sub(1, base+"/data")
		return c
	}
	stay := mk("stay", 5)  // never comes back
	move := mk("move", 4)  // reconnects to B2 right away
	_ = stay
	syscall.Kill(pid(t, "1"), syscall.SIGKILL)
	start := time.Now()
	time.Sleep(500 * time.Millisecond)
	p, _ := Connect(t, B2, Opts{ID: base + "-p", Clean: true})
	for i := 0; i < 5; i++ {
		p.Pub(base+"/data", []byte{byte('0' + i)}, 1, false)
		if p.RecvType(packets.Puback, 5*time.Second) == nil {
			t.Errorf("publish %d on surviving broker not acked", i)
		}
	}
	move.Kill()
	m2, ack := Connect(t, B2, Opts{ID: base + "-move", V: 4, Clean: false, KA: 600,
		Will: &packets.Packet{TopicName: base + "/will/move", Payload: []byte("offline"), FixedHeader: packets.FixedHeader{Qos: 1, Retain: true}}})
	t.Logf("move reconnect on B2: sessionPresent=%v got=%v", ack.SessionPresent, drainPubs(m2, 2*time.Second))
	var wills []string
	for time.Since(start) < 50*time.Second {
		for _, x := range drainPubs(w, time.Second) {
			wills = append(wills, x+"@"+time.Since(start).Round(time.Second).String())
		}
	}
	t.Logf("wills: %v (want exactly one, for 'stay', ~35s; none for 'move' which is connected)", wills)
	t.Logf("m2 still %s; stay row: %s", alive(m2), q(t, `select 'connected='||connected||' broker_set='||(broker_id is not null) from sessions where client_id=$1`, base+"-stay"))
	// restart broker 1
	cmd := exec.Command("/bin/bash", "-c", `. /workspace/tmp/env.sh; env PGMQTT_DATABASE_URL="$(cat /workspace/tmp/dburl)" PGMQTT_TCP_ADDR=127.0.0.1:21881 PGMQTT_WS_ADDR=127.0.0.1:28081 PGMQTT_METRICS_ADDR=127.0.0.1:29091 PGMQTT_ALLOW_ANONYMOUS=true PGMQTT_MAX_CONNECTS_PER_IP_PER_SEC=0 PGMQTT_MAX_AUTH_FAILURES_PER_IP_PER_MIN=0 PGMQTT_MAX_INBOUND_MSGS_PER_SEC=0 PGMQTT_LOG_LEVEL=debug POD_NAME=b1 GOMEMLIMIT=400MiB setsid nohup /workspace/tmp/pgmqttd >> /workspace/tmp/broker1.log 2>&1 & echo $! > /workspace/tmp/broker1.pid`)
	cmd.Run()
	time.Sleep(3 * time.Second)
}

// SIGTERM broker 2 with clients attached.
func TestBrokerSIGTERM(t *testing.T) {
	base := uid("term")
	se := packets.Properties{SessionExpiryInterval: 3600, SessionExpiryIntervalFlag: true}
	w, _ := Connect(t, B1, Opts{ID: base + "-w", Clean: true, KA: 600})
	w.Sub(1, base+"/will/#")
	var cs []*Client
	for i, v := range []byte{4, 5} {
		c, _ := Connect(t, B2, Opts{ID: base + "-c" + string(rune('0'+i)), V: v, Clean: false, Props: se, KA: 600,
			Will: &packets.Packet{TopicName: base + "/will/" + string(rune('0'+i)), Payload: []byte("offline"), FixedHeader: packets.FixedHeader{Qos: 1}}})
		c.Sub(1, base+"/data")
		cs = append(cs, c)
	}
	// a pre-CONNECT idle socket and a slow reader should not hold shutdown up
	idle := rawDial(t, B2)
	defer idle.Close()
	start := time.Now()
	p2 := pid(t, "2")
	syscall.Kill(p2, syscall.SIGTERM)
	for _, c := range cs {
		pk := c.Recv(5 * time.Second)
		t.Logf("client v%d on SIGTERM got: %s closed=%v", c.pv, desc(pk), c.Closed(2*time.Second))
	}
	for syscall.Kill(p2, 0) == nil && time.Since(start) < 40*time.Second {
		time.Sleep(200 * time.Millisecond)
	}
	t.Logf("broker exited after %v", time.Since(start).Round(100*time.Millisecond))
	t.Logf("wills on graceful shutdown: %v", drainPubs(w, 2*time.Second))
	for i := range cs {
		t.Logf("row c%d: %s", i, q(t, `select 'connected='||connected||' broker_set='||(broker_id is not null) from sessions where client_id=$1`, base+"-c"+string(rune('0'+i))))
	}
	cmd := exec.Command("/bin/bash", "-c", `. /workspace/tmp/env.sh; env PGMQTT_DATABASE_URL="$(cat /workspace/tmp/dburl)" PGMQTT_TCP_ADDR=127.0.0.1:21882 PGMQTT_WS_ADDR=127.0.0.1:28082 PGMQTT_METRICS_ADDR=127.0.0.1:29092 PGMQTT_ALLOW_ANONYMOUS=true PGMQTT_MAX_CONNECTS_PER_IP_PER_SEC=0 PGMQTT_MAX_AUTH_FAILURES_PER_IP_PER_MIN=0 PGMQTT_MAX_INBOUND_MSGS_PER_SEC=0 PGMQTT_LOG_LEVEL=debug POD_NAME=b2 GOMEMLIMIT=400MiB setsid nohup /workspace/tmp/pgmqttd >> /workspace/tmp/broker2.log 2>&1 & echo $! > /workspace/tmp/broker2.pid`)
	cmd.Run()
	time.Sleep(3 * time.Second)
}
