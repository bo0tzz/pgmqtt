//go:build torture

package torture

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

const (
	g63TCP = "127.0.0.1:21889"
	g63WS  = "127.0.0.1:28089"
	g63Met = "127.0.0.1:29099"
)

// startBroker runs a broker of its own (binary from G63_BIN) so the probe
// can signal it.
func startBroker(t *testing.T, extra ...string) *exec.Cmd {
	bin := os.Getenv("G63_BIN")
	if bin == "" {
		t.Skip("G63_BIN not set")
	}
	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(),
		"PGMQTT_DATABASE_URL=postgres://pgmqtt@127.0.0.1:54329/torture?sslmode=disable",
		"PGMQTT_TCP_ADDR="+g63TCP, "PGMQTT_WS_ADDR="+g63WS, "PGMQTT_METRICS_ADDR="+g63Met,
		"PGMQTT_ALLOW_ANONYMOUS=true", "PGMQTT_MAX_CONNECTS_PER_IP_PER_SEC=0",
		"PGMQTT_MAX_AUTH_FAILURES_PER_IP_PER_MIN=0", "POD_NAME=g63")
	cmd.Env = append(cmd.Env, extra...)
	logf, _ := os.Create("/workspace/tmp/broker-g63.log")
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		if c, err := net.Dial("tcp", g63TCP); err == nil {
			c.Close()
			if c2, err := net.Dial("tcp", g63WS); err == nil {
				c2.Close()
				time.Sleep(6 * time.Second) // let those two age out of http's "new" state
				return cmd
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("broker did not start")
	return nil
}

func termAndTime(t *testing.T, cmd *exec.Cmd) time.Duration {
	start := time.Now()
	cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan struct{})
	go func() { cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(40 * time.Second):
		cmd.Process.Kill()
		t.Log("broker did not exit within 40 s")
	}
	return time.Since(start)
}

func metric(name string) string {
	resp, err := http.Get("http://" + g63Met + "/metrics")
	if err != nil {
		return "ERR " + err.Error()
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var out []string
	for _, l := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(l, name) {
			out = append(out, l)
		}
	}
	return strings.Join(out, "; ")
}

// How long SIGTERM takes with one socket of each kind open.
func TestG63ShutdownTiming(t *testing.T) {
	cases := []struct {
		name string
		open func() io.Closer
	}{
		{"nothing open", func() io.Closer { return io.NopCloser(nil) }},
		{"TCP socket on the MQTT port, no CONNECT", func() io.Closer { c, _ := net.Dial("tcp", g63TCP); return c }},
		{"TCP socket on the WebSocket port, no request", func() io.Closer { c, _ := net.Dial("tcp", g63WS); return c }},
		{"WebSocket port, half a request line", func() io.Closer {
			c, _ := net.Dial("tcp", g63WS)
			c.Write([]byte("GET /mqtt HT"))
			return c
		}},
		{"WebSocket upgraded, no CONNECT", func() io.Closer {
			ws, _, err := websocket.DefaultDialer.Dial("ws://"+g63WS+"/mqtt", http.Header{"Sec-WebSocket-Protocol": {"mqtt"}})
			if err != nil {
				t.Fatal(err)
			}
			return ws
		}},
		{"HTTP keep-alive connection on the WebSocket port after a refused upgrade", func() io.Closer {
			c, _ := net.Dial("tcp", g63WS)
			fmt.Fprintf(c, "GET / HTTP/1.1\r\nHost: x\r\n\r\n")
			resp, err := http.ReadResponse(bufio.NewReader(c), nil)
			if err != nil {
				t.Fatal(err)
			}
			io.Copy(io.Discard, resp.Body)
			return c
		}},
	}
	for _, tc := range cases {
		cmd := startBroker(t)
		c := tc.open()
		time.Sleep(300 * time.Millisecond)
		d := termAndTime(t, cmd)
		t.Logf("%-75s exit %5.1f s after SIGTERM", tc.name+":", d.Seconds())
		if c != nil {
			c.Close()
		}
	}
}

// Idle HTTP keep-alive connections on the WebSocket port: are they closed,
// and do they count against PGMQTT_MAX_CONNECTIONS?
func TestG63WSIdle(t *testing.T) {
	cmd := startBroker(t, "PGMQTT_MAX_CONNECTIONS=50")
	defer func() { cmd.Process.Kill(); cmd.Wait() }()
	const n = 400
	conns := make([]net.Conn, 0, n)
	for i := 0; i < n; i++ {
		c, err := net.Dial("tcp", g63WS)
		if err != nil {
			t.Fatalf("dial %d: %v", i, err)
		}
		fmt.Fprintf(c, "GET / HTTP/1.1\r\nHost: x\r\n\r\n")
		resp, err := http.ReadResponse(bufio.NewReader(c), nil)
		if err != nil {
			t.Fatalf("response %d: %v", i, err)
		}
		io.Copy(io.Discard, resp.Body)
		if i == 0 {
			t.Logf("refused upgrade answers %s, Connection: %q", resp.Status, resp.Header.Get("Connection"))
		}
		conns = append(conns, c)
	}
	// silent sockets as well: no request at all
	silent := make([]net.Conn, 0, n)
	for i := 0; i < n; i++ {
		c, err := net.Dial("tcp", g63WS)
		if err != nil {
			t.Fatalf("dial silent %d: %v", i, err)
		}
		silent = append(silent, c)
	}
	open := func(cs []net.Conn) int {
		k := 0
		for _, c := range cs {
			c.SetReadDeadline(time.Now().Add(2 * time.Millisecond))
			var b [1]byte
			if _, err := c.Read(b[:]); err != nil {
				if ne, ok := err.(net.Error); ok && ne.Timeout() {
					k++
				}
			}
		}
		return k
	}
	fds := func() int {
		es, _ := os.ReadDir(fmt.Sprintf("/proc/%d/fd", cmd.Process.Pid))
		return len(es)
	}
	for _, wait := range []time.Duration{0, 15 * time.Second, 60 * time.Second} {
		time.Sleep(wait)
		t.Logf("after +%v: keep-alive conns open %d/%d, silent conns open %d/%d, broker fds %d, %s",
			wait, open(conns), n, open(silent), n, fds(), metric("pgmqtt_connections_capacity_ratio"))
	}
	// with 400 idle HTTP connections held and a cap of 50, can MQTT clients still connect?
	c, ack := Connect(t, g63TCP, Opts{ID: uid("g63i"), Clean: true, NoExpect: true})
	t.Logf("MQTT CONNECT with those held (cap 50): connack=%v", ack != nil)
	c.Kill()
}
