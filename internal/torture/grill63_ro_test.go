//go:build torture

package torture

import (
	"net/http"
	"testing"
	"time"
)

func ready(addr string) string {
	c := http.Client{Timeout: 3 * time.Second}
	resp, err := c.Get("http://" + addr + "/healthz/ready")
	if err != nil {
		return "ERR " + err.Error()
	}
	defer resp.Body.Close()
	return resp.Status
}

// Connect attempts while the node refuses writes (set from outside).
func TestG63ReadOnlyNode(t *testing.T) {
	for i := 0; i < 5; i++ {
		c, ack := Connect(t, B1, Opts{ID: uid("g63ro"), Clean: true, NoExpect: true})
		t.Logf("attempt %d: /healthz/ready=%s connack=%v closed=%v", i, ready("127.0.0.1:29091"), ack != nil, c.Closed(200*time.Millisecond))
		c.Kill()
		time.Sleep(time.Second)
	}
}
