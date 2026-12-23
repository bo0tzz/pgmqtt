//go:build ignore

// Probe for issue #66: what an unauthenticated client can do to the
// metrics/health HTTP port. Run: HTTP=host:9090 MQTT=host:1883 HOLD=12 go run main.go idle|stall|flood N [dur path]
package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var httpAddr, mqttAddr string

func idle(n int, path string, read bool) {
	var ok int64
	var wg sync.WaitGroup
	sem := make(chan struct{}, 200)
	conns := make([]net.Conn, 0, n)
	var mu sync.Mutex
	for i := 0; i < n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			c, err := net.DialTimeout("tcp", httpAddr, 5*time.Second)
			if err != nil {
				return
			}
			if !read {
				c.(*net.TCPConn).SetReadBuffer(1024)
			}
			fmt.Fprintf(c, "GET %s HTTP/1.1\r\nHost: x\r\n\r\n", path)
			if read {
				br := bufio.NewReader(c)
				resp, err := http.ReadResponse(br, nil)
				if err != nil {
					c.Close()
					return
				}
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
			atomic.AddInt64(&ok, 1)
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}()
	}
	wg.Wait()
	fmt.Printf("holding %d connections (%s, read=%v)\n", ok, path, read)
	hold, _ := strconv.Atoi(os.Getenv("HOLD"))
	time.Sleep(time.Duration(hold) * time.Second)
}

func mqttPublishRTT() (time.Duration, error) {
	c, err := net.DialTimeout("tcp", mqttAddr, 2*time.Second)
	if err != nil {
		return 0, err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(10 * time.Second))
	id := fmt.Sprintf("p%d", time.Now().UnixNano())
	// CONNECT v3.1.1 clean session, keepalive 30
	vh := []byte{0, 4, 'M', 'Q', 'T', 'T', 4, 2, 0, 30, 0, byte(len(id))}
	vh = append(vh, id...)
	pkt := append([]byte{0x10, byte(len(vh))}, vh...)
	start := time.Now()
	if _, err := c.Write(pkt); err != nil {
		return 0, err
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(c, buf); err != nil {
		return 0, fmt.Errorf("connack: %w", err)
	}
	if buf[3] != 0 {
		return 0, fmt.Errorf("connack rc %d", buf[3])
	}
	topic := "p66/probe"
	body := []byte{0, byte(len(topic))}
	body = append(body, topic...)
	body = append(body, 0, 1) // packet id
	body = append(body, 'x')
	pkt = append([]byte{0x32, byte(len(body))}, body...)
	if _, err := c.Write(pkt); err != nil {
		return 0, err
	}
	if _, err := io.ReadFull(c, buf); err != nil {
		return 0, fmt.Errorf("puback: %w", err)
	}
	return time.Since(start), nil
}

type stats struct {
	mu   sync.Mutex
	d    []time.Duration
	fail int
}

func (s *stats) add(d time.Duration, err bool) {
	s.mu.Lock()
	if err {
		s.fail++
	} else {
		s.d = append(s.d, d)
	}
	s.mu.Unlock()
}
func (s *stats) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.d) == 0 {
		return fmt.Sprintf("ok=0 fail=%d", s.fail)
	}
	sort.Slice(s.d, func(i, j int) bool { return s.d[i] < s.d[j] })
	return fmt.Sprintf("ok=%d fail=%d p50=%v p99=%v max=%v", len(s.d), s.fail, s.d[len(s.d)/2].Round(time.Microsecond*100), s.d[len(s.d)*99/100].Round(time.Microsecond*100), s.d[len(s.d)-1].Round(time.Microsecond*100))
}

func flood(c int, dur time.Duration, path string) {
	stop := make(chan struct{})
	var reqs int64
	var wg sync.WaitGroup
	tr := &http.Transport{MaxIdleConnsPerHost: c + 10, MaxConnsPerHost: 0}
	cl := &http.Client{Transport: tr, Timeout: 30 * time.Second}
	for i := 0; i < c; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				resp, err := cl.Get("http://" + httpAddr + path)
				if err == nil {
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					atomic.AddInt64(&reqs, 1)
				}
			}
		}()
	}
	var probe, pub stats
	var pubErr sync.Map
	end := time.Now().Add(dur)
	var owg sync.WaitGroup
	for time.Now().Before(end) {
		owg.Add(2)
		go func() { // kubelet-like readiness probe: fresh connection, 2 s timeout
			defer owg.Done()
			pc := &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
			t := time.Now()
			resp, err := pc.Get("http://" + httpAddr + "/healthz/ready")
			if err != nil {
				probe.add(0, true)
				return
			}
			resp.Body.Close()
			probe.add(time.Since(t), resp.StatusCode != 200)
		}()
		go func() {
			defer owg.Done()
			d, err := mqttPublishRTT()
			if err != nil {
				pubErr.Store(err.Error(), true)
			}
			pub.add(d, err != nil)
		}()
		time.Sleep(250 * time.Millisecond)
	}
	owg.Wait()
	close(stop)
	wg.Wait()
	fmt.Printf("flood c=%d path=%s: %.0f req/s\n  readiness probe (2s timeout): %s\n  mqtt connect+qos1 publish:    %s\n", c, path, float64(reqs)/dur.Seconds(), probe.String(), pub.String())
	pubErr.Range(func(k, _ any) bool { fmt.Println("  mqtt err:", k); return true })
}

func main() {
	httpAddr, mqttAddr = os.Getenv("HTTP"), os.Getenv("MQTT")
	n, _ := strconv.Atoi(os.Args[2])
	switch os.Args[1] {
	case "idle":
		idle(n, "/healthz/live", true)
	case "stall":
		idle(n, "/metrics", false)
	case "flood":
		d, _ := time.ParseDuration(os.Args[3])
		flood(n, d, os.Args[4])
	}
}
