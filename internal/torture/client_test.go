//go:build torture

package torture

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mochi-mqtt/server/v2/packets"

	mqttwire "github.com/bo0tzz/pgmqtt/internal/mqtt"
)

var (
	B1 = envOr("P70_BROKER", "127.0.0.1:21870")
	B2 = B1
)

var pool *pgxpool.Pool

func TestMain(m *testing.M) {
	var err error
	pool, err = pgxpool.New(context.Background(), envOr("P70_DB", "postgres://postgres@127.0.0.1:54370/pgmqtt?sslmode=disable"))
	if err != nil {
		panic(err)
	}
	os.Exit(m.Run())
}

type Client struct {
	t    testing.TB
	nc   net.Conn
	pv   byte
	in   chan packets.Packet
	done chan struct{}
	wmu  sync.Mutex
	pid  uint16
	err  error
}

type Opts struct {
	ID       string
	V        byte // 4 or 5
	Clean    bool
	KA       uint16
	Props    packets.Properties
	Will     *packets.Packet // TopicName, Payload, Qos, Retain, Properties
	User     string
	Pass     string
	NoExpect bool
}

func rawDial(t testing.TB, addr string) net.Conn {
	nc, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	return nc
}

func wrap(t testing.TB, nc net.Conn, pv byte) *Client {
	c := &Client{t: t, nc: nc, pv: pv, in: make(chan packets.Packet, 4096), done: make(chan struct{})}
	go func() {
		defer close(c.done)
		r := mqttwire.NewReader(nc)
		r.ProtocolVersion = pv
		r.SetMaxPacketSize(mqttwire.MaxPacketSize)
		for {
			pk, err := r.Read()
			if err != nil {
				c.err = err
				return
			}
			c.in <- pk
		}
	}()
	return c
}

// Connect dials and sends CONNECT; returns client and CONNACK (nil if closed first).
func Connect(t testing.TB, addr string, o Opts) (*Client, *packets.Packet) {
	if o.V == 0 {
		o.V = 5
	}
	nc := rawDial(t, addr)
	c := wrap(t, nc, o.V)
	pk := &packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Connect}, ProtocolVersion: o.V}
	pk.Connect.ProtocolName = []byte("MQTT")
	pk.Connect.ClientIdentifier = o.ID
	pk.Connect.Clean = o.Clean
	pk.Connect.Keepalive = o.KA
	pk.Properties = o.Props
	if o.User != "" {
		pk.Connect.UsernameFlag = true
		pk.Connect.Username = []byte(o.User)
	}
	if o.Pass != "" {
		pk.Connect.PasswordFlag = true
		pk.Connect.Password = []byte(o.Pass)
	}
	if o.Will != nil {
		pk.Connect.WillFlag = true
		pk.Connect.WillTopic = o.Will.TopicName
		pk.Connect.WillPayload = o.Will.Payload
		pk.Connect.WillQos = o.Will.FixedHeader.Qos
		pk.Connect.WillRetain = o.Will.FixedHeader.Retain
		pk.Connect.WillProperties = o.Will.Properties
	}
	c.Send(pk)
	ack := c.Recv(5 * time.Second)
	if ack == nil && !o.NoExpect {
		t.Fatalf("no CONNACK for %q (err=%v)", o.ID, c.err)
	}
	if ack != nil && ack.FixedHeader.Type != packets.Connack && !o.NoExpect {
		t.Fatalf("expected CONNACK got type %d", ack.FixedHeader.Type)
	}
	return c, ack
}

func (c *Client) Send(pk *packets.Packet) error {
	pk.ProtocolVersion = c.pv
	b, err := mqttwire.Encode(pk)
	if err != nil {
		c.t.Fatalf("encode: %v", err)
	}
	return c.Raw(b)
}

func (c *Client) Raw(b []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	c.nc.SetWriteDeadline(time.Now().Add(10 * time.Second))
	_, err := c.nc.Write(b)
	return err
}

// Recv returns next packet or nil on timeout/close.
func (c *Client) Recv(d time.Duration) *packets.Packet {
	select {
	case pk := <-c.in:
		return &pk
	case <-time.After(d):
		return nil
	case <-c.done:
		select {
		case pk := <-c.in:
			return &pk
		default:
		}
		return nil
	}
}

// RecvType skips until a packet of type typ arrives.
func (c *Client) RecvType(typ byte, d time.Duration) *packets.Packet {
	deadline := time.Now().Add(d)
	for {
		pk := c.Recv(time.Until(deadline))
		if pk == nil {
			return nil
		}
		if pk.FixedHeader.Type == typ {
			return pk
		}
	}
}

func (c *Client) Closed(d time.Duration) bool {
	select {
	case <-c.done:
		return true
	default:
	}
	select {
	case <-c.done:
		return true
	case <-time.After(d):
		return false
	}
}

func (c *Client) NextPID() uint16 {
	c.pid++
	if c.pid == 0 {
		c.pid = 1
	}
	return c.pid
}

func (c *Client) Sub(qos byte, filters ...string) *packets.Packet {
	pk := &packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Subscribe, Qos: 1}, PacketID: c.NextPID()}
	for _, f := range filters {
		pk.Filters = append(pk.Filters, packets.Subscription{Filter: f, Qos: qos})
	}
	c.Send(pk)
	return c.RecvType(packets.Suback, 5*time.Second)
}

func (c *Client) SubPk(pk *packets.Packet) *packets.Packet {
	pk.FixedHeader = packets.FixedHeader{Type: packets.Subscribe, Qos: 1}
	pk.PacketID = c.NextPID()
	c.Send(pk)
	return c.RecvType(packets.Suback, 5*time.Second)
}

func (c *Client) Pub(topic string, payload []byte, qos byte, retain bool) uint16 {
	pk := &packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: qos, Retain: retain}, TopicName: topic, Payload: payload}
	if qos > 0 {
		pk.PacketID = c.NextPID()
	}
	c.Send(pk)
	return pk.PacketID
}

func (c *Client) Ack(pk *packets.Packet) {
	switch pk.FixedHeader.Qos {
	case 1:
		c.Send(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Puback}, PacketID: pk.PacketID})
	case 2:
		c.Send(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubrec}, PacketID: pk.PacketID})
	}
}

func (c *Client) Disconnect() {
	c.Send(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Disconnect}})
	c.nc.Close()
}

func (c *Client) Kill() { c.nc.Close() }

func desc(pk *packets.Packet) string {
	if pk == nil {
		return "<nil>"
	}
	return fmt.Sprintf("type=%d qos=%d dup=%v retain=%v pid=%d rc=0x%02x topic=%q payload=%q codes=%v sp=%v",
		pk.FixedHeader.Type, pk.FixedHeader.Qos, pk.FixedHeader.Dup, pk.FixedHeader.Retain, pk.PacketID, pk.ReasonCode, pk.TopicName, trunc(pk.Payload), pk.ReasonCodes, pk.SessionPresent)
}

func trunc(b []byte) []byte {
	if len(b) > 40 {
		return append(append([]byte{}, b[:40]...), "..."...)
	}
	return b
}

func q(t testing.TB, sql string, args ...any) string {
	var out *string
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&out); err != nil {
		return "ERR:" + err.Error()
	}
	if out == nil {
		return "<null>"
	}
	return *out
}

var _ = bytes.Equal

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
