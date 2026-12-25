// soak runs a publishers + subscribers traffic generator against any
// MQTT broker reachable on TCP, and decides itself whether the run passed.
// Publishers record every sequence number they write and whether the
// broker acknowledged it; subscribers record every copy they receive. At
// the end `judge` compares the two, per sequence number.
//
// Pair it with an external chaos loop (e.g. a kubectl-delete-pod ticker)
// to validate broker behaviour under restarts. Example:
//
//	# Terminal A:
//	./soak -broker 127.0.0.1:1883 -duration 10m -rate 1000 -qos 1 -subs 5
//
//	# Terminal B (chaos):
//	while true; do kubectl -n mqtt delete pod -l app=pgmqtt --field-selector ... ; sleep 30; done
//
// The only thing on stdout is one JSON object. Its "verdict" is "pass" or
// "fail" and "failures" says why. A run fails on:
//
//   - an acknowledged publish a subscriber did not get (QoS 1 and 2), or
//     got only after the rig made it reconnect at the end;
//   - a duplicate that neither a publisher resend nor a redelivery on a
//     resumed session explains (every QoS);
//   - a message no publisher of the run sent, or a delivery or SUBACK at
//     another QoS than asked for;
//   - at QoS 0, a subscriber that got under -min-qos0-pct of what was
//     published;
//   - nothing published, or under -min-rate-pct of rate x duration;
//   - with -fail-on-reconnect, a subscriber that had to reconnect.
//
// Publishes that were written and not acknowledged are reported
// ("sent_unacked"), not judged: they may or may not arrive.
//
// Exit code 0 on "pass", 1 otherwise.
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"

	mqttwire "github.com/bo0tzz/pgmqtt/internal/mqtt"
)

// payload layout: 2 bytes BE pub_id || 8 bytes BE seq. Subscribers decode
// both fields to attribute the publish to the right publisher.
const payloadLen = 10

func encodePayload(pubID uint16, seq int64) []byte {
	b := make([]byte, payloadLen)
	binary.BigEndian.PutUint16(b[0:2], pubID)
	binary.BigEndian.PutUint64(b[2:10], uint64(seq))
	return b
}

func decodePayload(b []byte) (pubID uint16, seq int64, ok bool) {
	if len(b) != payloadLen {
		return 0, 0, false
	}
	return binary.BigEndian.Uint16(b[0:2]), int64(binary.BigEndian.Uint64(b[2:10])), true
}

func main() {
	broker := flag.String("broker", "127.0.0.1:1883", "broker host:port")
	user := flag.String("user", "test", "username")
	pass := flag.String("pass", "test", "password")
	dur := flag.Duration("duration", 1*time.Minute, "how long to run")
	rate := flag.Int("rate", 100, "TOTAL messages per second across all publishers")
	qos := flag.Int("qos", 1, "QoS for publishes (0/1/2)")
	subs := flag.Int("subs", 1, "number of subscribers")
	pubs := flag.Int("pubs", 1, "number of concurrent publishers (each on its own conn + topic)")
	minQoS0Pct := flag.Int("min-qos0-pct", 95, "QoS 0 only: fail when a subscriber receives fewer than this percentage of what was published")
	minRatePct := flag.Int("min-rate-pct", 10, "fail when fewer than this percentage of rate x duration was published (0 disables)")
	failOnReconnect := flag.Bool("fail-on-reconnect", false, "fail when a subscriber reconnects; for runs that inject no faults")
	inflight := flag.Int("inflight", 1, "per-publisher in-flight PUBLISH window (1 = strict serial). >1 pipelines PUBLISH→PUBACK to push past RTT limits; should be ≤ broker's serverReceiveMaximum")
	topic := flag.String("topic", "soak/x", "topic prefix; each publisher uses '<topic>/<pub-id>'; subscribers wildcard-subscribe '<topic>/+'")
	flag.Parse()

	if *qos < 0 || *qos > 2 {
		log.Fatalf("qos must be 0/1/2")
	}
	if *pubs < 1 {
		log.Fatalf("pubs must be ≥ 1")
	}
	if *pubs > 0xFFFF {
		log.Fatalf("pubs must fit in uint16")
	}
	if *subs < 1 {
		log.Fatalf("subs must be ≥ 1")
	}
	if *rate < 1 {
		log.Fatalf("rate must be ≥ 1")
	}
	if *inflight < 1 {
		log.Fatalf("inflight must be ≥ 1")
	}
	if *qos == 2 && *inflight > 1 {
		// QoS-2's PUBREC→PUBREL→PUBCOMP makes per-pid bookkeeping more
		// involved than the rig currently implements. Strict-serial QoS-2
		// is what we test today.
		log.Fatalf("inflight > 1 not supported for QoS 2 (PUBREC/PUBREL bookkeeping)")
	}

	sigCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()
	subCtx, stopSubs := context.WithCancel(sigCtx)
	defer stopSubs()

	ledgers := make([]*pubLedger, *pubs)
	for i := range ledgers {
		ledgers[i] = &pubLedger{}
	}
	wrote := func(pubID uint16, seq int64) bool {
		return int(pubID) < len(ledgers) && ledgers[pubID].wrote(seq)
	}

	// Subscribers wildcard-subscribe to <topic>/+ so they get publishes
	// from every publisher.
	subFilter := *topic + "/+"

	subLedgers := make([]*subLedger, *subs)
	ready := make([]chan struct{}, *subs)
	probe := make(chan struct{})
	var subWG sync.WaitGroup
	for i := 0; i < *subs; i++ {
		subLedgers[i] = newSubLedger(wrote)
		ready[i] = make(chan struct{})
		subWG.Add(1)
		go func(idx int) {
			defer subWG.Done()
			var once sync.Once
			runSubscriber(subCtx, *broker, fmt.Sprintf("soak-sub-%d", idx), *user, *pass,
				subFilter, byte(*qos), subLedgers[idx], func() { once.Do(func() { close(ready[idx]) }) }, probe)
		}(i)
	}

	run := runRecord{
		QoS:             *qos,
		MinQoS0Pct:      *minQoS0Pct,
		MinPublished:    int64(float64(*rate) * dur.Seconds() * float64(*minRatePct) / 100),
		FailOnReconnect: *failOnReconnect,
	}

	// A publish that beats a SUBSCRIBE is not a lost message.
	run.Aborted = awaitSubscribers(sigCtx, ready, subLedgers)

	var publishTime, drainTime time.Duration
	if run.Aborted == "" {
		start := time.Now()
		endAt := start.Add(*dur)
		go heartbeat(subCtx, ledgers, subLedgers, endAt)

		// Each publisher gets its own connection, client id, payload
		// pub_id and topic. The target rate is split evenly; a remainder
		// spills onto the first few publishers.
		var pubWG sync.WaitGroup
		perPubRate := *rate / *pubs
		if perPubRate < 1 {
			perPubRate = 1
		}
		remainder := *rate - perPubRate**pubs
		for i := 0; i < *pubs; i++ {
			myRate := perPubRate
			if i < remainder {
				myRate++
			}
			pubWG.Add(1)
			go func(idx int, r int) {
				defer pubWG.Done()
				pubTopic := fmt.Sprintf("%s/pub-%d", *topic, idx)
				runPublisher(sigCtx, *broker, fmt.Sprintf("soak-pub-%d", idx),
					*user, *pass, pubTopic, byte(*qos), r, *inflight, endAt,
					uint16(idx), ledgers[idx])
			}(i, myRate)
		}
		pubWG.Wait()
		publishTime = time.Since(start)

		d := drainer{
			qos:        *qos,
			pubs:       snapshotPubs(ledgers),
			subs:       subLedgers,
			probe:      probe,
			poll:       drainPollInterval,
			settle:     drainSettle,
			quiescence: drainQuiescence,
			maxWait:    drainMaxWait,
		}
		drainStart := time.Now()
		run.Incomplete, run.Aborted = d.run(sigCtx)
		drainTime = time.Since(drainStart)
	}
	stopSubs()
	subWG.Wait()

	run.Pubs = snapshotPubs(ledgers)
	run.Subs = make([]subRecord, len(subLedgers))
	for i, s := range subLedgers {
		run.Subs[i] = s.snapshot()
	}
	v := judge(run)

	var achieved float64
	if publishTime > 0 {
		achieved = math.Round(float64(v.Published)/publishTime.Seconds()*10) / 10
	}
	out := map[string]any{
		"broker":            *broker,
		"qos":               *qos,
		"duration":          dur.String(),
		"rate":              *rate,
		"achieved_rate":     achieved,
		"subs":              *subs,
		"pubs":              *pubs,
		"drain_seconds":     math.Round(drainTime.Seconds()),
		"published":         v.Published,
		"sent_unacked":      v.Unacked,
		"sub_reports":       v.SubReports,
		"total_lost":        v.TotalLost,
		"total_outstanding": v.TotalOutstanding,
		"total_stranded":    v.TotalStranded,
		"total_dups":        v.TotalDups,
		"failures":          v.Failures,
		"verdict":           v.Verdict,
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(out)

	if v.Verdict != "pass" {
		for _, f := range v.Failures {
			log.Printf("FAIL: %s", f)
		}
		os.Exit(1)
	}
}

func snapshotPubs(ledgers []*pubLedger) []pubRecord {
	pr := make([]pubRecord, len(ledgers))
	for i, l := range ledgers {
		pr[i] = l.snapshot()
	}
	return pr
}

// awaitSubscribers returns once every subscriber has its SUBACK, or says
// why the run cannot start.
func awaitSubscribers(ctx context.Context, ready []chan struct{}, subs []*subLedger) string {
	timeout := time.After(subscribeTimeout)
	for i, r := range ready {
		select {
		case <-r:
		case <-timeout:
			return fmt.Sprintf("%d of %d subscribers had no SUBACK after %s", len(ready)-i, len(ready), subscribeTimeout)
		case <-ctx.Done():
			return "interrupted by a signal before publishing started"
		}
	}
	for _, s := range subs {
		if s.hasFault() {
			return "not every subscriber got the subscription it asked for"
		}
	}
	return ""
}

// heartbeat logs one line a minute, so a long soak with no reconnects
// does not look like a frozen rig.
func heartbeat(ctx context.Context, ledgers []*pubLedger, subs []*subLedger, endAt time.Time) {
	t := time.NewTicker(60 * time.Second)
	defer t.Stop()
	var lastPublished, lastReceived int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		var curPub, curRecv int64
		for _, l := range ledgers {
			curPub += l.ackedCount()
		}
		for _, s := range subs {
			curRecv += s.received.Load()
		}
		log.Printf("heartbeat: published=%d (+%d/min) received=%d (+%d/min) remaining=%s",
			curPub, curPub-lastPublished, curRecv, curRecv-lastReceived,
			time.Until(endAt).Round(time.Second))
		lastPublished, lastReceived = curPub, curRecv
	}
}

const (
	drainPollInterval = 1 * time.Second
	drainSettle       = 2 * time.Second
	drainQuiescence   = 10 * time.Second
	drainMaxWait      = 5 * time.Minute
)

// drainer waits, after the publishers have stopped, for the subscribers
// to get what is still on its way. It waits on evidence, not for a fixed
// time: a fixed 30 s wait once failed healthy brokers on slow runners.
//
// At QoS 1 and 2 it ends once every subscriber has every acknowledged
// publish and nothing more has arrived for `settle`, so that a copy too
// many behind the last message is still seen. Otherwise it ends when
// nothing has arrived for
// `quiescence`, or at `maxWait` with messages still arriving, which the
// verdict reports as incomplete and not as loss.
//
// The broker sends queued messages to a connection only when something
// prompts it, so messages still outstanding after a quiet period will
// not arrive by waiting longer. At QoS 1 and 2 the drainer then makes
// every subscriber reconnect once and waits again: what arrives now was
// stranded in the broker, what does not was lost.
type drainer struct {
	qos        int
	pubs       []pubRecord
	subs       []*subLedger
	probe      chan struct{}
	poll       time.Duration
	settle     time.Duration
	quiescence time.Duration
	maxWait    time.Duration
}

type drainEnd int

const (
	drainDelivered drainEnd = iota
	drainQuiet
	drainCutOff
	drainInterrupted
)

func (d drainer) delivered() bool {
	for _, s := range d.subs {
		for pubID, p := range d.pubs {
			if !s.has(pubID, p) {
				return false
			}
		}
	}
	return true
}

func (d drainer) received() int64 {
	var n int64
	for _, s := range d.subs {
		n += s.received.Load()
	}
	return n
}

func (d drainer) wait(ctx context.Context, deadline time.Time) drainEnd {
	last := d.received()
	lastChange := time.Now()
	for {
		if d.qos >= 1 && time.Since(lastChange) >= d.settle && d.delivered() {
			return drainDelivered
		}
		select {
		case <-ctx.Done():
			return drainInterrupted
		case <-time.After(d.poll):
		}
		if cur := d.received(); cur != last {
			last, lastChange = cur, time.Now()
		}
		if time.Since(lastChange) >= d.quiescence {
			return drainQuiet
		}
		if !time.Now().Before(deadline) {
			return drainCutOff
		}
	}
}

func (d drainer) run(ctx context.Context) (incomplete, aborted string) {
	start := time.Now()
	deadline := start.Add(d.maxWait)
	end := d.wait(ctx, deadline)
	if end == drainQuiet && d.qos >= 1 {
		log.Printf("drain: quiet for %s with acknowledged publishes outstanding; reconnecting every subscriber", d.quiescence)
		for _, s := range d.subs {
			s.startProbe()
		}
		close(d.probe)
		end = d.wait(ctx, deadline)
	}
	took := time.Since(start).Round(time.Second)
	switch end {
	case drainDelivered:
		log.Printf("drain: every acknowledged publish delivered (drain took %s)", took)
	case drainQuiet:
		log.Printf("drain: quiescent at received=%d (drain took %s)", d.received(), took)
	case drainCutOff:
		log.Printf("drain: cut off after %s with messages still arriving", d.maxWait)
		return fmt.Sprintf("the drain was cut off after %s with messages still arriving", d.maxWait), ""
	case drainInterrupted:
		return "", "interrupted by a signal"
	}
	return "", ""
}

// ackGrace is how long past the end of the run a publisher waits on the
// broker before it gives up on the connection.
const ackGrace = 10 * time.Second

// connectPublisher connects until the end of the run, and bounds every
// later read and write on the connection, so a broker that is gone or
// has stopped answering cannot hold the run open.
func connectPublisher(ctx context.Context, broker, clientID, user, pass string, endAt time.Time) (net.Conn, *mqttwire.Reader, error) {
	connCtx, cancel := context.WithDeadline(ctx, endAt)
	defer cancel()
	c, r, _, err := connectWithBackoff(connCtx, broker, clientID, user, pass, false, true)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("publisher %s: not connected at the end of the run, giving up", clientID)
		}
		return nil, nil, err
	}
	_ = c.SetDeadline(endAt.Add(ackGrace))
	return c, r, nil
}

// runPublisher publishes seq=0..N at the configured rate until ctx ends or
// endAt elapses. Each payload encodes (pubID, seq) so multiple concurrent
// publishers don't collide in the seq space at the subscriber. On I/O
// error the publisher reconnects (with a 500ms backoff) and sends the
// current seq again; the ledger counts both writes.
//
// inflight controls QoS-1 pipelining: with inflight=1 the publisher
// awaits each PUBACK before sending the next PUBLISH (strict-serial,
// RTT-bound). With inflight>1 it queues up to N un-ACKed PUBLISHes,
// using a separate read goroutine to demux PUBACKs by packet_id. QoS 0
// and QoS 2 always use the strict-serial path.
func runPublisher(ctx context.Context, broker, clientID, user, pass, topic string,
	qos byte, rate, inflight int, endAt time.Time, pubID uint16, ledger *pubLedger) {
	if qos == 1 && inflight > 1 {
		runPublisherPipelined(ctx, broker, clientID, user, pass, topic,
			rate, inflight, endAt, pubID, ledger)
		return
	}
	tick := time.NewTicker(time.Second / time.Duration(rate))
	defer tick.Stop()

	// expect reads the next packet and checks it is the acknowledgement
	// the exchange is waiting for. The broker can send other packets
	// (a DISCONNECT during graceful shutdown), and an acknowledgement
	// can carry a failure reason code; neither counts as published.
	expect := func(r *mqttwire.Reader, typ byte, pid uint16, seq int64) bool {
		pk, err := r.Read()
		if err != nil {
			log.Printf("publish read (seq=%d): %v — reconnecting", seq, err)
			return false
		}
		if pk.FixedHeader.Type != typ || pk.PacketID != pid || pk.ReasonCode >= 0x80 {
			log.Printf("publish: got type=%d pid=%d reason=0x%02X (want type=%d pid=%d) for seq=%d — reconnecting",
				pk.FixedHeader.Type, pk.PacketID, pk.ReasonCode, typ, pid, seq)
			return false
		}
		return true
	}

	var seq int64
	pid := uint16(0)
	for {
		// Publisher doesn't need persistent state; on broker restart it
		// reconnects fresh and continues from the current seq.
		c, r, err := connectPublisher(ctx, broker, clientID, user, pass, endAt)
		if err != nil {
			return
		}
		var disconnected bool
		for !disconnected {
			select {
			case <-ctx.Done():
				_ = c.Close()
				return
			case <-tick.C:
			}
			if time.Now().After(endAt) {
				_ = c.Close()
				return
			}
			pk := &packets.Packet{
				FixedHeader:     packets.FixedHeader{Type: packets.Publish, Qos: qos},
				ProtocolVersion: mqttwire.ProtocolMQTT5,
				TopicName:       topic,
				Payload:         encodePayload(pubID, seq),
			}
			if qos > 0 {
				pid++
				if pid == 0 {
					pid = 1
				}
				pk.PacketID = pid
			}
			// Before the write: a subscriber can get the message before
			// this goroutine runs again, and must find it in the ledger.
			ledger.sent(seq)
			if err := mqttwire.Write(c, pk); err != nil {
				log.Printf("publish write (seq=%d): %v — reconnecting", seq, err)
				_ = c.Close()
				disconnected = true
				continue
			}
			ok := true
			switch qos {
			case 1:
				ok = expect(r, packets.Puback, pid, seq)
			case 2:
				ok = expect(r, packets.Pubrec, pid, seq)
				if ok {
					if err := mqttwire.Write(c, &packets.Packet{
						FixedHeader:     packets.FixedHeader{Type: packets.Pubrel, Qos: 1},
						ProtocolVersion: mqttwire.ProtocolMQTT5,
						PacketID:        pid,
					}); err != nil {
						log.Printf("publish pubrel (seq=%d): %v — reconnecting", seq, err)
						ok = false
					}
				}
				ok = ok && expect(r, packets.Pubcomp, pid, seq)
			}
			if !ok {
				_ = c.Close()
				disconnected = true
				continue
			}
			ledger.ack(seq)
			seq++
		}
	}
}

// runPublisherPipelined is the QoS-1 pipelined variant. A reader
// goroutine pulls PUBACKs off the wire and marks each in-flight pid's
// seq acknowledged in the ledger. The writer fires PUBLISHes up to
// `inflight` ahead.
//
// Crash recovery: on every PUBLISH the writer records (pid → seq) in
// `outstanding`; the reader removes entries on PUBACK. When the conn
// dies, anything still in `outstanding` plus any un-consumed prior
// `replay` entries are folded into the next iteration's replay queue
// and resent on the new conn before fresh seqs are issued. Without
// this, in-flight seqs at the time of disconnect would be skipped
// (writer had already advanced `seq`) and the subscriber would see
// gaps. Replayed seqs the broker had already committed reach the
// subscriber twice; the ledger has both writes, so the verdict counts
// the second copy as a publisher resend, not as a duplicate.
func runPublisherPipelined(ctx context.Context, broker, clientID, user, pass, topic string,
	rate, inflight int, endAt time.Time, pubID uint16, ledger *pubLedger) {
	tick := time.NewTicker(time.Second / time.Duration(rate))
	defer tick.Stop()

	var seq int64
	pid := uint16(0)
	var replay []int64
	for {
		c, r, err := connectPublisher(ctx, broker, clientID, user, pass, endAt)
		if err != nil {
			return
		}
		slot := make(chan struct{}, inflight)
		stop := make(chan struct{})
		var once sync.Once
		killWriter := func() { once.Do(func() { close(stop) }) }

		var outstandingMu sync.Mutex
		outstanding := make(map[uint16]int64)

		go func() {
			defer killWriter()
			for {
				ack, err := r.Read()
				if err != nil {
					log.Printf("publish[pid=%d] reader: %v — reconnecting", pubID, err)
					return
				}
				if ack.FixedHeader.Type != packets.Puback {
					log.Printf("publish[pid=%d] reader: got type=%d (want PUBACK) — reconnecting",
						pubID, ack.FixedHeader.Type)
					return
				}
				outstandingMu.Lock()
				ackedSeq, known := outstanding[ack.PacketID]
				delete(outstanding, ack.PacketID)
				outstandingMu.Unlock()
				switch {
				case !known:
				case ack.ReasonCode >= 0x80:
					log.Printf("publish[pid=%d]: broker refused seq=%d with reason 0x%02X", pubID, ackedSeq, ack.ReasonCode)
				default:
					ledger.ack(ackedSeq)
				}
				select {
				case <-slot:
				default:
				}
			}
		}()

		replayIdx := 0
		exit := false
	writer:
		for {
			select {
			case <-ctx.Done():
				_ = c.Close()
				exit = true
				break writer
			case <-stop:
				_ = c.Close()
				break writer
			case slot <- struct{}{}:
			}
			if time.Now().After(endAt) {
				// End of run: give the reader a moment to drain any
				// PUBACKs queued in the kernel recv buffer before closing
				// the conn. What is still unacknowledged after that is
				// reported as sent_unacked and not judged.
				deadline := time.Now().Add(2 * time.Second)
				for {
					outstandingMu.Lock()
					n := len(outstanding)
					outstandingMu.Unlock()
					if n == 0 || time.Now().After(deadline) {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
				_ = c.Close()
				exit = true
				break writer
			}
			select {
			case <-tick.C:
			case <-stop:
				_ = c.Close()
				break writer
			case <-ctx.Done():
				_ = c.Close()
				exit = true
				break writer
			}
			var seqToSend int64
			if replayIdx < len(replay) {
				seqToSend = replay[replayIdx]
				replayIdx++
			} else {
				seqToSend = seq
				seq++
			}
			payload := encodePayload(pubID, seqToSend)
			pid++
			if pid == 0 {
				pid = 1
			}
			outstandingMu.Lock()
			outstanding[pid] = seqToSend
			outstandingMu.Unlock()
			ledger.sent(seqToSend)
			pk := &packets.Packet{
				FixedHeader:     packets.FixedHeader{Type: packets.Publish, Qos: 1},
				ProtocolVersion: mqttwire.ProtocolMQTT5,
				TopicName:       topic,
				Payload:         payload,
				PacketID:        pid,
			}
			if err := mqttwire.Write(c, pk); err != nil {
				log.Printf("publish[pid=%d] write (seq=%d): %v — reconnecting", pubID, seqToSend, err)
				_ = c.Close()
				break writer
			}
		}
		<-stop
		if exit {
			return
		}
		next := make([]int64, 0, len(outstanding)+(len(replay)-replayIdx))
		for _, s := range outstanding {
			next = append(next, s)
		}
		for i := replayIdx; i < len(replay); i++ {
			next = append(next, replay[i])
		}
		replay = next
	}
}

// connectWithBackoff dials and CONNECTs, retrying on failure until ctx
// ends. It returns the CONNACK's session_present flag, which tells a
// persistent subscriber whether it has to SUBSCRIBE again.
func connectWithBackoff(ctx context.Context, broker, clientID, user, pass string, persistent, cleanStart bool) (net.Conn, *mqttwire.Reader, bool, error) {
	retry := func(what string, err error) error {
		log.Printf("%s %q: %v — retrying in 500ms", what, clientID, err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
			return nil
		}
	}
	for {
		if ctx.Err() != nil {
			return nil, nil, false, ctx.Err()
		}
		c, err := net.DialTimeout("tcp", broker, connectTimeout)
		if err != nil {
			if err := retry("dial", err); err != nil {
				return nil, nil, false, err
			}
			continue
		}
		r := mqttwire.NewReader(c)
		sessionPresent, err := connectOptsV5(c, r, clientID, user, pass, persistent, cleanStart)
		if err != nil {
			_ = c.Close()
			if err := retry("connect", err); err != nil {
				return nil, nil, false, err
			}
			continue
		}
		return c, r, sessionPresent, nil
	}
}

const (
	connectTimeout   = 5 * time.Second
	writeTimeout     = 10 * time.Second
	subscribeTimeout = 30 * time.Second
	sessionExpiry    = 3600
	keepAlive        = 60
	// A subscriber that only receives QoS 0 sends nothing of its own, and
	// the broker closes a client that is silent for 1.5 keep-alives.
	pingAfterIdle = keepAlive * time.Second / 3
	pingTimeout   = keepAlive * time.Second / 2
)

// runSubscriber subscribes and records what arrives. Its first CONNECT
// starts a clean session, so nothing left over from an earlier run with
// the same client id is delivered into this one; later CONNECTs resume
// that session, so what was published while it was away is not lost.
//
// ready is called at the first SUBACK. When probe closes, the subscriber
// drops its connection once and reconnects.
func runSubscriber(ctx context.Context, broker, clientID, user, pass, topic string,
	qos byte, stats *subLedger, ready func(), probe <-chan struct{}) {
	first := true
	probed := false
	// QoS 2 packet ids this client has answered with PUBREC and not yet
	// seen released. A PUBLISH with one of them is a resend.
	pendingRel := map[uint16]bool{}
	for {
		c, r, sessionPresent, err := connectWithBackoff(ctx, broker, clientID, user, pass, true, first)
		if err != nil {
			return
		}
		resumed := !first && sessionPresent
		stats.connected(first, sessionPresent)
		if !first {
			log.Printf("subscriber %s: reconnected, session present=%v", clientID, sessionPresent)
		}
		sc := &subConn{c: c, r: r, clientID: clientID, lastWrite: time.Now()}
		if !resumed {
			clear(pendingRel)
			if err := sc.write(&packets.Packet{
				FixedHeader: packets.FixedHeader{Type: packets.Subscribe, Qos: 1},
				PacketID:    1,
				Filters:     packets.Subscriptions{{Filter: topic, Qos: qos}},
			}); err != nil {
				log.Printf("subscriber %s subscribe: %v — reconnecting", clientID, err)
				_ = c.Close()
				stats.dropped()
				continue
			}
		}
		first = false
		var probeNow <-chan struct{}
		if !probed {
			probeNow = probe
		}
		switch sc.pump(ctx, qos, resumed, pendingRel, stats, ready, probeNow) {
		case closedByProbe:
			probed = true
		case connectionLost:
			stats.dropped()
		}
	}
}

type subConn struct {
	c        net.Conn
	r        *mqttwire.Reader
	clientID string

	writeMu sync.Mutex

	// mu is never held across I/O, so closing the connection cannot wait
	// behind a write the broker is not reading.
	mu        sync.Mutex
	lastWrite time.Time
	pingSent  time.Time
	closedFor string
}

func (sc *subConn) write(pk *packets.Packet) error {
	pk.ProtocolVersion = mqttwire.ProtocolMQTT5
	sc.writeMu.Lock()
	_ = sc.c.SetWriteDeadline(time.Now().Add(writeTimeout))
	err := mqttwire.Write(sc.c, pk)
	sc.writeMu.Unlock()

	sc.mu.Lock()
	defer sc.mu.Unlock()
	sc.lastWrite = time.Now()
	return err
}

func (sc *subConn) closeFor(why string) {
	sc.mu.Lock()
	sc.closedFor = why
	sc.mu.Unlock()
	_ = sc.c.Close()
}

// keepAlive pings when the subscriber has sent nothing for a while,
// whether or not messages are arriving, and closes the connection when
// the run ends, when probe closes or when a PINGRESP stays away. The
// read loop blocks without a deadline, so closing is what wakes it.
func (sc *subConn) keepAlive(ctx context.Context, probe <-chan struct{}, done <-chan struct{}) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-done:
			return
		case <-ctx.Done():
			sc.closeFor("run ended")
			return
		case <-probe:
			sc.closeFor(probeReason)
			return
		case <-t.C:
		}
		sc.mu.Lock()
		idle := time.Since(sc.lastWrite) >= pingAfterIdle
		overdue := !sc.pingSent.IsZero() && time.Since(sc.pingSent) >= pingTimeout
		// Before the write: the PINGRESP can be read before it returns.
		if idle && !overdue && sc.pingSent.IsZero() {
			sc.pingSent = time.Now()
		}
		sc.mu.Unlock()
		if overdue {
			sc.closeFor(fmt.Sprintf("no PINGRESP for %s", pingTimeout))
			return
		}
		if idle {
			_ = sc.write(&packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}})
		}
	}
}

const probeReason = "end-of-run check for stranded messages"

type connEnd int

const (
	runEnded connEnd = iota
	closedByProbe
	connectionLost
)

// pump handles inbound packets for one connection's lifetime and says
// why it ended.
func (sc *subConn) pump(ctx context.Context, qos byte, resumed bool, pendingRel map[uint16]bool,
	stats *subLedger, ready func(), probe <-chan struct{}) connEnd {
	done := make(chan struct{})
	defer close(done)
	defer sc.c.Close()
	go sc.keepAlive(ctx, probe, done)

	for {
		pk, err := sc.r.Read()
		if err != nil {
			sc.mu.Lock()
			why := sc.closedFor
			sc.mu.Unlock()
			switch {
			case ctx.Err() != nil:
				return runEnded
			case why == probeReason:
				log.Printf("subscriber %s: closed the connection (%s) — reconnecting", sc.clientID, why)
				return closedByProbe
			case why != "":
				log.Printf("subscriber %s: closed the connection (%s) — reconnecting", sc.clientID, why)
			default:
				log.Printf("subscriber %s read: %v — reconnecting", sc.clientID, err)
			}
			return connectionLost
		}
		var reply *packets.Packet
		switch pk.FixedHeader.Type {
		case packets.Suback:
			if len(pk.ReasonCodes) != 1 || pk.ReasonCodes[0] != qos {
				stats.fault(fmt.Sprintf("asked for QoS %d, SUBACK says %v", qos, pk.ReasonCodes))
			}
			ready()
		case packets.Pingresp:
			sc.mu.Lock()
			sc.pingSent = time.Time{}
			sc.mu.Unlock()
		case packets.Publish:
			if pk.FixedHeader.Qos != qos {
				stats.mu.Lock()
				stats.wrongQoS++
				stats.mu.Unlock()
			}
			record := func() {
				if pubID, seq, ok := decodePayload(pk.Payload); ok {
					stats.record(pubID, seq, resumed && pk.FixedHeader.Dup)
				} else {
					stats.recordUnknown()
				}
			}
			switch pk.FixedHeader.Qos {
			case 0:
				record()
			case 1:
				record()
				reply = &packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Puback}, PacketID: pk.PacketID}
			case 2:
				if !pendingRel[pk.PacketID] {
					pendingRel[pk.PacketID] = true
					record()
				}
				reply = &packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubrec}, PacketID: pk.PacketID}
			}
		case packets.Pubrel:
			delete(pendingRel, pk.PacketID)
			reply = &packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubcomp}, PacketID: pk.PacketID}
		case packets.Disconnect:
			log.Printf("subscriber %s: server sent DISCONNECT 0x%02X — reconnecting", sc.clientID, pk.ReasonCode)
			return connectionLost
		}
		if reply != nil {
			if err := sc.write(reply); err != nil {
				if ctx.Err() != nil {
					return runEnded
				}
				log.Printf("subscriber %s write: %v — reconnecting", sc.clientID, err)
				return connectionLost
			}
		}
	}
}

// connectOptsV5 opens a v5 CONNECT with optional session persistence. A
// persistent client asks for a SessionExpiryInterval of 1h, so that with
// clean_start=false the broker has kept its session across a reconnect —
// required for zero-loss QoS-1 under broker chaos. Returns the CONNACK's
// SessionPresent flag.
func connectOptsV5(c net.Conn, r *mqttwire.Reader, clientID, user, pass string, persistent, cleanStart bool) (bool, error) {
	cp := packets.ConnectParams{
		ProtocolName:     []byte("MQTT"),
		Clean:            cleanStart,
		Keepalive:        keepAlive,
		ClientIdentifier: clientID,
	}
	if user != "" {
		cp.Username = []byte(user)
		cp.UsernameFlag = true
	}
	if pass != "" {
		cp.Password = []byte(pass)
		cp.PasswordFlag = true
	}
	pk := &packets.Packet{
		FixedHeader:     packets.FixedHeader{Type: packets.Connect},
		ProtocolVersion: mqttwire.ProtocolMQTT5,
		Connect:         cp,
	}
	if persistent {
		pk.Properties.SessionExpiryInterval = sessionExpiry
		pk.Properties.SessionExpiryIntervalFlag = true
	}
	_ = c.SetDeadline(time.Now().Add(connectTimeout))
	defer c.SetDeadline(time.Time{})
	if err := mqttwire.Write(c, pk); err != nil {
		return false, err
	}
	r.ProtocolVersion = mqttwire.ProtocolMQTT5
	cack, err := r.Read()
	if err != nil {
		return false, err
	}
	if cack.FixedHeader.Type != packets.Connack {
		return false, fmt.Errorf("expected CONNACK got type %d", cack.FixedHeader.Type)
	}
	if cack.ReasonCode != 0 {
		return false, fmt.Errorf("connack reason=%d", cack.ReasonCode)
	}
	return cack.SessionPresent, nil
}
