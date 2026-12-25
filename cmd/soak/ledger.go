package main

import (
	"fmt"
	"sync"
	"sync/atomic"
)

// pubLedger is what one publisher did with each sequence number: how
// often it wrote it and whether the broker acknowledged it.
type pubLedger struct {
	mu    sync.Mutex
	sends []uint16
	acked []bool
}

func (l *pubLedger) sent(seq int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for int64(len(l.sends)) <= seq {
		l.sends = append(l.sends, 0)
		l.acked = append(l.acked, false)
	}
	l.sends[seq]++
}

func (l *pubLedger) ack(seq int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.acked[seq] = true
}

func (l *pubLedger) wrote(seq int64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return seq >= 0 && seq < int64(len(l.sends)) && l.sends[seq] > 0
}

func (l *pubLedger) ackedCount() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var n int64
	for _, a := range l.acked {
		if a {
			n++
		}
	}
	return n
}

func (l *pubLedger) snapshot() pubRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	return pubRecord{
		Sends: append([]uint16(nil), l.sends...),
		Acked: append([]bool(nil), l.acked...),
	}
}

type pubRecord struct {
	Sends []uint16
	Acked []bool
}

// seqCount is how often one subscriber received one sequence number.
// Redelivered copies are those with DUP=1 on a resumed session: the only
// resend MQTT 5 lets a server make.
type seqCount struct {
	Fresh       uint16
	Redelivered uint16
	// Repeated counts redelivered copies beyond the first on one
	// connection: a server resends a message once per resume.
	Repeated uint16
	// AfterProbe: the first copy came on a connection made after the
	// reconnect the rig forces when a drain goes quiet with publishes
	// outstanding.
	AfterProbe bool

	redeliveredOn int
}

func (c seqCount) copies() int64 {
	return int64(c.Fresh) + int64(c.Redelivered) + int64(c.Repeated)
}

type subLedger struct {
	received atomic.Int64

	// wrote says whether a publisher of this run wrote a sequence. It
	// bounds the ledger: a stray sequence number cannot make it grow.
	wrote func(pubID uint16, seq int64) bool

	mu           sync.Mutex
	seen         [][]seqCount
	unknown      int64
	reconnects   int64
	sessionsLost int64
	wrongQoS     int64
	// conn numbers the subscriber's connections, from 1.
	conn      int
	probeConn int
	faults    []string
}

func newSubLedger(wrote func(pubID uint16, seq int64) bool) *subLedger {
	return &subLedger{wrote: wrote}
}

func (s *subLedger) record(pubID uint16, seq int64, redelivery bool) {
	s.received.Add(1)
	known := s.wrote(pubID, seq)
	s.mu.Lock()
	defer s.mu.Unlock()
	if !known {
		s.unknown++
		return
	}
	for len(s.seen) <= int(pubID) {
		s.seen = append(s.seen, nil)
	}
	for int64(len(s.seen[pubID])) <= seq {
		s.seen[pubID] = append(s.seen[pubID], seqCount{})
	}
	c := &s.seen[pubID][seq]
	if c.copies() == 0 {
		c.AfterProbe = s.probeConn > 0 && s.conn > s.probeConn
	}
	switch {
	case !redelivery:
		c.Fresh++
	case c.redeliveredOn == s.conn:
		c.Repeated++
	default:
		c.Redelivered++
		c.redeliveredOn = s.conn
	}
}

func (s *subLedger) connected(first, sessionPresent bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.conn++
	if !first && !sessionPresent {
		s.sessionsLost++
	}
}

// dropped records a connection lost for any reason but the end of the
// run or the drain's probe, whether or not a reconnect succeeds.
func (s *subLedger) dropped() {
	s.mu.Lock()
	s.reconnects++
	s.mu.Unlock()
}

func (s *subLedger) recordUnknown() {
	s.received.Add(1)
	s.mu.Lock()
	s.unknown++
	s.mu.Unlock()
}

func (s *subLedger) fault(msg string) {
	s.mu.Lock()
	s.faults = append(s.faults, msg)
	s.mu.Unlock()
}

func (s *subLedger) hasFault() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.faults) > 0
}

func (s *subLedger) startProbe() {
	s.mu.Lock()
	s.probeConn = s.conn
	s.mu.Unlock()
}

// has reports whether every sequence acked in p has arrived.
func (s *subLedger) has(pubID int, p pubRecord) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	var seen []seqCount
	if pubID < len(s.seen) {
		seen = s.seen[pubID]
	}
	return outstanding(p, seen) == 0
}

func (s *subLedger) snapshot() subRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := subRecord{
		Seen:         make([][]seqCount, len(s.seen)),
		Unknown:      s.unknown,
		Reconnects:   s.reconnects,
		SessionsLost: s.sessionsLost,
		WrongQoS:     s.wrongQoS,
		Faults:       append([]string(nil), s.faults...),
	}
	for pub, perPub := range s.seen {
		rec.Seen[pub] = append([]seqCount(nil), perPub...)
	}
	return rec
}

type subRecord struct {
	// Seen is indexed by publisher, then sequence number.
	Seen         [][]seqCount
	Unknown      int64
	Reconnects   int64
	SessionsLost int64
	WrongQoS     int64
	Faults       []string
}

func outstanding(p pubRecord, seen []seqCount) int64 {
	var n int64
	for seq, acked := range p.Acked {
		if acked && (seq >= len(seen) || seen[seq].copies() == 0) {
			n++
		}
	}
	return n
}

type subReport struct {
	Received int64 `json:"received"`
	// Lost counts acknowledged publishes this subscriber never got.
	// When the drain was cut off while messages still arrived, they
	// are counted as Outstanding instead: nobody saw them lost.
	Lost        int64 `json:"lost"`
	Outstanding int64 `json:"outstanding"`
	// Stranded counts acknowledged publishes that arrived only after
	// the rig made the subscriber reconnect at the end of the run.
	Stranded int64 `json:"stranded"`
	// Dups counts copies nothing in the run explains. Redelivered and
	// PublisherResends count the copies that at-least-once delivery
	// allows.
	Dups             int64 `json:"dups"`
	Redelivered      int64 `json:"redelivered"`
	PublisherResends int64 `json:"publisher_resends"`
	// Unknown counts messages no publisher of this run sent.
	Unknown int64 `json:"unknown"`
	// Reconnects counts connections lost before the run ended, apart
	// from the one the rig drops itself to look for stranded messages.
	Reconnects   int64 `json:"reconnects"`
	SessionsLost int64 `json:"sessions_lost"`
	WrongQoS     int64 `json:"wrong_qos"`
}

type runRecord struct {
	QoS  int
	Pubs []pubRecord
	Subs []subRecord
	// MinQoS0Pct is the share of what was published that each
	// subscriber of a QoS 0 run must receive.
	MinQoS0Pct int
	// MinPublished fails a run that barely moved.
	MinPublished    int64
	FailOnReconnect bool
	// Incomplete: the drain was cut off while messages still arrived.
	Incomplete string
	// Aborted: the run did not get to its end (setup failed, signal).
	Aborted string
}

type verdict struct {
	Published        int64       `json:"published"`
	Unacked          int64       `json:"sent_unacked"`
	SubReports       []subReport `json:"sub_reports"`
	TotalLost        int64       `json:"total_lost"`
	TotalOutstanding int64       `json:"total_outstanding"`
	TotalStranded    int64       `json:"total_stranded"`
	TotalDups        int64       `json:"total_dups"`
	Failures         []string    `json:"failures"`
	Verdict          string      `json:"verdict"`
}

func judge(run runRecord) verdict {
	v := verdict{SubReports: make([]subReport, len(run.Subs)), Failures: []string{}}
	fail := func(format string, args ...any) {
		v.Failures = append(v.Failures, fmt.Sprintf(format, args...))
	}
	if run.Aborted != "" {
		fail("%s", run.Aborted)
	}
	for _, p := range run.Pubs {
		for seq, acked := range p.Acked {
			switch {
			case acked:
				v.Published++
			case p.Sends[seq] > 0:
				v.Unacked++
			}
		}
	}

	for i, s := range run.Subs {
		r := subReport{
			Received:     s.Unknown,
			Unknown:      s.Unknown,
			Reconnects:   s.Reconnects,
			SessionsLost: s.SessionsLost,
			WrongQoS:     s.WrongQoS,
		}
		var distinct int64
		for pubID, seen := range s.Seen {
			for seq, c := range seen {
				n := c.copies()
				if n == 0 {
					continue
				}
				r.Received += n
				if pubID >= len(run.Pubs) || seq >= len(run.Pubs[pubID].Sends) || run.Pubs[pubID].Sends[seq] == 0 {
					r.Unknown += n
					continue
				}
				p := run.Pubs[pubID]
				distinct++
				if c.AfterProbe && p.Acked[seq] {
					r.Stranded++
				}
				sends := int64(p.Sends[seq])
				fresh, redelivered := int64(c.Fresh), int64(c.Redelivered)
				r.Dups += int64(c.Repeated)
				if run.QoS == 2 {
					// A QoS 2 receiver suppresses resends itself, so a
					// redelivered copy that was counted is one too many.
					fresh, redelivered = fresh+redelivered, 0
				}
				if fresh == 0 {
					fresh, redelivered = 1, redelivered-1
				}
				if fresh > sends {
					r.Dups += fresh - sends
					fresh = sends
				}
				r.PublisherResends += fresh - 1
				r.Redelivered += redelivered
			}
		}
		for pubID, p := range run.Pubs {
			var seen []seqCount
			if pubID < len(s.Seen) {
				seen = s.Seen[pubID]
			}
			r.Lost += outstanding(p, seen)
		}
		if run.Incomplete != "" {
			r.Outstanding, r.Lost = r.Lost, 0
		}
		v.TotalLost += r.Lost
		v.TotalOutstanding += r.Outstanding
		v.TotalStranded += r.Stranded
		v.TotalDups += r.Dups
		v.SubReports[i] = r

		for _, f := range s.Faults {
			fail("subscriber %d: %s", i, f)
		}
		if r.Unknown > 0 {
			fail("subscriber %d got %d messages no publisher of this run sent", i, r.Unknown)
		}
		if run.QoS == 0 && distinct*100 < v.Published*int64(run.MinQoS0Pct) {
			fail("subscriber %d received %d, under %d%% of %d", i, distinct, run.MinQoS0Pct, v.Published)
		}
		if r.WrongQoS > 0 {
			fail("subscriber %d got %d messages at another QoS than %d", i, r.WrongQoS, run.QoS)
		}
		if run.FailOnReconnect && r.Reconnects > 0 {
			fail("subscriber %d reconnected %d times in a run that injects no faults", i, r.Reconnects)
		}
	}

	if v.Published == 0 {
		fail("nothing was published")
	} else if v.Published < run.MinPublished {
		fail("published %d, under the floor of %d", v.Published, run.MinPublished)
	}
	if run.QoS >= 1 {
		if v.TotalOutstanding > 0 {
			fail("incomplete: %d acknowledged publishes outstanding, %s", v.TotalOutstanding, run.Incomplete)
		}
		if v.TotalLost > 0 {
			fail("%d acknowledged publishes were not delivered", v.TotalLost)
		}
		if v.TotalStranded > 0 {
			fail("%d acknowledged publishes were delivered only after the subscriber reconnected", v.TotalStranded)
		}
	} else if run.Incomplete != "" {
		fail("incomplete: %s", run.Incomplete)
	}
	if v.TotalDups > 0 {
		fail("%d duplicates that no reconnect or publisher resend explains", v.TotalDups)
	}

	v.Verdict = "pass"
	if len(v.Failures) > 0 {
		v.Verdict = "fail"
	}
	return v
}
