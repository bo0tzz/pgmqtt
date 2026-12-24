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

func (l *pubLedger) grow(seq int64) {
	for int64(len(l.sends)) <= seq {
		l.sends = append(l.sends, 0)
		l.acked = append(l.acked, false)
	}
}

func (l *pubLedger) sent(seq int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.grow(seq)
	l.sends[seq]++
}

func (l *pubLedger) ack(seq int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.grow(seq)
	l.acked[seq] = true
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

func (p pubRecord) ackedCount() int64 {
	var n int64
	for _, a := range p.Acked {
		if a {
			n++
		}
	}
	return n
}

// seqCount is how often one subscriber received one sequence number.
// Redelivered copies are those with DUP=1 on a resumed session: the only
// resend MQTT 5 lets a server make.
type seqCount struct {
	Fresh       uint16
	Redelivered uint16
}

type subLedger struct {
	received atomic.Int64

	mu           sync.Mutex
	seen         map[uint16]map[int64]seqCount
	reconnects   int64
	sessionsLost int64
	wrongQoS     int64
}

func newSubLedger() *subLedger {
	return &subLedger{seen: map[uint16]map[int64]seqCount{}}
}

func (s *subLedger) record(pubID uint16, seq int64, redelivery bool) {
	s.mu.Lock()
	perPub := s.seen[pubID]
	if perPub == nil {
		perPub = map[int64]seqCount{}
		s.seen[pubID] = perPub
	}
	c := perPub[seq]
	if redelivery {
		c.Redelivered++
	} else {
		c.Fresh++
	}
	perPub[seq] = c
	s.mu.Unlock()
	s.received.Add(1)
}

func (s *subLedger) snapshot() subRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec := subRecord{
		Seen:         make(map[uint16]map[int64]seqCount, len(s.seen)),
		Reconnects:   s.reconnects,
		SessionsLost: s.sessionsLost,
		WrongQoS:     s.wrongQoS,
	}
	for pub, perPub := range s.seen {
		cp := make(map[int64]seqCount, len(perPub))
		for k, v := range perPub {
			cp[k] = v
		}
		rec.Seen[pub] = cp
	}
	return rec
}

type subRecord struct {
	Seen         map[uint16]map[int64]seqCount
	Reconnects   int64
	SessionsLost int64
	WrongQoS     int64
}

type subReport struct {
	Received int64 `json:"received"`
	// Lost counts acknowledged publishes this subscriber never got.
	Lost int64 `json:"lost"`
	// Dups counts copies nothing in the run explains. Redelivered and
	// PublisherResends count the copies that at-least-once delivery
	// allows.
	Dups             int64 `json:"dups"`
	Redelivered      int64 `json:"redelivered"`
	PublisherResends int64 `json:"publisher_resends"`
	// Unknown counts messages no publisher of this run sent.
	Unknown      int64 `json:"unknown"`
	Reconnects   int64 `json:"reconnects"`
	SessionsLost int64 `json:"sessions_lost"`
	WrongQoS     int64 `json:"wrong_qos"`
}

type verdict struct {
	Published  int64       `json:"published"`
	Unacked    int64       `json:"sent_unacked"`
	SubReports []subReport `json:"sub_reports"`
	TotalLost  int64       `json:"total_lost"`
	TotalDups  int64       `json:"total_dups"`
	Failures   []string    `json:"failures"`
	Verdict    string      `json:"verdict"`
}

// judge decides a run from what the publishers and subscribers recorded.
// minQoS0Pct is the share of sent×subscribers that a QoS 0 run must
// deliver.
func judge(qos int, pubs []pubRecord, subs []subRecord, minQoS0Pct int) verdict {
	v := verdict{SubReports: make([]subReport, len(subs))}
	for _, p := range pubs {
		acked := p.ackedCount()
		v.Published += acked
		v.Unacked += int64(len(p.Sends)) - acked
	}

	var received int64
	for i, s := range subs {
		r := subReport{Reconnects: s.Reconnects, SessionsLost: s.SessionsLost, WrongQoS: s.WrongQoS}
		for pubID, p := range pubs {
			perPub := s.Seen[uint16(pubID)]
			for seq, acked := range p.Acked {
				if _, ok := perPub[int64(seq)]; acked && !ok {
					r.Lost++
				}
			}
		}
		for pubID, perPub := range s.Seen {
			for seq, c := range perPub {
				r.Received += int64(c.Fresh) + int64(c.Redelivered)
				if int(pubID) >= len(pubs) || seq < 0 || seq >= int64(len(pubs[pubID].Sends)) || pubs[pubID].Sends[seq] == 0 {
					r.Unknown += int64(c.Fresh) + int64(c.Redelivered)
					continue
				}
				sends := int64(pubs[pubID].Sends[seq])
				fresh, redelivered := int64(c.Fresh), int64(c.Redelivered)
				if qos == 2 {
					// A QoS 2 receiver suppresses resends itself, so a
					// redelivered copy that was counted is one too many.
					fresh, redelivered = fresh+redelivered, 0
				}
				if fresh > sends {
					r.Dups += fresh - sends
					fresh = sends
				}
				if fresh > 1 {
					r.PublisherResends += fresh - 1
				}
				if fresh > 0 {
					r.Redelivered += redelivered
				} else if redelivered > 1 {
					r.Redelivered += redelivered - 1
				}
			}
		}
		received += r.Received
		v.TotalLost += r.Lost
		v.TotalDups += r.Dups
		v.SubReports[i] = r

		if r.Unknown > 0 {
			v.Failures = append(v.Failures, fmt.Sprintf("subscriber %d got %d messages no publisher of this run sent", i, r.Unknown))
		}
		if r.WrongQoS > 0 {
			v.Failures = append(v.Failures, fmt.Sprintf("subscriber %d got %d messages at another QoS than %d", i, r.WrongQoS, qos))
		}
	}

	if v.Published == 0 {
		v.Failures = append(v.Failures, "nothing was published")
	}
	if qos >= 1 {
		if v.TotalLost > 0 {
			v.Failures = append(v.Failures, fmt.Sprintf("%d acknowledged publishes were not delivered", v.TotalLost))
		}
		if v.TotalDups > 0 {
			v.Failures = append(v.Failures, fmt.Sprintf("%d duplicates that no reconnect or publisher resend explains", v.TotalDups))
		}
	} else if expected := v.Published * int64(len(subs)); received*100 < expected*int64(minQoS0Pct) {
		v.Failures = append(v.Failures, fmt.Sprintf("received %d, under %d%% of %d", received, minQoS0Pct, expected))
	}

	v.Verdict = "pass"
	if len(v.Failures) > 0 {
		v.Verdict = "fail"
	}
	return v
}

// delivered reports whether every subscriber has every acknowledged
// publish.
func delivered(pubs []pubRecord, subs []subRecord) bool {
	for _, s := range subs {
		for pubID, p := range pubs {
			perPub := s.Seen[uint16(pubID)]
			for seq, acked := range p.Acked {
				if _, ok := perPub[int64(seq)]; acked && !ok {
					return false
				}
			}
		}
	}
	return true
}
