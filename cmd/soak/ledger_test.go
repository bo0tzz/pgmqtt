package main

import (
	"context"
	"strings"
	"testing"
	"time"
)

// completeRun builds one publisher that sent and had acknowledged seqs
// 0..n-1, and one subscriber that received each of them once.
func completeRun(n int) (pubRecord, subRecord) {
	p := pubRecord{Sends: make([]uint16, n), Acked: make([]bool, n)}
	s := subRecord{Seen: [][]seqCount{make([]seqCount, n)}}
	for i := 0; i < n; i++ {
		p.Sends[i] = 1
		p.Acked[i] = true
		s.Seen[0][i] = seqCount{Fresh: 1}
	}
	return p, s
}

func judgeOne(qos int, p pubRecord, s subRecord) verdict {
	return judge(runRecord{QoS: qos, Pubs: []pubRecord{p}, Subs: []subRecord{s}, MinQoS0Pct: 95})
}

func wantFail(t *testing.T, v verdict, substr string) {
	t.Helper()
	if v.Verdict != "fail" {
		t.Fatalf("verdict %q, want fail (%s)", v.Verdict, substr)
	}
	for _, f := range v.Failures {
		if strings.Contains(f, substr) {
			return
		}
	}
	t.Fatalf("no failure mentions %q: %v", substr, v.Failures)
}

func wantPass(t *testing.T, v verdict) {
	t.Helper()
	if v.Verdict != "pass" {
		t.Fatalf("verdict %q: %v", v.Verdict, v.Failures)
	}
}

func TestCompleteRunPasses(t *testing.T) {
	for _, qos := range []int{0, 1, 2} {
		p, s := completeRun(100)
		wantPass(t, judgeOne(qos, p, s))
	}
}

func TestDroppedTailIsLost(t *testing.T) {
	for _, qos := range []int{1, 2} {
		p, s := completeRun(100)
		s.Seen[0] = s.Seen[0][:97]
		v := judgeOne(qos, p, s)
		wantFail(t, v, "3 acknowledged publishes were not delivered")
		if v.TotalLost != 3 || v.SubReports[0].Lost != 3 {
			t.Fatalf("qos %d: lost %d, want 3", qos, v.TotalLost)
		}
	}
}

func TestLossIsCountedPerSubscriber(t *testing.T) {
	p, full := completeRun(100)
	_, short := completeRun(100)
	short.Seen[0][40] = seqCount{}
	v := judge(runRecord{QoS: 1, Pubs: []pubRecord{p}, Subs: []subRecord{full, short, full}, MinQoS0Pct: 95})
	wantFail(t, v, "not delivered")
	if v.SubReports[0].Lost != 0 || v.SubReports[1].Lost != 1 || v.SubReports[2].Lost != 0 {
		t.Fatalf("lost per subscriber: %+v", v.SubReports)
	}
}

func TestUnacknowledgedPublishIsNotJudged(t *testing.T) {
	p, s := completeRun(100)
	p.Acked[99] = false
	wantPass(t, judgeOne(1, p, s))
	s.Seen[0][99] = seqCount{}
	v := judgeOne(1, p, s)
	wantPass(t, v)
	if v.Published != 99 || v.Unacked != 1 {
		t.Fatalf("published %d unacked %d, want 99 and 1", v.Published, v.Unacked)
	}
}

func TestADuplicateDoesNotHideALoss(t *testing.T) {
	p, s := completeRun(100)
	s.Seen[0][50] = seqCount{}
	s.Seen[0][51] = seqCount{Fresh: 2}
	v := judgeOne(1, p, s)
	if v.SubReports[0].Received != v.Published {
		t.Fatalf("received %d, published %d: the test wants the counts to balance", v.SubReports[0].Received, v.Published)
	}
	wantFail(t, v, "not delivered")
	wantFail(t, v, "duplicates")
}

func TestUnexplainedDuplicateFails(t *testing.T) {
	for _, qos := range []int{0, 1, 2} {
		p, s := completeRun(100)
		s.Seen[0][10] = seqCount{Fresh: 2}
		v := judgeOne(qos, p, s)
		wantFail(t, v, "1 duplicates")
	}
}

func TestPublisherResendMayArriveTwice(t *testing.T) {
	for _, qos := range []int{1, 2} {
		p, s := completeRun(100)
		p.Sends[10] = 2
		s.Seen[0][10] = seqCount{Fresh: 2}
		v := judgeOne(qos, p, s)
		wantPass(t, v)
		if v.SubReports[0].PublisherResends != 1 {
			t.Fatalf("publisher resends %d, want 1", v.SubReports[0].PublisherResends)
		}
		s.Seen[0][10] = seqCount{Fresh: 3}
		wantFail(t, judgeOne(qos, p, s), "1 duplicates")
	}
}

func TestRedeliveryOnResumeIsAllowedAtQoS1Only(t *testing.T) {
	p, s := completeRun(100)
	s.Seen[0][10] = seqCount{Fresh: 1, Redelivered: 1}
	v := judgeOne(1, p, s)
	wantPass(t, v)
	if v.SubReports[0].Redelivered != 1 {
		t.Fatalf("redelivered %d, want 1", v.SubReports[0].Redelivered)
	}
	wantFail(t, judgeOne(2, p, s), "duplicates")
}

func TestSecondRedeliveryOnOneConnectionIsADuplicate(t *testing.T) {
	pub := &pubLedger{}
	pub.sent(0)
	pub.ack(0)
	s := newSubLedger(func(_ uint16, seq int64) bool { return pub.wrote(seq) })
	s.connected(true, false)
	s.record(0, 0, false)
	s.connected(false, true)
	s.connected(false, true)
	s.record(0, 0, true)
	wantPass(t, judgeOne(1, pub.snapshot(), s.snapshot()))
	s.record(0, 0, true)
	v := judgeOne(1, pub.snapshot(), s.snapshot())
	wantFail(t, v, "1 duplicates")
	if v.SubReports[0].Redelivered != 1 || v.SubReports[0].Received != 3 {
		t.Fatalf("report: %+v", v.SubReports[0])
	}
}

func TestFirstCopyArrivingAsRedeliveryIsNotADuplicate(t *testing.T) {
	p, s := completeRun(100)
	s.Seen[0][10] = seqCount{Redelivered: 1}
	for _, qos := range []int{1, 2} {
		v := judgeOne(qos, p, s)
		wantPass(t, v)
		if v.TotalDups != 0 || v.SubReports[0].Redelivered != 0 {
			t.Fatalf("qos %d: dups %d redelivered %d, want 0 and 0", qos, v.TotalDups, v.SubReports[0].Redelivered)
		}
	}
}

func TestMessageFromOutsideTheRunFails(t *testing.T) {
	for _, qos := range []int{0, 1, 2} {
		p, s := completeRun(100)
		s.Seen[0] = append(s.Seen[0], seqCount{Fresh: 1})
		wantFail(t, judgeOne(qos, p, s), "1 messages no publisher of this run")

		p, s = completeRun(100)
		s.Seen = append(s.Seen, []seqCount{{Fresh: 1}})
		wantFail(t, judgeOne(qos, p, s), "no publisher of this run")

		p, s = completeRun(100)
		s.Unknown = 2
		wantFail(t, judgeOne(qos, p, s), "2 messages no publisher of this run")
	}
}

func TestSubscriberLedgerCountsWhatNoPublisherWrote(t *testing.T) {
	pub := &pubLedger{}
	pub.sent(0)
	s := newSubLedger(func(pubID uint16, seq int64) bool { return pubID == 0 && pub.wrote(seq) })
	s.record(0, 0, false)
	s.record(0, 1<<40, false)
	s.record(3, 0, false)
	s.record(0, -1, false)
	s.recordUnknown()
	rec := s.snapshot()
	if rec.Unknown != 4 || len(rec.Seen) != 1 || len(rec.Seen[0]) != 1 {
		t.Fatalf("unknown %d, seen %v", rec.Unknown, rec.Seen)
	}
}

func TestNothingPublishedFails(t *testing.T) {
	wantFail(t, judge(runRecord{QoS: 1, Pubs: []pubRecord{{}}, Subs: []subRecord{{}}}), "nothing was published")
}

func TestRunThatBarelyMovedFails(t *testing.T) {
	p, s := completeRun(100)
	run := runRecord{QoS: 1, Pubs: []pubRecord{p}, Subs: []subRecord{s}, MinPublished: 100}
	wantPass(t, judge(run))
	run.MinPublished = 101
	wantFail(t, judge(run), "under the floor of 101")
}

func TestQoS0ToleratesLossDownToTheThreshold(t *testing.T) {
	p, s := completeRun(100)
	for seq := 0; seq < 5; seq++ {
		s.Seen[0][seq] = seqCount{}
	}
	wantPass(t, judgeOne(0, p, s))
	s.Seen[0][5] = seqCount{}
	wantFail(t, judgeOne(0, p, s), "under 95%")
}

func TestQoS0ThresholdIsPerSubscriber(t *testing.T) {
	p, full := completeRun(100)
	_, short := completeRun(100)
	for seq := 0; seq < 10; seq++ {
		short.Seen[0][seq] = seqCount{}
	}
	v := judge(runRecord{QoS: 0, Pubs: []pubRecord{p}, Subs: []subRecord{full, full, short}, MinQoS0Pct: 95})
	wantFail(t, v, "subscriber 2 received 90")
	if len(v.Failures) != 1 {
		t.Fatalf("failures: %v", v.Failures)
	}
}

func TestDeliveryAtAnotherQoSFails(t *testing.T) {
	p, s := completeRun(100)
	s.WrongQoS = 1
	wantFail(t, judgeOne(1, p, s), "another QoS")
}

func TestRefusedSubscriptionFails(t *testing.T) {
	p, s := completeRun(100)
	s.Faults = []string{"asked for QoS 1, SUBACK says [0]"}
	wantFail(t, judgeOne(1, p, s), "SUBACK says")
}

func TestReconnectFailsOnlyWhenAsked(t *testing.T) {
	p, s := completeRun(100)
	s.Reconnects = 1
	run := runRecord{QoS: 1, Pubs: []pubRecord{p}, Subs: []subRecord{s}}
	v := judge(run)
	wantPass(t, v)
	if v.SubReports[0].Reconnects != 1 {
		t.Fatalf("reconnects %d, want 1", v.SubReports[0].Reconnects)
	}
	run.FailOnReconnect = true
	wantFail(t, judge(run), "reconnected 1 times")
}

func TestStrandedMessageFailsAndIsNotCalledLost(t *testing.T) {
	p, s := completeRun(100)
	s.Seen[0][99] = seqCount{Fresh: 1, AfterProbe: true}
	v := judgeOne(1, p, s)
	wantFail(t, v, "only after the subscriber reconnected")
	if v.TotalLost != 0 || v.TotalStranded != 1 {
		t.Fatalf("lost %d stranded %d, want 0 and 1", v.TotalLost, v.TotalStranded)
	}
}

func TestCutOffDrainIsIncompleteNotLoss(t *testing.T) {
	p, s := completeRun(100)
	s.Seen[0] = s.Seen[0][:90]
	run := runRecord{QoS: 1, Pubs: []pubRecord{p}, Subs: []subRecord{s}, Incomplete: "the drain was cut off"}
	v := judge(run)
	wantFail(t, v, "incomplete: 10 acknowledged publishes outstanding")
	if v.TotalLost != 0 || v.TotalOutstanding != 10 || v.SubReports[0].Outstanding != 10 {
		t.Fatalf("lost %d outstanding %d, want 0 and 10", v.TotalLost, v.TotalOutstanding)
	}
	for _, f := range v.Failures {
		if strings.Contains(f, "not delivered") {
			t.Fatalf("cut-off drain reported as loss: %v", v.Failures)
		}
	}
}

func TestAbortedRunFails(t *testing.T) {
	p, s := completeRun(100)
	run := runRecord{QoS: 1, Pubs: []pubRecord{p}, Subs: []subRecord{s}, Aborted: "interrupted by a signal"}
	wantFail(t, judge(run), "interrupted")
}

func testDrainer(qos int, n int) (drainer, *subLedger) {
	pub := &pubLedger{}
	for seq := int64(0); seq < int64(n); seq++ {
		pub.sent(seq)
		pub.ack(seq)
	}
	s := newSubLedger(func(_ uint16, seq int64) bool { return pub.wrote(seq) })
	return drainer{
		qos:        qos,
		pubs:       []pubRecord{pub.snapshot()},
		subs:       []*subLedger{s},
		probe:      make(chan struct{}),
		poll:       time.Millisecond,
		settle:     10 * time.Millisecond,
		quiescence: 30 * time.Millisecond,
		maxWait:    time.Minute,
	}, s
}

func TestDrainEndsWhenEveryAcknowledgedPublishIsDelivered(t *testing.T) {
	d, s := testDrainer(1, 3)
	for seq := int64(0); seq < 3; seq++ {
		s.record(0, seq, false)
	}
	d.quiescence = time.Minute
	start := time.Now()
	incomplete, aborted := d.run(context.Background())
	if incomplete != "" || aborted != "" {
		t.Fatalf("incomplete %q aborted %q", incomplete, aborted)
	}
	if time.Since(start) >= d.quiescence {
		t.Fatal("a delivered run waited for quiescence")
	}
}

func TestCopyBehindTheLastMessageIsStillCounted(t *testing.T) {
	d, s := testDrainer(1, 3)
	d.settle = 200 * time.Millisecond
	for seq := int64(0); seq < 3; seq++ {
		s.record(0, seq, false)
	}
	go func() {
		time.Sleep(20 * time.Millisecond)
		s.record(0, 2, false)
	}()
	d.run(context.Background())
	wantFail(t, judgeOne(1, d.pubs[0], s.snapshot()), "1 duplicates")
}

func TestDrainDoesNotWaitForAnUnacknowledgedPublish(t *testing.T) {
	d, s := testDrainer(1, 3)
	d.pubs[0].Acked[2] = false
	s.record(0, 0, false)
	s.record(0, 1, false)
	if !d.delivered() {
		t.Fatal("an unacknowledged publish held up the drain")
	}
}

func TestQuietDrainProbesOnceAndMarksWhatArrivesAfter(t *testing.T) {
	d, s := testDrainer(1, 3)
	s.record(0, 0, false)
	s.connected(true, false)
	go func() {
		<-d.probe
		s.record(0, 2, false)
		s.connected(false, true)
		s.record(0, 1, true)
	}()
	incomplete, aborted := d.run(context.Background())
	if incomplete != "" || aborted != "" {
		t.Fatalf("incomplete %q aborted %q", incomplete, aborted)
	}
	rec := s.snapshot()
	if rec.Seen[0][0].AfterProbe || !rec.Seen[0][1].AfterProbe || rec.Seen[0][2].AfterProbe {
		t.Fatalf("after-probe marks: %+v", rec.Seen[0])
	}
	v := judgeOne(1, d.pubs[0], rec)
	if v.TotalStranded != 1 || v.TotalLost != 0 {
		t.Fatalf("stranded %d lost %d, want 1 and 0", v.TotalStranded, v.TotalLost)
	}
}

func TestDrainIsCutOffWhileMessagesKeepArriving(t *testing.T) {
	for _, qos := range []int{0, 1} {
		d, s := testDrainer(qos, 3)
		d.quiescence, d.maxWait = time.Minute, 100*time.Millisecond
		stop := make(chan struct{})
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
					s.record(0, 0, false)
					time.Sleep(time.Millisecond)
				}
			}
		}()
		incomplete, _ := d.run(context.Background())
		close(stop)
		if !strings.Contains(incomplete, "cut off") {
			t.Fatalf("qos %d: incomplete %q, want the cut-off", qos, incomplete)
		}
	}
}

func TestInterruptedDrainAborts(t *testing.T) {
	d, _ := testDrainer(1, 3)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, aborted := d.run(ctx); aborted == "" {
		t.Fatal("an interrupted drain was not reported")
	}
}
