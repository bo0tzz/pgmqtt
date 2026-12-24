package main

import (
	"strings"
	"testing"
)

// run builds one publisher that sent and had acknowledged seqs 0..n-1,
// and one subscriber that received each of them once.
func run(n int) (pubRecord, subRecord) {
	p := pubRecord{Sends: make([]uint16, n), Acked: make([]bool, n)}
	s := subRecord{Seen: map[uint16]map[int64]seqCount{0: {}}}
	for i := 0; i < n; i++ {
		p.Sends[i] = 1
		p.Acked[i] = true
		s.Seen[0][int64(i)] = seqCount{Fresh: 1}
	}
	return p, s
}

func judgeOne(qos int, p pubRecord, s subRecord) verdict {
	return judge(qos, []pubRecord{p}, []subRecord{s}, 95)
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
		p, s := run(100)
		wantPass(t, judgeOne(qos, p, s))
	}
}

func TestDroppedTailIsLost(t *testing.T) {
	p, s := run(100)
	for seq := int64(97); seq < 100; seq++ {
		delete(s.Seen[0], seq)
	}
	v := judgeOne(1, p, s)
	wantFail(t, v, "not delivered")
	if v.TotalLost != 3 {
		t.Fatalf("lost %d, want 3", v.TotalLost)
	}
}

func TestSubscriberThatGotNothingLosesEverything(t *testing.T) {
	p, _ := run(100)
	v := judgeOne(1, p, subRecord{})
	if v.TotalLost != 100 {
		t.Fatalf("lost %d, want 100", v.TotalLost)
	}
}

func TestUnackedPublishMayOrMayNotArrive(t *testing.T) {
	p, s := run(100)
	p.Acked[99] = false
	wantPass(t, judgeOne(1, p, s))
	delete(s.Seen[0], 99)
	v := judgeOne(1, p, s)
	wantPass(t, v)
	if v.Published != 99 || v.Unacked != 1 {
		t.Fatalf("published %d unacked %d, want 99 and 1", v.Published, v.Unacked)
	}
}

func TestADuplicateDoesNotHideALoss(t *testing.T) {
	p, s := run(100)
	delete(s.Seen[0], 50)
	s.Seen[0][51] = seqCount{Fresh: 2}
	v := judgeOne(1, p, s)
	if v.SubReports[0].Received != 100 {
		t.Fatalf("received %d, want the count to match published", v.SubReports[0].Received)
	}
	wantFail(t, v, "not delivered")
	wantFail(t, v, "duplicates")
}

func TestUnexplainedDuplicateFails(t *testing.T) {
	for _, qos := range []int{0, 1, 2} {
		p, s := run(100)
		s.Seen[0][10] = seqCount{Fresh: 2}
		wantFail(t, judgeOne(qos, p, s), "duplicates")
	}
}

func TestPublisherResendMayArriveTwice(t *testing.T) {
	for _, qos := range []int{1, 2} {
		p, s := run(100)
		p.Sends[10] = 2
		s.Seen[0][10] = seqCount{Fresh: 2}
		v := judgeOne(qos, p, s)
		wantPass(t, v)
		if v.SubReports[0].PublisherResends != 1 {
			t.Fatalf("publisher resends %d, want 1", v.SubReports[0].PublisherResends)
		}
	}
}

func TestRedeliveryOnResumeIsAllowedAtQoS1Only(t *testing.T) {
	p, s := run(100)
	s.Seen[0][10] = seqCount{Fresh: 1, Redelivered: 1}
	v := judgeOne(1, p, s)
	wantPass(t, v)
	if v.SubReports[0].Redelivered != 1 {
		t.Fatalf("redelivered %d, want 1", v.SubReports[0].Redelivered)
	}
	wantFail(t, judgeOne(2, p, s), "duplicates")
}

func TestFirstCopyArrivingAsRedeliveryIsNotADuplicate(t *testing.T) {
	p, s := run(100)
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
	p, s := run(100)
	s.Seen[0][5000] = seqCount{Fresh: 1}
	wantFail(t, judgeOne(0, p, s), "no publisher of this run")
	p, s = run(100)
	s.Seen[7] = map[int64]seqCount{0: {Fresh: 1}}
	wantFail(t, judgeOne(1, p, s), "no publisher of this run")
}

func TestNothingPublishedFails(t *testing.T) {
	wantFail(t, judge(1, []pubRecord{{}}, []subRecord{{}}, 95), "nothing was published")
}

func TestQoS0ToleratesLossDownToTheThreshold(t *testing.T) {
	p, s := run(100)
	for seq := int64(0); seq < 5; seq++ {
		delete(s.Seen[0], seq)
	}
	wantPass(t, judgeOne(0, p, s))
	delete(s.Seen[0], 5)
	wantFail(t, judgeOne(0, p, s), "under 95%")
}

func TestQoS0ThresholdIsPerSubscriber(t *testing.T) {
	p, full := run(100)
	_, short := run(100)
	for seq := int64(0); seq < 10; seq++ {
		delete(short.Seen[0], seq)
	}
	v := judge(0, []pubRecord{p}, []subRecord{full, full, short}, 95)
	wantFail(t, v, "subscriber 2 received 90")
}

func TestDeliveryAtAnotherQoSFails(t *testing.T) {
	p, s := run(100)
	s.WrongQoS = 1
	wantFail(t, judgeOne(1, p, s), "another QoS")
}

func TestDelivered(t *testing.T) {
	p, s := run(100)
	if !delivered([]pubRecord{p}, []subRecord{s}) {
		t.Fatal("complete run not reported as delivered")
	}
	delete(s.Seen[0], 99)
	if delivered([]pubRecord{p}, []subRecord{s}) {
		t.Fatal("run with a missing tail reported as delivered")
	}
	p.Acked[99] = false
	if !delivered([]pubRecord{p}, []subRecord{s}) {
		t.Fatal("an unacknowledged publish held up the drain")
	}
}
