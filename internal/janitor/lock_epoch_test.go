package janitor_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
	"github.com/bo0tzz/pgmqtt/internal/janitor"
)

// writeLockEpoch stands in for broker's listener taking its lock: it gives
// broker a new epoch, taken at the given age, and returns it.
func writeLockEpoch(t *testing.T, mh *enginetest.MultiHarness, broker uuid.UUID, age time.Duration) int64 {
	t.Helper()
	var epoch int64
	if err := mh.Pool.QueryRow(context.Background(), `
		INSERT INTO broker_locks(broker_id, epoch, taken_at)
		VALUES ($1, nextval('broker_lock_epoch_seq'), now() - make_interval(secs => $2))
		ON CONFLICT (broker_id) DO UPDATE SET epoch = EXCLUDED.epoch, taken_at = EXCLUDED.taken_at
		RETURNING epoch
	`, broker, age.Seconds()).Scan(&epoch); err != nil {
		t.Fatalf("write lock epoch: %v", err)
	}
	return epoch
}

func hasLockEpoch(t *testing.T, mh *enginetest.MultiHarness, broker uuid.UUID) bool {
	t.Helper()
	var n int
	if err := mh.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM broker_locks WHERE broker_id = $1`, broker).Scan(&n); err != nil {
		t.Fatalf("read broker_locks: %v", err)
	}
	return n == 1
}

// TestJanitorGraceRestartsWhenLockEpochChanges: a peer that took its lock
// back and lost it again between two probes has a new epoch, and every
// probe found its lock free. It is owed a full grace from the first probe
// that read the new epoch.
func TestJanitorGraceRestartsWhenLockEpochChanges(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	startListener(t, mh)
	peer := uuid.New()
	seedSessionOwnedBy(t, mh, "epoch-ghost", peer)
	writeLockEpoch(t, mh, peer, 0)

	_, _, pass := fakeClockJanitor(t, mh, "epoch-ghost")
	if s := pass(janitor.DeadBrokerGrace - 2*probeStep); !s.owned() {
		t.Fatalf("reaped inside the grace: %+v", s)
	}

	writeLockEpoch(t, mh, peer, 0)
	if s := pass(probeStep + janitor.DeadBrokerGrace - time.Second); !s.owned() {
		t.Fatalf("reaped on the clock from before the lock was re-held: %+v", s)
	}
	if s := pass(probeStep); s.brokerID != nil || s.connected {
		t.Fatalf("not reaped after a full grace on one epoch: %+v", s)
	}
	if hasLockEpoch(t, mh, peer) {
		t.Errorf("the reaper left the dead broker's lock epoch behind")
	}
}

// TestJanitorGraceCountsBrokerWithoutLockEpoch: a broker from before
// broker_locks has no epoch. It is still reaped, on the lock alone.
func TestJanitorGraceCountsBrokerWithoutLockEpoch(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	startListener(t, mh)
	seedSessionOwnedBy(t, mh, "old-ghost", uuid.New())

	_, _, pass := fakeClockJanitor(t, mh, "old-ghost")
	if s := pass(janitor.DeadBrokerGrace + probeStep); s.brokerID != nil || s.connected {
		t.Fatalf("broker without a lock epoch not reaped after the grace: %+v", s)
	}
}

// TestReapStandsDownWhenEpochChangedAfterLastProbe: the last probe of a
// grace reads the epoch from a snapshot older than its try-lock, so the
// broker can have taken its lock back, written a new epoch and lost the
// lock again without that probe knowing. The reap reads the epoch once
// more under the broker's lock and must not go ahead on a different one.
func TestReapStandsDownWhenEpochChangedAfterLastProbe(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	startListener(t, mh)
	peer := uuid.New()
	seedSessionOwnedBy(t, mh, "overtaken-ghost", peer)
	probed := writeLockEpoch(t, mh, peer, 0)
	current := writeLockEpoch(t, mh, peer, 0)

	jt := janitor.New(mh.Pool, mh.Pods[0].Engine, warnLogger())
	ctx := context.Background()

	claimed, err := jt.ReapBrokerForTest(ctx, peer, probed)
	if err != nil {
		t.Fatalf("reap: %v", err)
	}
	if claimed {
		t.Errorf("reaped a broker whose epoch changed after the last probe")
	}
	if s := readSession(t, mh, "overtaken-ghost"); !s.owned() {
		t.Fatalf("session ended by a reap that had to stand down: %+v", s)
	}
	if n := countRetained(t, mh, "lwt/overtaken-ghost"); n != 0 {
		t.Fatalf("will published by a reap that had to stand down")
	}
	if !hasLockEpoch(t, mh, peer) {
		t.Errorf("a reap that stood down deleted the broker's lock epoch")
	}
	// The reaper's hold on the broker's lock must be gone again, or the
	// broker could never take it back.
	release := holdBrokerLock(t, mh, peer)
	release()

	claimed, err = jt.ReapBrokerForTest(ctx, peer, current)
	if err != nil || !claimed {
		t.Fatalf("reap on the current epoch: claimed=%v err=%v", claimed, err)
	}
	if s := readSession(t, mh, "overtaken-ghost"); s.brokerID != nil || s.connected {
		t.Fatalf("not reaped on the current epoch: %+v", s)
	}
}

func countRetained(t *testing.T, mh *enginetest.MultiHarness, topic string) int {
	t.Helper()
	var n int
	if err := mh.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM retained WHERE topic = $1`, topic).Scan(&n); err != nil {
		t.Fatalf("read retained: %v", err)
	}
	return n
}

// TestSweepBrokerLocks: a lock epoch goes once its broker has been gone
// for a day, and only then.
func TestSweepBrokerLocks(t *testing.T) {
	t.Parallel()
	mh := enginetest.NewMultiHarness(t, 1, nil)
	startListener(t, mh)
	const old = 25 * time.Hour

	gone := uuid.New()
	writeLockEpoch(t, mh, gone, old)

	recent := uuid.New()
	writeLockEpoch(t, mh, recent, 23*time.Hour)

	running := uuid.New()
	writeLockEpoch(t, mh, running, old)
	holdBrokerLock(t, mh, running)

	owner := uuid.New()
	writeLockEpoch(t, mh, owner, old)
	seedSessionOwnedBy(t, mh, "sweep-ghost", owner)

	jt := janitor.New(mh.Pool, mh.Pods[0].Engine, warnLogger())
	if err := jt.Tick(context.Background()); err != nil {
		t.Fatalf("tick: %v", err)
	}

	if hasLockEpoch(t, mh, gone) {
		t.Errorf("epoch of a broker gone for over a day was kept")
	}
	if !hasLockEpoch(t, mh, recent) {
		t.Errorf("epoch taken under a day ago was deleted")
	}
	if !hasLockEpoch(t, mh, running) {
		t.Errorf("epoch of a broker that holds its lock was deleted")
	}
	if !hasLockEpoch(t, mh, owner) {
		t.Errorf("epoch of a broker that still owns a session was deleted")
	}
	if !hasLockEpoch(t, mh, mh.Pods[0].BrokerID) {
		t.Errorf("this broker's own epoch was deleted")
	}
}
