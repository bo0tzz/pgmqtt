package janitor_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/bo0tzz/pgmqtt/internal/engine/enginetest"
	"github.com/bo0tzz/pgmqtt/internal/janitor"
)

// TestGrill69ReapDuration times one inline reap of a broker that owned
// 2000 sessions with wills, each will matching 20 subscribers. For as long
// as it runs, this janitor fires no due wills and expires no sessions.
func TestGrill69ReapDuration(t *testing.T) {
	mh := enginetest.NewMultiHarness(t, 1, nil)
	ctx := context.Background()
	dead := uuid.New()
	if _, err := mh.Pool.Exec(ctx, `
		INSERT INTO sessions(client_id, broker_id, connected, protocol_version, clean_start,
		    will_topic, will_payload, will_qos, will_retain)
		SELECT 'reap-' || g, $1, true, 5, false, 'lwt/' || g, 'died', 1, true
		  FROM generate_series(1, 2000) g`, dead); err != nil {
		t.Fatal(err)
	}
	if _, err := mh.Pool.Exec(ctx, `
		INSERT INTO sessions(client_id, connected, protocol_version, clean_start)
		SELECT 'watch-' || g, false, 5, false FROM generate_series(1, 20) g`); err != nil {
		t.Fatal(err)
	}
	if _, err := mh.Pool.Exec(ctx, `
		INSERT INTO subscriptions(client_id, topic_filter, qos)
		SELECT 'watch-' || g, 'lwt/#', 1 FROM generate_series(1, 20) g`); err != nil {
		t.Fatal(err)
	}
	jt := janitor.New(mh.Pool, mh.Pods[0].Engine, warnLogger())
	jt.SetDeadBrokerGrace(0)
	start := time.Now()
	claimed, err := jt.HandleDeadBrokerForTest(ctx, dead)
	if err != nil || !claimed {
		t.Fatalf("reap: claimed=%v err=%v", claimed, err)
	}
	fmt.Printf("grill69: reaping 2000 sessions took %s\n", time.Since(start))
}
