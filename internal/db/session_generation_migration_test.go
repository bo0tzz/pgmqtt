package db_test

import (
	"context"
	"testing"

	"github.com/bo0tzz/pgmqtt/internal/db"
	"github.com/bo0tzz/pgmqtt/internal/db/dbtest"
)

// TestSessionGenerationMigrationOnExistingRows: sessions that exist get a
// generation each, deliveries that exist get none (the broker delivers
// those), and from then on a publish tags what it queues.
func TestSessionGenerationMigrationOnExistingRows(t *testing.T) {
	t.Parallel()
	pool := dbtest.EmptyPool(t)
	ctx := context.Background()

	if err := db.MigrateToForTest(ctx, pool, "0024_will_retry_at"); err != nil {
		t.Fatalf("migrate to 0024: %v", err)
	}
	for _, stmt := range []string{
		`INSERT INTO sessions (client_id, protocol_version, clean_start) VALUES ('c1', 5, false), ('c2', 5, false), ('c3', 4, false)`,
		`INSERT INTO subscriptions (client_id, topic_filter, qos) VALUES ('c1', 'a/#', 1), ('c2', 'a/#', 1)`,
		`SELECT mqtt_publish('a/before', 'm'::bytea, 1::smallint, false, NULL, 'pub', 0)`,
	} {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	if err := db.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	var sessions, generations int
	if err := pool.QueryRow(ctx, `SELECT count(*), count(DISTINCT generation) FROM sessions`).Scan(&sessions, &generations); err != nil {
		t.Fatal(err)
	}
	if sessions != 3 || generations != 3 {
		t.Errorf("%d sessions carry %d different generations, want 3 and 3", sessions, generations)
	}
	var untagged int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM deliveries WHERE session_generation IS NULL`).Scan(&untagged); err != nil {
		t.Fatal(err)
	}
	if untagged != 2 {
		t.Errorf("%d deliveries from before the migration have no generation, want 2", untagged)
	}

	// As a broker of the previous version inserts a session.
	if _, err := pool.Exec(ctx, `
		INSERT INTO sessions (client_id, protocol_version, clean_start) VALUES ('c4', 5, false)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO subscriptions (client_id, topic_filter, qos) VALUES ('c4', 'a/#', 1)`); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(DISTINCT generation) FROM sessions`).Scan(&generations); err != nil {
		t.Fatal(err)
	}
	if generations != 4 {
		t.Errorf("a session inserted without naming the column shares a generation: %d different ones among 4", generations)
	}
	if _, err := pool.Exec(ctx, `SELECT mqtt_publish('a/after', 'm'::bytea, 1::smallint, false, NULL, 'pub', 0)`); err != nil {
		t.Fatal(err)
	}
	var queued, tagged int
	if err := pool.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE d.session_generation = s.generation)
		  FROM deliveries d
		  JOIN messages m ON m.id = d.message_id
		  JOIN sessions s ON s.client_id = d.client_id
		 WHERE m.topic = 'a/after'`).Scan(&queued, &tagged); err != nil {
		t.Fatal(err)
	}
	if queued != 3 || tagged != 3 {
		t.Errorf("after the migration a publish queued %d deliveries, %d with their session's generation; want 3 and 3", queued, tagged)
	}
}
