package db_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/bo0tzz/pgmqtt/internal/db"
	"github.com/bo0tzz/pgmqtt/internal/db/dbtest"
)

func TestTopicHashMigrationKeepsExistingRows(t *testing.T) {
	t.Parallel()
	pool := dbtest.EmptyPool(t)
	ctx := context.Background()

	if err := db.MigrateToForTest(ctx, pool, "0022_deliveries_message_id_idx"); err != nil {
		t.Fatalf("migrate to 0022: %v", err)
	}
	var hasHash bool
	if err := pool.QueryRow(ctx, `SELECT to_regproc('mqtt_topic_hash') IS NOT NULL`).Scan(&hasHash); err != nil {
		t.Fatal(err)
	}
	if hasHash {
		t.Fatal("database is already past 0022")
	}

	// As long as a btree entry on the text allows, and with what bytea
	// input syntax would take for escapes.
	topics := []string{"a/b", `esc/\x41`, "esc/A", `esc/a\b`, "long/" + strings.Repeat("x", 2000), "ünï/côdé"}
	if _, err := pool.Exec(ctx, `
		INSERT INTO sessions (client_id, protocol_version, clean_start) VALUES ('c1', 5, false), ('c2', 4, false)`); err != nil {
		t.Fatalf("insert sessions: %v", err)
	}
	for i, tp := range topics {
		if _, err := pool.Exec(ctx, `INSERT INTO retained (topic, payload, qos) VALUES ($1, $2, 1)`, tp, []byte(tp)); err != nil {
			t.Fatalf("insert retained %q: %v", tp, err)
		}
		for _, client := range []string{"c1", "c2"} {
			if _, err := pool.Exec(ctx, `
				INSERT INTO subscriptions (client_id, topic_filter, qos, subscription_id) VALUES ($1, $2, 1, $3)`, client, tp, i+1); err != nil {
				t.Fatalf("insert subscription %q: %v", tp, err)
			}
		}
	}
	// An install whose keys do not have the default names.
	for _, stmt := range []string{
		`ALTER TABLE retained RENAME CONSTRAINT retained_pkey TO retained_old_key`,
		`ALTER TABLE subscriptions RENAME CONSTRAINT subscriptions_pkey TO subscriptions_old_key`,
	} {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	if err := db.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	for i, tp := range topics {
		want := sha256.Sum256([]byte(tp))

		var payload, hash []byte
		if err := pool.QueryRow(ctx, `SELECT payload, topic_hash FROM retained WHERE topic=$1`, tp).Scan(&payload, &hash); err != nil {
			t.Fatalf("retained %q: %v", tp, err)
		}
		if string(payload) != tp {
			t.Errorf("retained %q: payload changed", tp)
		}
		if !bytes.Equal(hash, want[:]) {
			t.Errorf("retained %q: topic_hash is not the SHA-256 of the topic", tp)
		}

		rows, err := pool.Query(ctx, `SELECT subscription_id, filter_hash FROM subscriptions WHERE topic_filter=$1`, tp)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for rows.Next() {
			var subID int
			if err := rows.Scan(&subID, &hash); err != nil {
				t.Fatal(err)
			}
			n++
			if subID != i+1 {
				t.Errorf("subscription %q: subscription_id = %d, want %d", tp, subID, i+1)
			}
			if !bytes.Equal(hash, want[:]) {
				t.Errorf("subscription %q: filter_hash is not the SHA-256 of the filter", tp)
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		if n != 2 {
			t.Errorf("subscription %q: %d rows, want 2", tp, n)
		}
	}

	keys := map[string]string{}
	rows, err := pool.Query(ctx, `
		SELECT conrelid::regclass::text, conname || ' ' || pg_get_constraintdef(oid)
		  FROM pg_constraint
		 WHERE contype = 'p' AND conrelid IN ('retained'::regclass, 'subscriptions'::regclass)`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var table, def string
		if err := rows.Scan(&table, &def); err != nil {
			t.Fatal(err)
		}
		keys[table] = def
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if got, want := keys["retained"], "retained_pkey PRIMARY KEY (topic_hash)"; got != want {
		t.Errorf("retained key: %q, want %q", got, want)
	}
	if got, want := keys["subscriptions"], "subscriptions_pkey PRIMARY KEY (client_id, filter_hash)"; got != want {
		t.Errorf("subscriptions key: %q, want %q", got, want)
	}

	for _, col := range []struct{ table, name string }{
		{"retained", "topic"}, {"retained", "topic_hash"},
		{"subscriptions", "client_id"}, {"subscriptions", "topic_filter"}, {"subscriptions", "filter_hash"},
	} {
		var notNull bool
		var generated string
		if err := pool.QueryRow(ctx, `
			SELECT attnotnull, attgenerated::text FROM pg_attribute
			 WHERE attrelid = $1::regclass AND attname = $2`, col.table, col.name).Scan(&notNull, &generated); err != nil {
			t.Fatalf("%s.%s: %v", col.table, col.name, err)
		}
		if !notNull {
			t.Errorf("%s.%s is nullable", col.table, col.name)
		}
		if isHash := strings.HasSuffix(col.name, "_hash"); isHash && generated != "s" {
			t.Errorf("%s.%s: attgenerated = %q, want a stored generated column", col.table, col.name, generated)
		}
	}

	if _, err := pool.Exec(ctx, `INSERT INTO retained (topic, payload, qos) VALUES ('a/b', 'dup', 0)`); err == nil {
		t.Error("a second retained row for one topic was accepted")
	}
	if _, err := pool.Exec(ctx, `INSERT INTO subscriptions (client_id, topic_filter, qos) VALUES ('c1', 'a/b', 0)`); err == nil {
		t.Error("a second subscription of one client to one filter was accepted")
	}
}
