\timing on
\echo == sizes
SELECT (SELECT count(*) FROM deliveries) deliveries, (SELECT count(*) FROM messages) messages,
       pg_size_pretty(pg_total_relation_size('deliveries')) del_size, pg_size_pretty(pg_total_relation_size('messages')) msg_size;
\echo == gauge: deliveries by state
SELECT state, count(*) FROM deliveries GROUP BY state;
SELECT state, count(*) FROM deliveries GROUP BY state;
\echo == gauge: count messages
SELECT count(*) FROM messages;
SELECT count(*) FROM messages;
\echo == gauge: small tables
SELECT count(*) FROM subscriptions; SELECT count(*) FROM sessions; SELECT count(*) FROM retained; SELECT count(*) FROM inbound_qos2;
\echo == estimate alternative
SELECT relname, reltuples::bigint FROM pg_class WHERE relname IN ('deliveries','messages');
\echo == orphan-delivery sweep as shipped (rolled back)
BEGIN;
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) DELETE FROM deliveries d WHERE d.created_at < now() - interval '10 minutes'
   AND NOT EXISTS (SELECT 1 FROM sessions s WHERE s.client_id = d.client_id);
ROLLBACK;
\echo == orphan-message sweep as shipped (rolled back)
BEGIN;
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) DELETE FROM messages m WHERE created_at < now() - interval '10 minutes'
   AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.message_id = m.id);
ROLLBACK;
\echo == expire_deliveries as shipped
BEGIN;
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) DELETE FROM deliveries d USING messages m WHERE m.id = d.message_id AND d.state = 0 AND m.expires_at <= now();
ROLLBACK;
\echo == find_dead_brokers candidates
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) SELECT DISTINCT broker_id FROM sessions WHERE broker_id IS NOT NULL;
\echo == sweep with an index on created_at
CREATE INDEX deliveries_created_at_idx ON deliveries(created_at);
BEGIN;
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF) DELETE FROM deliveries d WHERE d.created_at < now() - interval '10 minutes'
   AND NOT EXISTS (SELECT 1 FROM sessions s WHERE s.client_id = d.client_id);
ROLLBACK;
SELECT pg_size_pretty(pg_relation_size('deliveries_created_at_idx')) created_at_idx_size;
DROP INDEX deliveries_created_at_idx;
\echo == sweep driven by distinct client ids (skip scan over deliveries_client_state_idx)
BEGIN;
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF)
WITH RECURSIVE ids AS (
    (SELECT client_id FROM deliveries ORDER BY client_id LIMIT 1)
    UNION ALL
    SELECT (SELECT d.client_id FROM deliveries d WHERE d.client_id > ids.client_id ORDER BY d.client_id LIMIT 1)
      FROM ids WHERE ids.client_id IS NOT NULL
), gone AS (
    SELECT i.client_id FROM ids i
     WHERE i.client_id IS NOT NULL
       AND NOT EXISTS (SELECT 1 FROM sessions s WHERE s.client_id = i.client_id)
)
DELETE FROM deliveries d USING gone g
 WHERE d.client_id = g.client_id AND d.created_at < now() - interval '10 minutes';
ROLLBACK;
