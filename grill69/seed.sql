\set ON_ERROR_STOP 1
TRUNCATE deliveries, messages, subscriptions, sessions RESTART IDENTITY CASCADE;
INSERT INTO sessions(client_id, broker_id, connected, protocol_version, clean_start, expiry_interval)
SELECT 'client-' || g, CASE WHEN g > 200 THEN '00000000-0000-0000-0000-00000000000' || (g % 3 + 1) END::uuid,
       g > 200, 5, false, 86400
  FROM generate_series(1, 2000) g;
INSERT INTO subscriptions(client_id, topic_filter, qos)
SELECT 'client-' || g, 'site/' || (g % 50) || '/+/' || k || '/#', 1
  FROM generate_series(1, 2000) g, generate_series(1, 5) k;
INSERT INTO messages(topic, payload, qos, retain, created_at)
SELECT 'site/' || (g % 50) || '/dev/' || (g % 5 + 1) || '/state', decode(repeat('ab', 100), 'hex'), 1, false,
       now() - (:nmsg - g) * (interval '2 hours' / :nmsg)
  FROM generate_series(1, :nmsg) g;
-- backlog held by the 200 offline sessions, plus a thin live tail for connected ones
INSERT INTO deliveries(client_id, message_id, qos, state, created_at)
SELECT 'client-' || (1 + (g % 200)), 1 + (g / 5) % :nmsg, 1, 0,
       now() - (:ndel - g) * (interval '2 hours' / :ndel)
  FROM generate_series(1, :ndel) g;
INSERT INTO deliveries(client_id, message_id, qos, state, packet_id, created_at)
SELECT 'client-' || g, :nmsg, 1, 1, 1, now() FROM generate_series(201, 2000) g;
INSERT INTO deliveries(client_id, message_id, qos, state, created_at)
SELECT 'gone-' || (g % 20), 1 + g, 1, 0, now() - interval '1 hour' FROM generate_series(1, 300) g;
VACUUM ANALYZE;
