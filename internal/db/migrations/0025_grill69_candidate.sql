-- Candidate for #69, not for merging as is.

-- A broker writes a new epoch each time it takes its advisory lock, so a
-- janitor can tell that the lock was held between two probes that both
-- found it free.
CREATE SEQUENCE IF NOT EXISTS broker_lock_epoch_seq;
CREATE TABLE IF NOT EXISTS broker_locks (
    broker_id UUID PRIMARY KEY,
    epoch     BIGINT NOT NULL,
    taken_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- A session's generation changes whenever its state is discarded, and a
-- delivery carries the generation of the session it was queued for.
CREATE SEQUENCE IF NOT EXISTS session_generation_seq;
ALTER TABLE sessions ADD COLUMN IF NOT EXISTS generation BIGINT NOT NULL DEFAULT nextval('session_generation_seq');
ALTER TABLE deliveries ADD COLUMN IF NOT EXISTS session_generation BIGINT;

CREATE OR REPLACE FUNCTION mqtt_publish(
    p_topic         TEXT,
    p_payload       BYTEA,
    p_qos           SMALLINT,
    p_retain        BOOLEAN,
    p_properties    JSONB,
    p_publisher     TEXT,
    p_max_queued    INT DEFAULT 0
) RETURNS TABLE (msg_id BIGINT, broker_ids UUID[], overflow_clients TEXT[], delivered_count BIGINT) AS $$
DECLARE
    v_msg_id  BIGINT;
    v_brokers UUID[];
    v_overflow TEXT[];
    v_delivered BIGINT;
    v_expires TIMESTAMPTZ;
    v_me BIGINT;
BEGIN
    v_me := COALESCE((p_properties->>'me')::bigint, 0);
    IF v_me > 0 THEN
        v_expires := now() + make_interval(secs => v_me);
    END IF;

    INSERT INTO messages(topic, payload, qos, retain, properties, publisher_client_id, expires_at)
    VALUES (p_topic, p_payload, p_qos, p_retain, p_properties, p_publisher, v_expires)
    RETURNING id INTO v_msg_id;

    WITH matches AS (
        SELECT DISTINCT ON (s.client_id)
               s.client_id,
               sess.broker_id,
               sess.connected,
               sess.generation,
               LEAST(s.qos, p_qos)::smallint AS deliver_qos
          FROM subscriptions s
          JOIN sessions sess USING (client_id)
         WHERE mqtt_topic_match(s.topic_filter, p_topic)
           AND NOT (s.no_local AND p_publisher IS NOT NULL AND s.client_id = p_publisher)
         ORDER BY s.client_id, s.qos DESC
    ),
    wanted AS (
        SELECT * FROM matches m WHERE m.deliver_qos > 0 OR m.connected
    ),
    pending AS (
        SELECT w.client_id,
               (p_max_queued > 0 AND EXISTS (
                    SELECT 1 FROM deliveries d
                     WHERE d.client_id = w.client_id
                       AND d.state IN (0, 1, 2)
                       AND (d.qos > 0) = (w.deliver_qos > 0)
                     OFFSET (p_max_queued - 1) LIMIT 1
                )) AS over_cap
          FROM wanted w
    ),
    inserted AS (
        INSERT INTO deliveries (client_id, message_id, qos, state, session_generation)
        SELECT w.client_id, v_msg_id, w.deliver_qos, 0, w.generation
          FROM wanted w
          JOIN pending p ON p.client_id = w.client_id
         WHERE NOT p.over_cap
        RETURNING client_id
    )
    SELECT
        array_agg(DISTINCT w.broker_id) FILTER (WHERE w.broker_id IS NOT NULL
                                                   AND w.client_id IN (SELECT client_id FROM inserted)),
        array_agg(DISTINCT w.client_id) FILTER (WHERE w.client_id IN (SELECT pp.client_id FROM pending pp WHERE pp.over_cap)),
        (SELECT count(*) FROM inserted)
      INTO v_brokers, v_overflow, v_delivered
      FROM wanted w;

    msg_id := v_msg_id;
    broker_ids := COALESCE(v_brokers, '{}'::uuid[]);
    overflow_clients := COALESCE(v_overflow, '{}'::text[]);
    delivered_count := COALESCE(v_delivered, 0);
    RETURN NEXT;
END;
$$ LANGUAGE plpgsql;
