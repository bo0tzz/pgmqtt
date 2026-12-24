-- A btree entry holds at most 2704 bytes, which a long topic that does
-- not compress exceeds, so subscriptions and retained are keyed on a
-- SHA-256 of the filter/topic text instead of on the text.
--
-- mqtt_topic_hash must never change what it returns: the stored columns
-- and their indexes are not recomputed when the function is replaced.
-- It hashes convert_to(t), not t::bytea, which would parse backslash
-- escapes. It is declared IMMUTABLE, as a generated column requires,
-- although convert_to is only STABLE (a conversion can in principle be
-- redefined); to UTF8 from a UTF8 database it is a copy.
CREATE OR REPLACE FUNCTION mqtt_topic_hash(t TEXT)
RETURNS BYTEA LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE AS $$
BEGIN
    RETURN sha256(convert_to(t, 'UTF8'));
END$$;

-- Same order as a retained publish takes its locks (retained, then
-- subscriptions), so the migration cannot deadlock with one.
LOCK TABLE retained IN ACCESS EXCLUSIVE MODE;
LOCK TABLE subscriptions IN ACCESS EXCLUSIVE MODE;

-- STORED is spelled out: Postgres 18 makes a generated column VIRTUAL by
-- default, and a virtual column cannot be indexed.
ALTER TABLE retained
    ADD COLUMN topic_hash BYTEA GENERATED ALWAYS AS (mqtt_topic_hash(topic)) STORED;

ALTER TABLE subscriptions
    ADD COLUMN filter_hash BYTEA GENERATED ALWAYS AS (mqtt_topic_hash(topic_filter)) STORED;

-- The primary keys are looked up rather than named: nothing guarantees
-- an install still has the default constraint names.
DO $$
DECLARE
    c NAME;
BEGIN
    SELECT conname INTO c FROM pg_constraint
     WHERE conrelid = 'retained'::regclass AND contype = 'p';
    IF c IS NOT NULL THEN
        EXECUTE format('ALTER TABLE retained DROP CONSTRAINT %I', c);
    END IF;
    SELECT conname INTO c FROM pg_constraint
     WHERE conrelid = 'subscriptions'::regclass AND contype = 'p';
    IF c IS NOT NULL THEN
        EXECUTE format('ALTER TABLE subscriptions DROP CONSTRAINT %I', c);
    END IF;
END$$;

ALTER TABLE retained ADD CONSTRAINT retained_pkey PRIMARY KEY (topic_hash);
ALTER TABLE subscriptions ADD CONSTRAINT subscriptions_pkey PRIMARY KEY (client_id, filter_hash);
