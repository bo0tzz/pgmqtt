-- A broker writes a new epoch each time it takes its advisory lock, so
-- that a janitor can tell the lock was held between two probes that both
-- found it free.
--
-- A free lock on every probe for the whole grace was taken to mean the
-- broker had been without it for that long, and so had given up. A broker
-- that could not reach Postgres for a while, held its lock again for a
-- second between two probes and then lost it once more looked the same,
-- and was reaped inside its second deadline with its clients connected.
-- The janitor now also needs the epoch to be the same on every probe of
-- the grace, and again once it holds the lock itself.
--
-- The sequence makes an epoch unique across brokers and across a row
-- that is deleted and written again. 0 is never issued: it is what a
-- reader uses for "no row".
--
-- Rolling upgrade: a broker from before this migration writes no row and
-- its janitor reads none. It is judged, and judges, by the lock alone, as
-- before.
CREATE SEQUENCE broker_lock_epoch_seq;

CREATE TABLE broker_locks (
    broker_id UUID PRIMARY KEY,
    epoch     BIGINT NOT NULL,
    taken_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
