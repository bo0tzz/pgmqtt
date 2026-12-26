-- sessions.generation names one session: it changes whenever the
-- session's state is discarded while its row stays (Clean Start, a
-- CONNECT onto an expired session, a row kept only for its will).
--
-- It comes from a sequence and not from a counter in the row: a row
-- that is deleted and inserted again would count from 1 again, and match
-- what was queued for the first session of that client id.
--
-- The default is volatile, so this rewrites sessions (as 0012 did):
-- every existing row gets a value of its own. A broker of the previous
-- version never names the column and its new rows get the default.
CREATE SEQUENCE IF NOT EXISTS session_generation_seq;
ALTER TABLE sessions
    ADD COLUMN IF NOT EXISTS generation BIGINT NOT NULL DEFAULT nextval('session_generation_seq');
