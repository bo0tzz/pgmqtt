## Design note (grill of the fixes, 2026-12-24)

The issue said none of this was reproduced. Now it is. Three of the five findings reproduce against `main` (05f3482), one is worse than described, and one proposed fix (the `created_at` index) does not work. Probes and a candidate that makes them pass are on branch `sloppod/758d7c72-candidate` (a prototype, not for merging). A reviewer with a fresh context then tried to break the designs from the code; what it found is folded in below, and where this note and the candidate differ, the note is the design.

### What reproduced

| Finding | Result on `main` | Probe |
|---|---|---|
| Stale delivery reaches a new session | Reproduced, and common: with publishers running, 40 of 40 session expiries left 13–26 deliveries behind, and 40 of 40 Clean Start reconnects received a message for the old session's subscription | `TestGrill69StaleDelivery*` (`internal/janitor`) |
| Lock flap reaps a live broker | Reproduced, but not the way the issue describes | `TestGrill69DoubleOutageReapsLiveBroker` (`internal/listener`) |
| Asymmetric break makes the broker exit | Reproduced: exit 20.0 s after the break | `TestGrill69AsymmetricBreakExitsBroker` |
| One job holds up the others | Read, and measured: reaping 2,000 sessions with wills takes 2.4 s inline | `TestGrill69ReapDuration` |
| Whole-table scans | Measured, see section 5 | `psql` on seeded tables |

### 1. Stale deliveries: session generation

**The bug is wider than the issue says.** It is not only a publish whose snapshot predates the delete. `expireSessions` runs `DELETE FROM deliveries` and then `DELETE FROM sessions` in one transaction, and until that transaction commits every publish still sees the session and its subscriptions, and queues for it. So every publish that completes between the first statement and the commit leaves a row. The same holds for Clean Start, where the cleanup runs in a second transaction after `takeOwnership`. With four publishers on one topic, no expiry and no Clean Start came out clean. This also reproduces the work item "A publish racing the start of a new session can queue an old-subscription delivery for it".

The spec is not silent: the Session State the server must discard includes "QoS 1 and QoS 2 messages pending transmission to the Client" (MQTT 5 §4.1), it must be discarded when the Session Expiry Interval has passed [MQTT-4.1.0-2], and Clean Start 1 means "discard any existing Session and start a new Session" [MQTT-3.1.2-4]. In 3.1.1: [MQTT-3.1.2-6]. A client that got Session Present 0 and then a PUBLISH for a subscription it never made has received state from a discarded session.

**Chosen approach (the user's), and it holds:**

- `sessions.generation BIGINT NOT NULL DEFAULT nextval('session_generation_seq')`, and `deliveries.session_generation BIGINT` (nullable).
- `mqtt_publish` already joins `sessions`; it copies `sess.generation` into each delivery it inserts.
- Every place a session's state is discarded while its row stays sets `generation = nextval(...)` in the same transaction that deletes the subscriptions, as its first statement so the row lock is held throughout. That is `deleteSessionState`, and the branch of `expireSessions` that keeps a row for its will. The invariant: one statement snapshot sees either the old generation with the old subscriptions, or the new generation without them. A deleted row needs nothing: a new row gets a new value from the default.
- Readers compare with the row, not with a copy: the drain query and `resumeInflight` left-join `sessions` and take a delivery if its generation is NULL, or equals the row's, or there is no row (that last case must still reach the claim's token fence, which is what closes a connection whose row was deleted under it).
- Stale rows are deleted, by a statement that compares with `sessions.generation` so it is safe whoever runs it: when the sender starts, and again when the session disconnects. Left alone they would count against the queue cap, pin their `messages` rows and sit at the head of every drain. The orphan sweep takes those of sessions that are gone.
- SUBSCRIBE has to be fenced to its session: it takes the session row `FOR SHARE` and checks its token, and the retained replay reads the generation in that transaction. Without that, a subscription committed while another CONNECT's cleanup runs survives the cleanup while the deliveries queued for it carry the old generation and are filtered: a QoS 1 loss that today is a delivery.

Against the candidate: 0 of 40 Clean Start reconnects received anything, and the held-transaction probe passes.

**What was tried against it:**

- *Session token instead of a new column.* Rejected: the token rotates on every CONNECT, so a resumed session would lose its whole queue.
- *A per-row counter.* Rejected: a row that is deleted and re-created restarts at 1 and matches a stale delivery tagged 1. The value has to be unique across rows, so a sequence.
- *A watermark (`sessions.first_delivery_id = nextval('deliveries_id_seq')` at session start, no column on `deliveries`).* Rejected: a racing publish allocates its delivery id when it inserts, which can be after the new session read the sequence and before it committed. The id is above the watermark and the row is still stale.
- *Comparing `deliveries.created_at` with a session start time.* Rejected: a failover to a node whose clock is behind turns a legitimate QoS 1 delivery into a dropped one.
- *Keeping the generation in the `Conn`.* Rejected after grilling: two CONNECTs racing for one client id (work item "Tie the clean-start cleanup and registration to the takeover") can leave the surviving connection with the older generation, and it would then receive nothing, silently, where today it recovers once it resubscribes. The same after a lossy failover that loses the transaction that bumped. Reading the generation from the row in the drain query cannot go stale. It costs one primary-key lookup per drain batch.
- *Rolling upgrade.* `mqtt_publish` lives in the database, so every broker tags from the moment the migration runs. An old broker never names either column: the sessions it inserts get a generation from the default, its Clean Start does not bump (it keeps today's behaviour for its own clients), its retained replays insert NULL, and NULL is accepted by the new reader, as are all rows from before the migration. Nothing is lost in either direction; untagged rows keep today's behaviour until they drain.
- *Lossy failover.* The sequence, the session rows and the deliveries revert together. Sequences are WAL-logged ahead of use, so a promoted replica does not hand out a generation that a surviving row carries.
- *Migration.* `ADD COLUMN session_generation BIGINT` on `deliveries` has no default and is a catalog change: 1.7 ms on a table of 5 M rows. The column on `sessions` has a volatile default and rewrites `sessions`: 22 ms for 2,000 rows (0012 did the same). No index is added to `deliveries`. Both take ACCESS EXCLUSIVE, so they wait behind any open reader of the table and publishes wait behind them, as with 0020; the migration should alter `deliveries` before `sessions`, the order an old broker's Clean Start locks them in, or the two can deadlock.
- *Cost on `mqtt_publish`.* No measurable difference. `pgbench`, 4 clients, old and new function alternating: on a small install (500 subscriptions, 2 match) four runs each, 1,235, 1,394, 1,387, 1,078 tps old against 1,385, 1,374, 1,072, 1,073 new (the series as a whole shifts between runs; neither is ahead); on a large one (10,000 subscriptions, 40 match, 5 M queued rows) latency rose with the table through the run, 76, 85, 102 ms old against 77, 93, 108 ms new, with no step between neighbours. The function reads one more column from a row it already fetches; a delivery row is 8 bytes wider.
- *Janitor timing.* Nothing on the 1 s jobs changes.

**Order matters.** Today the Clean Start cleanup is a second transaction that is not tied to the CONNECT that won the row, and SUBSCRIBE is not tied to its session at all. With either open, the generation filter can drop a delivery that today arrives. So this lands with or after "Tie the clean-start cleanup and registration to the takeover" (#87 already puts a per-client lock around `takeOwnership` and registration), and includes the SUBSCRIBE fence. `repairSessions` should delete a session's deliveries with its row.

### 2. A broker reaped inside its deadline: lock epoch

**How it really happens.** The issue's reproduction, `pg_terminate_backend` twice between probes, does not do it: the listener is back in 12 ms at worst (20 terminations), and a reap needs the lock to be free at every probe for 30 s. What does it is two *outages* of one broker's listener connection joined by a short reconnect that falls between two probes. In the probe, broker 0 cannot reach Postgres for 11 s, holds its lock for one second, and loses it again. Broker 1's janitor sees the lock free at t+0.3, 5.3, 10.3, 15.3, 20.3, 25.3 and 30.5 s and reaps: the will is published 18.5 s into the second outage, inside the 20 s deadline, the session row is deleted, and broker 0 re-takes its lock half a second later with the client still connected. A flaky path between one node and Postgres is enough. Anything that hits every broker (restart, failover) is already covered by the own-lock rule.

A will published while the Network Connection is open has no basis in the spec ([MQTT-3.1.2-8]: after the connection is closed). On liveness between brokers the spec is silent. EMQX detects a dead node by Erlang distribution ticks (`dist_net_ticktime`, 2 minutes by default); its documentation does not say what happens to wills of a crashed node's clients.

**What the janitor's rule actually relies on** is not the lock but the broker's deadline clock: "free for 30 s means the broker gave up at 20 s". That assumes the broker notices the loss within 10 s of Postgres releasing the lock (the margin), and it is true unless the broker completed a reconnect in between, which restarts its 20 s. So the janitor has to learn of a completed reconnect.

**Recommended: option (a), a lock epoch, in this form:**

- A small table `broker_locks(broker_id PRIMARY KEY, epoch BIGINT, taken_at)`. In `dialAndRegister`, right after `pg_advisory_lock` and on the same connection, the listener writes `epoch = nextval('broker_lock_epoch_seq')`. `reconnect` does not return success before that write is committed.
- The write runs with `synchronous_commit = off`, and an error from it is logged and not fatal. Otherwise re-taking the lock, which today needs no WAL, would hang on a primary that is waiting for a synchronous standby after a failover, or fail on a read-only or full one, and every broker would exit at 20 s where today they ride it out (the reviewer's finding, from reading; not tested). Losing the write in a crash is harmless (the crash drops every session, and the own-lock rule restarts every clock). A broker whose write failed is judged by today's rule.
- The janitor's probe returns the epoch with the lock state. A suspect remembers the epoch of its first free sample; a different epoch on a later sample restarts its clock.
- `reapBroker` reads the epoch again after it holds the broker's lock, and stands down if it changed. While the janitor holds the lock the broker cannot write a new epoch, so this read cannot be overtaken. It closes the last window (a reconnect that completes between a probe's snapshot and its try-lock).
- Rows are deleted by the reaper and by a sweep of rows whose lock is free, whose `taken_at` is a day old and that no session names. Deleting a live broker's row by mistake (its lock is free for a moment after a Postgres restart) only restarts clocks. The candidate has no cleanup yet.

With the candidate the same probe ends with the session intact, no will published and no exit.

It keeps AGENTS.md's rules and adds one: *a reap also needs the peer's lock epoch to be unchanged over the whole grace*. The section "A free broker lock is not proof the broker is dead" gets that sentence; nothing in it is relaxed.

Grilled: a Postgres restart or failover changes every epoch, and resets every clock through the own-lock rule anyway, so epochs are only ever compared within one unbroken listener session of the judging broker. A lock taken and lost before the epoch write is not a completed reconnect, and the broker's deadline is still the old one: correct. During a rolling upgrade an old broker has no row (epoch reads as 0, today's behaviour), and an old janitor ignores the table (today's behaviour); the hole closes when every broker is upgraded. Cost: one small asynchronous write per lock take, one more column per probe.

**Rejected:**

- *(b) Heartbeat.* A write every few seconds per broker for ever, on the pool rather than the session that holds the lock, to learn what one write per reconnect says exactly.
- *(c) Accept and document.* A published will cannot be recalled, and the session is deleted under a connected client.
- *A broker-side rule and no schema:* the broker keeps its old deadline unless it has held the lock for about 25 s since re-taking it. It is sound, and it protects a new broker from old janitors. But it turns two Postgres blips 20–25 s apart into every broker exiting at once with no retry, where today each reconnects in milliseconds.
- *A NOTIFY on re-take.* No schema, but delivery to the judging broker is asynchronous, and there is nothing to read under the lock at reap time.
- *Stamping `sessions.last_seen` on re-take* and reaping only older rows. It overloads a column `endOrphanedSessions` reads, and rewrites every session row of every broker after each Postgres restart.

### 3. Asymmetric break: the broker terminates its own previous backend

Reproduced with a proxy that closes the broker's end of the listener connection and leaves Postgres's end open: the new session queues behind the old backend in `pg_advisory_lock` (`pg_locks`: one holder, one waiter) and the broker exits at 20.0 s.

**How likely.** For an idle connection, less than the issue says: both ends run the same keepalive schedule and reset each other's timers, so they give up within a round trip of each other, and where the path is back a keepalive probe from Postgres is answered with RST. The realistic case is different and worse. Linux sends no keepalive probes while sent data is unacknowledged; the connection then lives until retransmission gives up (`tcp_retries2`, 15 minutes or more). Postgres has unacknowledged data on a listener connection whenever a NOTIFY was on its way when the path broke. So under publish load, a broken flow leaves the old backend holding the lock for 15 minutes or more while the broker notices after 25 s. This part is from the kernel's documented behaviour ([LKML](https://lkml.iu.edu/hypermail/linux/kernel/0908.3/01838.html), [a write-up with traces](https://tech.instacart.com/the-vanishing-thread-and-postgresql-tcp-connection-parameters-93afc0e1208c)), not reproduced: the pod cannot drop packets. It has a second consequence the issue does not list: when a node is lost, the lock of its broker can stay held for those 15 minutes, and its clients' wills are that late.

**Recommended, both:**

- On reconnect, before `pg_advisory_lock`, the new session terminates whichever other backend holds this broker's lock key and has `application_name = 'pgmqttd-listener'` (from `pg_locks` and `pg_stat_activity`). Only this broker's own earlier sessions ever hold its key under that name: a reaping janitor holds it on a pool connection, and a peer's listener holds a different key. The broker has already closed every earlier connection, so nothing is lost. It is best effort: an error from it does not fail the attempt. A role may terminate its own backends without extra privileges; if the role changed in between, nothing matches and the broker exits as it does today.
- The candidate terminates a remembered `(pid, backend_start)` instead, and the probe passes with it (no exit). The reviewer showed that is not enough: a session that took the lock and then broke before the reconnect finished is not the remembered one, and behind a session-mode pooler the remembered backend can be handed to a peer.
- `tcp_user_timeout = 25000` in the listener session's startup parameters, next to the keepalive settings. It is settable per session (checked on 18.1). It bounds the lost-node case, which self-termination cannot reach (there is no broker left to do it). Behind a proxy or pooler Postgres's TCP peer is the proxy, and neither this nor the keepalives bound anything.

Neither touches the reap rules. While the old backend holds the lock, peers see it held and no clock runs. AGENTS.md's "at once, for a killed process" gets "and within about 25 s for a lost node, when the broker connects to Postgres directly".

**Rejected:** shorter keepalives alone (they do nothing while data is unacknowledged); a longer deadline (it is one half of the reap contract).

### 4. One failing or slow job (the unattended item): holds as written, with two notes

- The early `return` on a `find_dead_brokers` error is plainly wrong; log, count, carry on.
- The inline reap took 2.4 s for 2,000 sessions with wills (1.2 ms each), so about 12 s for 10,000. Only that pod's janitor stalls; other pods still fire due wills. In a two-pod cluster the reaper is the only janitor left, which is where it matters. A goroutine with one reap in flight per broker is the right shape. It must be waited for at shutdown, and the tests that call `Tick` and read the result need `Tick` to stay synchronous (run the reap in the background only from `Run`).

### 5. Scans: the `created_at` index is the wrong fix

200 offline sessions holding a backlog, 1,800 connected, 300 orphan rows; warm cache except at 5 M, where the table (1.6 GB) is larger than `shared_buffers`.

| `deliveries` rows | gauge by state | `count(*) messages` | orphan-delivery sweep | same, with `created_at` index | sweep by distinct client | orphan-message sweep |
|---|---|---|---|---|---|---|
| 100 k | 10 ms | under 1 ms | 15 ms | 15 ms (index not used) | 6 ms | 14 ms |
| 1 M | 44 ms | 9 ms | 147 ms | 143 ms (not used) | 6.5 ms | 217 ms |
| 5 M | 470–570 ms | 26 ms | 830 ms | 1,094 ms (not used; 107 MB) | 73 ms | 1,980 ms |

- **The index is not used.** When `deliveries` is large it is because clients are away, so nearly every row is older than the 10-minute cutoff and the planner rightly scans the table. The index would be a sixth one on the hottest table and help only a large table of young rows. **Instead:** find the distinct client ids with a recursive skip scan over the existing `deliveries_client_state_idx` (cost follows the number of clients, not rows), anti-join `sessions`, and delete for the few that are gone. It stays one statement with the same `created_at` cutoff, so the anti-join and the delete share a snapshot and a client that reconnects meanwhile loses nothing; it deleted the same 300 rows in each run. No migration, so the question of `CREATE INDEX CONCURRENTLY` in the migration runner does not arise. Its cost also follows dead index entries, so it degrades while something holds back vacuum.
- **Gauges.** At 1 M rows the two large counts cost 53 ms every 10 s per pod, half a percent of one connection. They are a problem only in the millions. `reltuples` is not a replacement: it was -1 until the first ANALYZE, it lags, and it cannot split by state. Recommended: keep the exact counts and bound their duty cycle: a gauge job does not run again until 100 times its last successful duration has passed, so 10 s as now up to 100 ms and 50 s at 500 ms, with a ceiling of a few minutes. A failed run does not count. The alternative that addresses "per pod" directly is a cluster-wide try-lock so that one pod scans per interval; it costs the other pods their gauges.
- **Not in the issue:** the orphan-*message* sweep is the most expensive job, 2 s every 30 s per pod at 5 M deliveries. A duty-cycle bound is wrong for a job that deletes (the slower it gets, the more it leaves, the slower it gets). It has a work item of its own.

### For the user to decide

1. Lock flap: option (a) as specified in section 2 (recommended), or the broker-side rule, or (c).
2. Asymmetric break: self-termination plus `tcp_user_timeout` (recommended), or one of them.
3. Gauges: exact counts with a duty-cycle bound (recommended), or estimates, or leave as is.

The stale-delivery approach was already chosen and holds. The two unattended items changed: the index item is now the skip-scan sweep, and the job-isolation item has the two notes above.
