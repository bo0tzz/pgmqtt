# AGENTS.md

Operational notes for working in this repo as an autonomous agent (Claude
Code or otherwise). Designed as a load-bearing playbook: read it before
your first commit, link it from PRs that follow non-obvious workflows.

## Validation tier model

Three tiers, additive (`tier3 ⊃ tier2 ⊃ tier1`). Wall-clock + exact bug
coverage are documented in [`scripts/validate-timings.md`](scripts/validate-timings.md).
Short version:

| Tier  | When to run                       | Wall clock (local; CI)   | Run command                                       |
|-------|-----------------------------------|--------------------------|---------------------------------------------------|
| tier1 | After every code change           | ~1m; 3–5m                | `make validate TIER=tier1`                        |
| tier2 | Before commit / before PR         | ~7m; 10–12m              | `make validate TIER=tier2 PAHO=/tmp/paho-testing` |
| tier3 | Before tag (CI runs it weekly)    | ~18m                     | `make validate TIER=tier3 PAHO=/tmp/paho-testing` |

Every tier needs Docker. The Go suite runs against a Postgres
testcontainer, and under `validate.sh` (and in CI) a test that cannot
get one fails instead of skipping. A bare `go test ./...` on a machine
without Docker still skips those tests, which is most of them.

The operator's `TestAPIServer_*` tests run against a real kube-apiserver
and etcd (controller-runtime's envtest), which need no Docker. Their
binaries come from `scripts/envtest-assets.sh`: it downloads them on
first use and prints their directory, for `KUBEBUILDER_ASSETS`.
`validate.sh` and CI's `test` job call it, and there those tests fail
without the binaries. A bare `go test` skips them.
`scripts/helm-check.sh` uses the same binaries, by the same rule: with
`KUBEBUILDER_ASSETS` set it applies every chart render to that API
server, without it it says so and skips that step, and under
`validate.sh` and in CI's `helm-lint` job it fails instead. The Kubernetes
version is pinned in that script; the version of the tool that fetches
the binaries follows controller-runtime's in `go.mod`.

What each tier closes that the prior tier misses:

- **tier1** — vet, the whole Go suite under `-race`, chart lint, and a
  few dozen chart renders, each strict-parsed and applied to a
  real API server as a server-side dry run. Catches compile errors,
  SQL-path and engine regressions, data races, what the operator does
  against a real API server (leader election, informers, the CRD's
  schema), chart structure problems (typoed values keys, duplicate
  label keys that helm emits but Flux/kustomize reject), and rendered
  objects the API server refuses (a field of the wrong type, fields
  that exclude each other, two env vars or container ports of one
  name). It catches those only for the value sets `helm-check.sh`
  renders.
- **tier2** — paho v3+v5 conformance against a single broker, plus a
  second, non-race run of the suite for the coverage profile. Catches
  MQTT protocol shape bugs (reason codes, retain, will-delay, takeover
  ordering) that the Go tests don't.
- **tier3** — a 3-replica kind cluster: multi-broker paho, `helm test`,
  two soak smokes (QoS 1 and QoS 0). Catches cross-pod fanout bugs,
  deploy-shape regressions (helm-rendered manifests applied to a real
  apiserver), the operator path (User CR → Secret → password login) and
  sustained-load issues.

In CI:

- `ci.yml` runs on every PR, push to main and tag. `test`, `helm-lint`
  and `smoke (helm + kind)` cover tier1's surface plus a chart install
  against CNPG; `paho v3+v5 (single broker)` runs `validate.sh tier2`.
  All green is your gate to merge.
- `govulncheck.yml` runs `govulncheck (deps)` only on PRs that change
  `go.mod` or `go.sum`, so a newly published advisory can't fail
  unrelated PRs or main. Don't merge a dependency PR whose scan is red.
  govulncheck reports only vulnerable code that is called, so a
  code-only PR that starts calling a known-vulnerable function in an
  unchanged dependency isn't scanned either. `validate.sh` doesn't run
  govulncheck in any tier; pass `--vulncheck` (or `make validate ...
  VULNCHECK=1`) to add it.
- Publishing is part of `ci.yml` too. `docker` pushes the image on main
  and on tags, and only after `test`, `helm-lint`, conformance and smoke
  have passed. On a tag, `chart` then publishes the chart (it calls
  `chart-release.yml`) once the image is up. A tag on which any of
  those four is red publishes nothing. `govulncheck` is not one of
  them.
- `soak-weekly.yml` — Mondays 04:00 UTC, two jobs. `tier3` runs
  `validate.sh tier3` and is the only automated multi-broker conformance
  run. `soak` runs a 60 s QoS 1 soak and a 30 min QoS 0 soak. A
  failure in either job fails the run. What fails a soak is in "What
  fails a soak" below.

There is no nightly workflow; tier 2 moved into `ci.yml`.

## Worktree-based parallel agent workflow

This codebase has been built with parallel agents on a worktree-per-task
model. The pattern:

1. Each task gets its own git worktree under `.claude/worktrees/agent-<short-id>/`,
   on a branch named `worktree-agent-<short-id>`. This means N agents can
   `cd` into N different working copies and edit / build / test in parallel
   without stepping on each other's files.
2. Each worktree commits independently. The parent agent merges back to
   `main` via `git merge --no-ff worktree-agent-<id>` (see commits prefixed
   `merge worktree-agent-…` in the history).
3. Boundaries between worktrees are enforced by *task scope*, not by file:
   a worktree may touch any file relevant to its task, but the parent
   agent is responsible for sequencing merges so two worktrees aren't
   both modifying overlapping hot files concurrently.

Why this pattern works for this codebase:

- pgmqtt has a small set of dense files (engine, conn, janitor) and a long
  tail of small files (helm templates, tests, docs). Mechanical work on
  the tail (helm schema additions, doc fixes, lint passes) parallelises
  cleanly. Dense files are typically owned by one agent at a time.
- The merge cost is low: most worktrees touch ≤3 files outside their core
  task. Conflicts when they do happen are usually in `internal/engine/conn.go`,
  which we treat as a critical-section file: only one in-flight worktree
  may modify it.
- Each worktree's commits stay coherent — the merge commit on main names
  what each agent landed and why.

When NOT to use it:

- If the task is "make these three changes that all touch `engine.go`":
  that's a single-agent serial task. Don't spawn three worktrees that all
  fight for the same hot file.
- If the task crosses an architectural seam (e.g. "rip out the leader and
  go leaderless"): one agent, one branch. Coordinated rewrites lose
  coherence under parallelism.

## Common pitfalls observed

These have all bitten this codebase at least once. Listed here so future
agents can pattern-match instead of re-discovering.

### Helm scientific-notation rendering of int fields

Helm holds numbers from `values.yaml` as floats and prints them in
scientific notation from 1,000,000 up, unless the template forces an
integer. This turned `maxPacketSize: 16777216` into `1.6777216e+07`,
which the broker read as `1`: `getenvInt` used `fmt.Sscanf("%d")`, which
takes the leading integer prefix and drops the rest.

Two fixes:

- `getenvInt` in `internal/config/config.go` uses `strconv.Atoi`, which
  rejects `1.6777216e+07`, and a rejected value is fatal: the broker
  exits at startup with `PGMQTT_MAX_PACKET_SIZE must be an integer, got
  "1.6777216e+07"`. The chart rolls with `maxUnavailable: 0`, so today
  this bug class shows up as a rollout that stalls on a new Pod in
  `CrashLoopBackOff` while the old Pods keep serving.
- The numeric env values in `templates/deployment.yaml` go through
  `int` before `quote`. (The two port values do not; a port cannot
  reach a million.)

Nothing automated checks the second point. `scripts/helm-check.sh`
strict-parses every render, applies it to an API server and asserts on
some of their content, but the env values are quoted, so the API server
takes `"1.6777216e+07"` as the string it is. Nothing searches a render
for scientific notation, and the script's values for these envs all
come from `--set`, which hands helm an integer and never reproduces the
problem. When you add a numeric env to the chart, render it once with a
value of a million or more given in a values file, and read the output.

### kubectl port-forward instability under sustained load

`kubectl port-forward` uses an in-process userland forwarder that stalls
under backpressure. Symptoms in this repo:
- Paho conformance tests against a multi-broker kind cluster flake mid-run
  with `ConnectionRefused` on every fourth or fifth re-connect.
- `cmd/soak` reports loss / dups for QoS≥1 even when the broker is healthy,
  because the publisher's PUBLISH backs up against the forwarder, then the
  forwarder closes the socket.

Fix: don't port-forward. Either:
- Run the test client *inside* the cluster (`scripts/soak-incluster.sh`).
- For local single-broker work, run the broker directly on the host
  (`cmd/pgmqttd` against a docker postgres) — no kind, no forwarder.

The in-cluster soak rig (`scripts/soak-incluster.sh`) is the canonical
way to soak-test against a kind cluster. It builds a tiny distroless
image with the soak binary, side-loads it into kind, and runs the soak
as a Pod that connects to the Service VIP directly.
`scripts/paho-multi-broker-incluster.sh` does the same for Paho
conformance and is what tier 3 runs. `scripts/paho-multi-broker.sh` is
the old port-forward path, kept for debugging; nothing automated calls
it, and the weekly workflow step that did failed every week behind
`continue-on-error`.

### What fails a soak

`cmd/soak` decides, per sequence number, and prints `"verdict"` and
`"failures"` in its JSON. `soak-incluster.sh` and `soak-harvest.sh` only
check that the container exited 0 and the verdict is `"pass"`; they do
not look at the counts, and a summary without a `verdict` key fails.

A run fails on:

- any acknowledged publish a subscriber did not get (QoS 1 and 2). The
  publisher records what the broker acknowledged with a success reason
  code; a publish that was written and never acknowledged is reported
  as `sent_unacked` and not judged;
- any duplicate that a reconnect or publisher resend does not explain,
  at every QoS. A copy with DUP set on a resumed session is allowed at
  QoS 1 (`redelivered`), and so is a second copy of something the
  publisher wrote twice (`publisher_resends`);
- a message no publisher of the run sent, and a delivery or SUBACK at
  another QoS than the run asked for;
- at QoS 0, a subscriber that got under 95% of what was published
  (each subscriber, not the sum);
- nothing published, or under 10% of rate × duration;
- a subscriber that lost its connection, in the in-cluster scripts: they pass
  `-fail-on-reconnect`, because they inject no faults. Use
  `--allow-reconnects` when you kill brokers during a run.

When a QoS 1 or 2 run has been quiet for 10 s with publishes still
outstanding, the rig makes every subscriber reconnect once. What arrives
then is reported as `stranded`, the rest as `lost`. Both fail the run.
Stranded means the broker had the message queued and did not send it
until the client's next event; lost means it is gone. A drain that is
still receiving after 5 min is reported as `incomplete`, and what is
missing then as `outstanding`, not `lost`.

Don't loosen these because a soak went red. A red soak on a healthy
cluster is a broker finding. Don't go back to comparing counts either:
`received == published × subscribers` fails a healthy broker when a
PUBACK goes unread, and one loss plus one duplicate balance.

### Agent over-claiming completeness

When an agent declares a task "done", that's a *claim*, not a *fact*.
This codebase has had at least three regressions where an earlier agent
asserted "tests pass" without re-running them after a refactor, including
the migration 0010 packet-cap=1 bug.

Two practices that actually help:
- The `validate.sh` tier model exists specifically so "I made a change"
  has an obvious answer to "what do I run now?". Use it. Don't substitute
  reasoning for a green tier2 run.
- "Production-ready means state, not list-cleared." When a TODO is empty,
  audit the repo for what's still rough — don't declare done just because
  the file has no unchecked boxes. (See the agent's
  [feedback memory](https://github.com/anthropics/claude-code) on this if
  you have access; the rule of thumb is: if you can't articulate the bug
  class your last commit catches, you didn't actually validate.)

### A free broker lock is not proof the broker is dead

Each broker holds a `pg_advisory_lock` on its LISTEN connection, and the
janitor reaps brokers whose lock is free. But a Postgres restart,
failover or crash recovery drops every listener session at once, so for
a few seconds every lock is free while every broker is alive. Reaping
on that evidence fired retained wills ("offline") for clients that were
still connected and wiped their will columns. It happened twice: a peer
reaped its neighbours (2026-06-29), and a broker whose pool reconnected
before its listener reaped itself (2026-11-17).

The rules now, in `internal/janitor` and `internal/listener`:

- A broker without its lock for `listener.LockReacquireDeadline` (20 s)
  exits.
- The janitor reaps a peer only after its lock has been free on every
  check for `janitor.DeadBrokerGrace` (the deadline plus 10 s).
- It counts that time only while its own lock was held without
  interruption, never judges anyone while its own lock is missing, and
  never judges itself.
- A reap also needs the peer's lock epoch unchanged over the whole
  grace. A broker writes a new epoch to `broker_locks` each time it takes
  its lock. The janitor reads it with every check and restarts the
  peer's clock when it differs, and reads it once more when it holds the
  peer's lock for the reap. Without this, a broker that alone lost
  Postgres twice, with a hold of a second or two between two checks, was
  reaped inside its second deadline (found 2026-12-24).

The epoch write is the only thing a broker writes to keep its lock, and
it is allowed to fail: the broker logs it and carries on, and is then
judged by its lock alone. Don't make it fatal or synchronous. Taking the
lock back needs no writable Postgres, and a broker that rides out a
read-only primary, or one waiting for a lost synchronous standby, would
exit at the deadline instead.

The price is latency. The janitor checks every 5 s, so a broker that
really did die is reaped about 30–35 s after Postgres releases its
lock (at once, for a killed process; within about 25 s for a lost
node, when the broker connects to Postgres directly). Only then are its
clients' wills fired and its sessions' ownership cleared. Anything that
waits for a will after killing a broker (SIGKILL, a lost node) has to
allow for that. A broker that shuts down normally is different: it
publishes the wills of the clients it disconnects itself, as it closes
them.

The 25 s for a lost node is `tcp_user_timeout` on the listener session:
Postgres gives up on the connection when what it sent has gone
unacknowledged that long. Through a proxy or pooler it is the proxy
that Postgres talks to, and the lock is held until the proxy drops the
session.

A listener that reconnects ends its broker's earlier listener sessions
before it asks for the lock (`terminateStaleLockSessions`). Postgres
may not have heard that the old connection died, and the new session
would wait behind the old one's lock until the deadline. It finds them
by lock key and `application_name`, so nothing else may connect as
`pgmqttd-listener`.

The other side of the contract is just as fixed: neither 20 s nor the
margin is configurable, so a Postgres outage longer than 20 s makes
every broker Pod exit and restart.

Don't shorten the grace below the deadline, and don't "repair" a reap
after the fact instead of preventing it: a will that was published
can't be recalled.

### Discarding a session's state without a new generation

`mqtt_publish` takes no lock on the session it queues for, and
`deliveries` has no foreign key to `sessions`. So a publish that matched
a session's subscription can commit its delivery after that session was
discarded, and the next session on the same client id used to receive
it: with publishers running, every Clean Start and every expiry left
such rows behind (measured 2026-12-24).

What prevents it is `sessions.generation`. A publish copies it into
`deliveries.session_generation`, and the sender takes a delivery only if
that equals the row's generation now (or is NULL: rows from before the
column, and the retained replays of a broker of the previous version).
The rules:

- Whatever deletes a session's subscriptions and keeps its row gives the
  row a new generation in the same transaction, first. In the engine
  that is `deleteSessionState`; the janitor's `expireSessions` does it
  for a row it keeps for its will. A row that is deleted needs nothing:
  a new row gets a new value.
- Readers compare with the `sessions` row in their own statement
  (`staleSQL`), never with a value kept in the `Conn`.
- SUBSCRIBE locks its session row and checks its token before it stores
  anything. Without that a subscription can commit in the middle of a
  discard and outlive it, and what was queued for it meanwhile is
  dropped as stale: a message lost after a SUBACK.

A migration that alters both `sessions` and `deliveries` does so in two
files, one table each. A publish holds its lock on `sessions` while it
waits for one on `deliveries`, so one transaction altering both
deadlocks with the publishes that are under way.

### Janitor tick interval changes break paho

`PGMQTT_JANITOR_INTERVAL_MS` controls how often the janitor sweeps. One
Paho v5 test assumes the default is 1 s: `test_will_delay` accepts a
will up to 2 s after its delay, and a delayed will is published by the
janitor unless its client reconnects first.

Bumping the default tick to 5 s landed once and was reverted within the
same session. With a 5 s tick `test_will_delay` fails.

`test_session_expiry` reconnects about 2 s after a session's expiry and
expects the session to be gone. It failed with a 5 s tick too, until
CONNECT began to judge the row it finds (`takeOwnership`): an expired
session is no longer resumed, whether or not a janitor has swept it.

Keep the default at 1 s. Operators who want longer intervals set the
env explicitly.

`test_will_delay` is a hard test, so a longer default turns tier 2 and
the CI conformance job red.

### Paho conformance: the known-flaky list

`scripts/paho-conformance.py` runs the upstream Eclipse Paho test suite.
A test on its `--known-flaky` list that fails prints `FAIL(known-flaky)`
and does not change the exit code; any other failure does, and adds a
`hard fails:` line. The default list has four tests:

- `test_subscribe_failure` (in both the v3.1.1 and the v5 suite) and
  `test_shared_subscriptions` need ACLs and shared subscriptions, which
  pgmqtt does not have. They always fail.
- `test_request_response` and `test_subscribe_options` wait for the
  wrong client's SUBACK and then publish, so the publish races their
  own subscribe. They fail in most single-broker runs and usually pass
  in the multi-broker run.

`test_will_delay` was on the list until 0.3.0. It accepts a will up to
2 s late, and the janitor's 1 s jobs used to skip a tick whenever one
started slightly under a second after their last run, so a will could
be just over 2 s late (9 of 200 tries, 2026-11-18). Job gating now
allows half a tick of slack, and the test is hard again.

The three v5-only entries are written `5:test_…` and excuse only the
v5 test of that name. An entry that names no test fails the run.

The suite is cloned at upstream HEAD, so the script also carries the
test names it expects (`EXPECTED_TESTS`: 10 for v3.1.1, 27 for v5). A
run fails when one of them is missing upstream, when a suite has no
tests, when an `--only` name matches nothing, and when a test is
skipped. A test upstream adds runs as a hard test.

So the normal summary lines are `v311: 9/10 passing (+1 known-flaky)`
and, for v5, anything from `23/27 passing (+4 known-flaky)` (typical
for a single broker) to `25/27 passing (+2 known-flaky)` (typical for
the multi-broker run). Override the list with `--known-flaky ''` to
make every test hard.

### Paho conformance: `TimeoutError: timed out`

Paho's client waits 0.3 s for a CONNACK and 0.5 s for the TCP connect.
A test that fails with `TimeoutError: timed out` waited that long for one
of the two: the client waits for no other packet on a deadline. It
happened twice in 55 CI runs up to 2026-12-23 (`test_unsubscribe`,
`test_request_response`), both times on the first connect after the
test's `cleanup()`, and 12,000 such connects against a local broker
never took longer than 74 ms.

The cause in CI is not known. The tier 2 run keeps three logs for the
next time, uploaded with the job's artifacts when it fails:

- the broker log, with `PGMQTT_SLOW_STAGE_LOG_MS=100`: a `slow stage`
  line names the CONNECT transaction or pool acquire that took long;
- the Postgres log, with every statement over 100 ms, lock waits over
  1 s and autovacuum runs;
- `*-stalls.log`, one line whenever a 0.1 s sleep in the script took
  over 250 ms. A line at the time of the failure says a process that
  had nothing to wait for was held up too, which points at the runner.
  Read it with the other two: it does not rule out a slow broker or
  Postgres at the same moment.

### A dependency Renovate cannot see is a pin nobody updates

Everything CI and the scripts fetch is pinned, and `renovate.json` is
what moves the pins: actions by commit SHA, runners by version, images
by digest, tools by version. Renovate reads workflows, Dockerfiles and
the chart's `values.yaml` by itself. In `scripts/*.sh`, `.github/ci/`
and `internal/db/dbtest/dbtest.go` (the Go suite's Postgres container)
it finds only two shapes:

- an image written `name:tag@sha256:…`. Without the digest it is not
  matched, and nothing says so;
- a `FOO_VERSION=` assignment with a `# renovate: datasource=… depName=…`
  comment on the line above it. In a workflow the same comment goes above
  a `FOO_VERSION:` key in an `env:` block, not inside a `run:` script.

After adding one, run `npx renovate --platform=local --dry-run=lookup`
with `LOG_LEVEL=debug` (it reads committed files only) and look for the
`depName` in the output.

Three things have a pinned version that Renovate does not track:
`K8S_VERSION` in `scripts/envtest-assets.sh`, `KUBE_VERSION` in
`scripts/helm-check.sh`, and the Postgres image CNPG picks for the smoke
cluster, which follows the CNPG version. kustomize comes with the runner
image.
