#!/usr/bin/env bash
# Tiered validation entrypoint for pgmqtt.
#
# One canonical orchestrator over the existing pieces (make targets, helm,
# Paho conformance wrapper, soak rig). Born out of v0.1.1: a regression in
# migration 0010 made it past commit + tag because TestSlowSubscriberQuotaExceeded
# was never re-run. Tiers exist so "I made a change" has an obvious answer
# to "what do I run now?".
#
# Tiers (additive — tier3 implies tier2 implies tier1):
#
#   tier1   after every change. Needs Docker: `go test -race` runs the
#           whole suite, and most of it talks to a Postgres testcontainer.
#           The operator's envtest tests need kube-apiserver and etcd,
#           which scripts/envtest-assets.sh downloads on first use
#           unless KUBEBUILDER_ASSETS already names them.
#           go vet + go test -race + helm lint + helm template (four value
#           sets, each strict-parsed with kustomize).
#
#   tier2   before commit.
#           tier1 + a coverage run + Paho v3 + Paho v5 against one broker.
#           Requires --paho /path/to/paho.mqtt.testing.
#           CI runs this as the `conformance` job on every PR and push.
#
#   tier3   before tag.
#           tier2 + a 3-replica kind cluster: multi-broker Paho, helm
#           test, and two soak smokes (QoS 1, 60s × 1000 msg/s; QoS 0,
#           120s × 100 msg/s).
#           CI runs this weekly (soak-weekly.yml).
#
# Measured wall-clock per tier is in scripts/validate-timings.md.
#
# --vulncheck adds a govulncheck phase to any tier. Off by default because
# it fails on advisories published against unchanged code (often stdlib,
# fixable only by a toolchain bump), which is a different signal from
# "did my change break something". CI runs it as its own job.
#
# --keep-cluster leaves the tier3 kind cluster running when the script
# exits, pass or fail, so it can be inspected.
#
# Usage:
#   scripts/validate.sh tier1
#   scripts/validate.sh tier2 --paho /tmp/paho-testing
#   scripts/validate.sh tier3 --paho /tmp/paho-testing
#   scripts/validate.sh tier1 --vulncheck

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# internal/db/dbtest skips database-backed tests when it cannot start its
# Postgres container. Those are most of the suite, so here a missing
# container has to fail the tier rather than pass it. The same variable
# makes the operator's envtest tests fail without KUBEBUILDER_ASSETS.
export PGMQTT_TEST_REQUIRE_DB=1

# `go install` deposits binaries in $GOPATH/bin which isn't always on PATH.
# Without this, govulncheck_phase's auto-install succeeds but the next line
# can't find the binary it just installed.
GOBIN="$(go env GOBIN)"
[ -n "$GOBIN" ] || GOBIN="$(go env GOPATH)/bin"
case ":$PATH:" in *":$GOBIN:"*) ;; *) export PATH="$GOBIN:$PATH" ;; esac

TIER="${1:-}"
case "$TIER" in -h|--help) sed -n '2,/^set -e/{/^set -e/!p}' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;; esac
shift || true

PAHO=""
KEEP_CLUSTER=""
VULNCHECK=""
while [ $# -gt 0 ]; do
    case "$1" in
        -h|--help)
            sed -n '2,/^set -e/{/^set -e/!p}' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
        --paho) PAHO="$2"; shift 2 ;;
        --keep-cluster) KEEP_CLUSTER=1; shift ;;
        --vulncheck) VULNCHECK=1; shift ;;
        *) echo "validate.sh: unknown arg: $1" >&2; exit 2 ;;
    esac
done

case "$TIER" in
    tier1) ;;
    tier2|tier3)
        if [ -z "$PAHO" ]; then
            echo "validate.sh: $TIER requires --paho /path/to/paho.mqtt.testing" >&2
            exit 2
        fi
        if [ ! -d "$PAHO/interoperability" ]; then
            echo "validate.sh: --paho path doesn't look like the paho.mqtt.testing repo: $PAHO" >&2
            exit 2
        fi
        ;;
    "")  echo "usage: $0 tier1|tier2|tier3 [--paho PATH] [--keep-cluster] [--vulncheck]" >&2; exit 2 ;;
    *)   echo "validate.sh: unknown tier: $TIER" >&2; exit 2 ;;
esac

PHASES=()
phase() {
    local name="$1"; shift
    echo
    echo "==> [$TIER] $name"
    local start end rc
    start=$(date +%s)
    # Not `"$@" || rc=$?`: bash ignores errexit inside a function called
    # from an && / || list, so only the last command of a phase would
    # decide its result (a failing `go test` hidden by the `go tool
    # cover` after it). A subshell outside any list keeps errexit on.
    set +e
    ( set -e; "$@" )
    rc=$?
    set -e
    end=$(date +%s)
    PHASES+=("$((end - start))s  $name  rc=$rc")
    if [ $rc -ne 0 ]; then
        echo "validate.sh: phase '$name' failed (rc=$rc)" >&2
        printf '  %s\n' "${PHASES[@]}"
        exit $rc
    fi
}

OVERALL_START=$(date +%s)

# ---------- tier1 phases ----------

t1_vet()         { go vet ./...; }
t1_test_race()   { use_envtest; go test ./... -count=1 -race -timeout 10m; }

# Phases run in subshells, so each one that needs the binaries calls this.
use_envtest() {
    [ -n "${KUBEBUILDER_ASSETS:-}" ] || KUBEBUILDER_ASSETS="$(bash scripts/envtest-assets.sh)"
    export KUBEBUILDER_ASSETS
}

# govulncheck — matches the CI `govulncheck (deps)` job. Opt-in via
# --vulncheck rather than part of tier1: the scan's result changes as new
# advisories are published, not as the repo changes, so a red run here
# usually means "bump a dep or the toolchain", not "your change is wrong".
# The scanner's version is pinned; the vulnerability database it reads is
# fetched on every run. Local first-run is ~15s; subsequent runs ~5s.
#
# For stdlib CVEs the fix is bumping the `toolchain` directive in go.mod to
# the patch version noted in the output (e.g. go1.26.4 -> go1.26.5). Bumping
# the `go` directive does nothing here: it sets the minimum language
# version, and CI's setup-go reads `toolchain` in preference to it.
# renovate: datasource=go depName=golang.org/x/vuln
GOVULNCHECK_VERSION=v1.11.0

govulncheck_phase() {
    go run "golang.org/x/vuln/cmd/govulncheck@$GOVULNCHECK_VERSION" ./...
}

# Chart lint + multi-variant render + strict YAML parse via kustomize.
# Shared with the CI helm-lint job (scripts/helm-check.sh) so the value
# sets exercised locally and in CI can't drift apart.
t1_helm_lint()     { bash scripts/helm-check.sh lint; }
t1_helm_template() { use_envtest; bash scripts/helm-check.sh render; }

run_tier1() {
    phase "go vet"           t1_vet
    phase "envtest binaries" use_envtest
    phase "make test-race"   t1_test_race
    phase "helm lint"        t1_helm_lint
    phase "helm template"    t1_helm_template
}

# ---------- tier2 phases ----------

t2_coverage() {
    use_envtest
    go test ./... -count=1 -coverprofile=coverage.out -covermode=atomic -timeout 10m
    go tool cover -func=coverage.out | tee coverage.txt | tail -5
}

# Boot a single-broker pgmqttd (TCP only) against an ephemeral postgres
# container, run the Paho v3+v5 conformance wrapper, capture results.
# Ports, container and scratch files are per run, so that worktrees can
# run tier2 at the same time without sharing a broker.
T2_PG_NAME="pgmqtt-validate-pg-$$"
T2_BIN="/tmp/pgmqttd-validate-$$"
T2_LOG="/tmp/pgmqttd-validate-$$.log"
T2_PID="/tmp/pgmqttd-validate-$$.pid"
# Named to match the CI artifact glob /tmp/pgmqttd-validate-*.log.
T2_PG_LOG="/tmp/pgmqttd-validate-$$-postgres.log"
T2_STALL_LOG="/tmp/pgmqttd-validate-$$-stalls.log"
T2_STALL_PID="/tmp/pgmqttd-validate-$$-stalls.pid"
T2_PG_PORT=""
T2_BROKER_PORT=""

free_port() {
    python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'
}

t2_paho_setup() {
    docker run --rm -d --name "$T2_PG_NAME" \
        -p "127.0.0.1:$T2_PG_PORT:5432" \
        -e POSTGRES_USER=pgmqtt -e POSTGRES_PASSWORD=pgmqtt -e POSTGRES_DB=pgmqtt \
        postgres:18-alpine@sha256:8b91ad9fee480dd9c050dd82285299bd6922db2a7cf19afb00fdb936ec561ce5 \
        -c shared_preload_libraries=pg_stat_statements \
        -c log_min_duration_statement=100 \
        -c log_lock_waits=on \
        -c log_autovacuum_min_duration=0 >/dev/null
    # -h 127.0.0.1: the image's init server listens on the Unix socket
    # only, so over TCP only the real server answers.
    local pg_ready=0
    for _ in $(seq 1 30); do
        if docker exec "$T2_PG_NAME" pg_isready -h 127.0.0.1 -U pgmqtt -d pgmqtt >/dev/null 2>&1; then pg_ready=1; break; fi
        sleep 1
    done
    if [ "$pg_ready" -ne 1 ]; then
        echo "validate.sh: postgres in container $T2_PG_NAME is not ready after 30 s" >&2
        return 1
    fi
    go build -o "$T2_BIN" ./cmd/pgmqttd
    PGMQTT_DATABASE_URL="postgres://pgmqtt:pgmqtt@127.0.0.1:$T2_PG_PORT/pgmqtt?sslmode=disable" \
    PGMQTT_TCP_ADDR="127.0.0.1:$T2_BROKER_PORT" \
    PGMQTT_WS_ADDR= \
    PGMQTT_METRICS_ADDR= \
    PGMQTT_ALLOW_ANONYMOUS=true \
    PGMQTT_SLOW_STAGE_LOG_MS=100 \
        "$T2_BIN" >"$T2_LOG" 2>&1 &
    echo $! >"$T2_PID"
    t2_watch_stalls >"$T2_STALL_LOG" 2>&1 &
    echo $! >"$T2_STALL_PID"
    # Wait for the broker to start listening.
    for _ in $(seq 1 30); do
        if (echo > "/dev/tcp/127.0.0.1/$T2_BROKER_PORT") 2>/dev/null; then return 0; fi
        sleep 1
    done
    echo "validate.sh: broker is not listening on 127.0.0.1:$T2_BROKER_PORT; see $T2_LOG" >&2
    return 1
}

# Paho's client gives the broker 0.3 s to answer a CONNECT. When a test
# times out, this log says whether the whole machine paused at that
# moment, which no broker or Postgres log can show.
t2_watch_stalls() {
    local prev now
    prev=$(date +%s%N)
    while sleep 0.1; do
        now=$(date +%s%N)
        if [ $(( (now - prev) / 1000000 )) -gt 250 ]; then
            echo "$(date -u +%FT%T.%3NZ) a 0.1 s sleep took $(( (now - prev) / 1000000 )) ms"
        fi
        prev=$now
    done
}

t2_paho_teardown() {
    if [ -f "$T2_STALL_PID" ]; then
        kill "$(cat "$T2_STALL_PID")" 2>/dev/null || true
        rm -f "$T2_STALL_PID"
    fi
    docker logs "$T2_PG_NAME" >"$T2_PG_LOG" 2>&1 || true
    if [ -f "$T2_PID" ]; then
        kill "$(cat "$T2_PID")" 2>/dev/null || true
        rm -f "$T2_PID"
    fi
    rm -f "$T2_BIN"
    docker rm -f "$T2_PG_NAME" >/dev/null 2>&1 || true
}

t2_paho_run() {
    python3 scripts/paho-conformance.py \
        --paho "$PAHO" \
        --host 127.0.0.1 \
        --port "$T2_BROKER_PORT" \
        --version both \
        --per-test-timeout 60
}

run_tier2() {
    run_tier1
    phase "make coverage"    t2_coverage
    T2_PG_PORT="$(free_port)"
    T2_BROKER_PORT="$(free_port)"
    trap t2_paho_teardown EXIT
    phase "paho setup"       t2_paho_setup
    phase "paho v3+v5"       t2_paho_run
    phase "paho teardown"    t2_paho_teardown
    trap - EXIT
    # Kept until here so a failed run leaves its logs behind.
    rm -f "$T2_LOG" "$T2_PG_LOG" "$T2_STALL_LOG"
}

# ---------- tier3 phases ----------

# t3_multi_broker spins a fresh kind cluster, helm-installs the broker,
# then runs scripts/paho-multi-broker-incluster.sh — the in-cluster Pod
# variant. The earlier port-forward path (scripts/paho-multi-broker.sh)
# dropped after ~11 connections under paho's churn; the in-cluster
# runner sidesteps that by talking directly to the Service VIP via
# cluster DNS. Cluster name is namespaced to this script + tier3 so
# parallel sessions don't collide.
T3_CLUSTER="pgmqtt-validate-tier3-$$"
T3_NS="mqtt"
T3_TEST_USER="smoketest"

t3_multi_broker_setup() {
    docker build --quiet -t pgmqtt:tier3 . >/dev/null
    kind create cluster --name "$T3_CLUSTER" --wait 60s
    kind load docker-image pgmqtt:tier3 --name "$T3_CLUSTER" >/dev/null
    kubectl --context "kind-$T3_CLUSTER" create namespace "$T3_NS"
    kubectl --context "kind-$T3_CLUSTER" -n "$T3_NS" apply -f .github/ci/postgres.yaml
    kubectl --context "kind-$T3_CLUSTER" -n "$T3_NS" rollout status statefulset/postgres --timeout=180s
    helm --kube-context "kind-$T3_CLUSTER" install pgmqtt deploy/helm/pgmqtt \
        --namespace "$T3_NS" \
        --set image.repository=pgmqtt --set image.tag=tier3 --set image.pullPolicy=IfNotPresent \
        --set replicaCount=3 \
        --set auth.allowAnonymous=true \
        --set 'limits.maxQueuedDeliveriesPerClient=0' \
        --set 'limits.maxConnections=0' \
        --set 'limits.maxInboundMsgsPerSec=0' \
        --set 'limits.maxConnectsPerIPPerSec=0' \
        --set 'limits.maxAuthFailuresPerIPPerMin=0' \
        --set operator.bcryptCost=4 \
        --set tests.enabled=true \
        --set "tests.credentialsSecret=$T3_TEST_USER-mqtt-credentials" \
        --set "database.url=postgres://pgmqtt:pgmqtt@postgres.$T3_NS.svc:5432/pgmqtt?sslmode=disable" >/dev/null
    kubectl --context "kind-$T3_CLUSTER" -n "$T3_NS" rollout status deployment/pgmqtt --timeout=180s
}

t3_multi_broker() {
    bash scripts/paho-multi-broker-incluster.sh \
        --cluster "$T3_CLUSTER" \
        --namespace "$T3_NS" \
        --version both
}

# `helm test` runs the chart's round-trip hook Pod, which logs in with the
# credentials Secret the operator writes for a User CR. The Paho and soak
# phases connect anonymously, so this is the one tier3 phase that goes
# through the reconciler and password auth.
t3_helm_test() {
    local secret="$T3_TEST_USER-mqtt-credentials"
    kubectl --context "kind-$T3_CLUSTER" -n "$T3_NS" apply -f - <<EOF || return 1
apiVersion: pgmqtt.io/v1alpha1
kind: User
metadata:
  name: $T3_TEST_USER
EOF
    for _ in $(seq 1 60); do
        if kubectl --context "kind-$T3_CLUSTER" -n "$T3_NS" get secret "$secret" >/dev/null 2>&1; then break; fi
        sleep 1
    done
    kubectl --context "kind-$T3_CLUSTER" -n "$T3_NS" get secret "$secret" >/dev/null || return 1
    # No --logs: the hook's delete policy removes the Pod on success, and
    # helm then fails the test because it cannot fetch the logs. A failed
    # Pod is kept, and t3_diagnostics prints it.
    helm --kube-context "kind-$T3_CLUSTER" -n "$T3_NS" test pgmqtt --timeout 180s
}

t3_diagnostics() {
    echo "==> [$TIER] cluster state after a failed phase" >&2
    kubectl --context "kind-$T3_CLUSTER" -n "$T3_NS" get pods -o wide >&2 || true
    kubectl --context "kind-$T3_CLUSTER" -n "$T3_NS" logs -l app.kubernetes.io/name=pgmqtt \
        --all-containers --prefix --tail=200 >&2 || true
    kubectl --context "kind-$T3_CLUSTER" -n "$T3_NS" get events --sort-by=.lastTimestamp 2>&1 | tail -30 >&2 || true
}

t3_multi_broker_teardown() {
    if [ -n "$KEEP_CLUSTER" ]; then
        echo "validate.sh: --keep-cluster: kind cluster '$T3_CLUSTER' left running (kind delete cluster --name $T3_CLUSTER)"
        return 0
    fi
    kind delete cluster --name "$T3_CLUSTER" >/dev/null 2>&1 || true
}

t3_on_exit() {
    local rc=$?
    [ "$rc" -eq 0 ] || t3_diagnostics
    t3_multi_broker_teardown
}

t3_soak_smoke() {
    # In-cluster soak against the same tier3 kind cluster t3_multi_broker
    # set up. Direct Service VIP — no port-forward — so it's reliable
    # under the rate the multi-broker run can take. 60s × 1000 msg/s ×
    # 3 pubs × 3 subs at QoS 1.
    #
    # Briefly lowered to 500 msg/s after kind-on-laptop runs sometimes
    # came in under the 95% delivery threshold despite 0 lost / 0 dups
    # — the subs-couldn't-drain-during-the-30s-window shape. The actual
    # bug was in cmd/soak: a fixed 30s post-publish wait coupled the
    # verdict to wall-clock. Now the rig drains to quiescence and the
    # verdict reflects broker correctness, not environment speed.
    bash scripts/soak-incluster.sh \
        --cluster "$T3_CLUSTER" \
        --namespace "$T3_NS" \
        --duration 60s --rate 1000 \
        --pubs 3 --subs 3 --inflight 25 --qos 1
}

t3_soak_homelab() {
    # Homelab-shape sibling of t3_soak_smoke: QoS-0, multiple subs, more
    # publishes per sub than the per-client cap so a regression of the
    # May 2026 zigbee2mqtt-blackhole bug (QoS-0 deliveries accumulating
    # past MaxQueuedDeliveriesPerClient) hard-fails this phase. 120s ×
    # 100 msg/s × 3 subs = 36000 deliveries each subscriber must drain;
    # with the QoS-0 delete-on-send fix the deliveries table stays
    # near-empty throughout, without it the third sub wedges long
    # before completion and the soak rig reports loss.
    bash scripts/soak-incluster.sh \
        --cluster "$T3_CLUSTER" \
        --namespace "$T3_NS" \
        --duration 120s --rate 100 \
        --pubs 1 --subs 3 --inflight 1 --qos 0
}

run_tier3() {
    run_tier2
    # tier3 reuses one kind cluster for multi-broker paho, helm test and
    # the soak smokes — same broker install, no per-phase teardown. The
    # trap is set before setup so a half-built cluster is cleaned up too.
    trap t3_on_exit EXIT
    phase "tier3 cluster setup" t3_multi_broker_setup
    phase "multi-broker paho"   t3_multi_broker
    phase "helm test"           t3_helm_test
    phase "soak smoke (qos1)"   t3_soak_smoke
    phase "soak smoke (qos0)"   t3_soak_homelab
    phase "tier3 cluster teardown" t3_multi_broker_teardown
    trap - EXIT
}

[ -z "$VULNCHECK" ] || phase "govulncheck" govulncheck_phase

case "$TIER" in
    tier1) run_tier1 ;;
    tier2) run_tier2 ;;
    tier3) run_tier3 ;;
esac

OVERALL_END=$(date +%s)

echo
echo "==> validate.sh $TIER summary"
printf '  %s\n' "${PHASES[@]}"
echo "  ----"
echo "  $((OVERALL_END - OVERALL_START))s total"
echo "  $TIER OK"
