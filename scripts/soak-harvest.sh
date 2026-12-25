#!/usr/bin/env bash
# Collect the result of a soak Pod: wait for it to terminate, save its
# log and its JSON summary, and pass or fail on the verdict cmd/soak
# reached. `soak-incluster.sh` calls this for a foreground run; after
# `soak-incluster.sh --detach` you call it yourself.
#
# The run passes only when both hold:
#   - the soak container exited with code 0;
#   - the JSON summary in its log has "verdict": "pass".
# This script does not judge the counts. A summary without a "verdict"
# key, no summary at all, or an unreadable exit code fails the run.
#
# Pairs with `scripts/soak-incluster.sh --detach` so a long-running soak
# (overnight, weekly) survives host churn: the launcher creates the Pod
# and exits, the Pod runs to completion on the kubelet's own watch, and
# this script collects the verdict whenever the operator gets around to
# it. The previous trap-heavy single-script flow killed the Pod whenever
# the host script died, truncating two overnight soaks in this repo's
# history.
#
# Usage:
#   scripts/soak-harvest.sh --cluster pgmqtt-soak --namespace mqtt \
#       --pod pgmqtt-soak-20260531120000-12345
#
#   scripts/soak-harvest.sh --cluster ... --namespace ... --pod ... \
#       --wait-timeout 12h --keep-pod --out /tmp/my-soak.json
#
# Options:
#   --out PATH       where the JSON summary goes (the Pod's log goes
#                    next to it, as PATH with .log for .json);
#                    default /tmp/soak-incluster-<pod>.json
#   --wait-timeout   how long to wait for the Pod: 90s, 30m, 13h (default)
#   --poll SECONDS   how often to look at the Pod (default 30)
#   --follow         print the Pod's log while waiting
#   --keep-pod       do not delete the Pod afterwards
#
# Required tooling: kubectl, python3.

set -uo pipefail

CLUSTER=""
NS=""
POD=""
OUT=""
WAIT_TIMEOUT="13h"
POLL=30
FOLLOW=0
KEEP_POD=0

while [ $# -gt 0 ]; do
    case "$1" in
        -h|--help)
            sed -n '2,37p' "$0"; exit 0 ;;
        --cluster)      CLUSTER="$2"; shift 2 ;;
        --namespace)    NS="$2"; shift 2 ;;
        --pod)          POD="$2"; shift 2 ;;
        --out)          OUT="$2"; shift 2 ;;
        --wait-timeout) WAIT_TIMEOUT="$2"; shift 2 ;;
        --poll)         POLL="$2"; shift 2 ;;
        --follow)       FOLLOW=1; shift ;;
        --keep-pod)     KEEP_POD=1; shift ;;
        *) echo "soak-harvest: unknown arg: $1" >&2; exit 2 ;;
    esac
done

if [ -z "$CLUSTER" ] || [ -z "$NS" ] || [ -z "$POD" ]; then
    echo "usage: $0 --cluster <kind-name> --namespace <ns> --pod <pod-name>" >&2
    echo "        [--out file.json] [--wait-timeout 13h] [--poll 30] [--follow] [--keep-pod]" >&2
    exit 2
fi

case "$WAIT_TIMEOUT" in
    *[!0-9smh]*|"") WAIT_SECS="" ;;
    *s) WAIT_SECS="${WAIT_TIMEOUT%s}" ;;
    *m) WAIT_SECS=$(( ${WAIT_TIMEOUT%m} * 60 )) ;;
    *h) WAIT_SECS=$(( ${WAIT_TIMEOUT%h} * 3600 )) ;;
    *)  WAIT_SECS="" ;;
esac
case "$WAIT_SECS" in
    ""|*[!0-9]*) echo "soak-harvest: bad --wait-timeout '$WAIT_TIMEOUT' (want e.g. 90s, 30m, 13h)" >&2; exit 2 ;;
esac

KCTX="kind-$CLUSTER"
k() { kubectl --context "$KCTX" -n "$NS" "$@"; }

if ! kubectl --context "$KCTX" version >/dev/null 2>&1; then
    echo "soak-harvest: kube context '$KCTX' not reachable" >&2
    exit 1
fi
if ! k get pod "$POD" >/dev/null 2>&1; then
    echo "soak-harvest: Pod $POD not found in $NS on $KCTX" >&2
    exit 1
fi

[ -n "$OUT" ] || OUT="/tmp/soak-incluster-${POD}.json"
LOG_RAW="${OUT%.json}.log"
rm -f "$OUT"

FOLLOW_PID=""
if [ "$FOLLOW" = "1" ]; then
    k logs -f "$POD" &
    FOLLOW_PID=$!
fi

echo "==> waiting for Pod $POD to terminate (timeout $WAIT_TIMEOUT)"
phase=""
deadline=$(( $(date +%s) + WAIT_SECS ))
while :; do
    phase=$(k get pod "$POD" -o jsonpath='{.status.phase}' 2>/dev/null || true)
    case "$phase" in
        Succeeded|Failed) break ;;
    esac
    [ "$(date +%s)" -lt "$deadline" ] || break
    sleep "$POLL"
done
if [ -n "$FOLLOW_PID" ]; then
    # The follower ends by itself when the container does; the kill is
    # for the timeout path.
    if [ "$phase" != "Succeeded" ] && [ "$phase" != "Failed" ]; then
        kill "$FOLLOW_PID" 2>/dev/null || true
    fi
    wait "$FOLLOW_PID" 2>/dev/null || true
fi

finish() {
    if [ "$KEEP_POD" = "0" ]; then
        echo "==> deleting Pod"
        k delete pod "$POD" --grace-period=10 >/dev/null 2>&1 || true
    fi
    exit "$1"
}

echo "==> capturing full logs to $LOG_RAW"
k logs "$POD" > "$LOG_RAW" 2>/dev/null || true

if [ "$phase" != "Succeeded" ] && [ "$phase" != "Failed" ]; then
    echo "soak-harvest: FAIL: Pod did not terminate within $WAIT_TIMEOUT (phase=$phase)" >&2
    k describe pod "$POD" >&2 || true
    finish 1
fi

EXIT_CODE=$(k get pod "$POD" \
    -o jsonpath='{.status.containerStatuses[?(@.name=="soak")].state.terminated.exitCode}' 2>/dev/null || true)
echo "Pod phase: $phase, soak container exit code: ${EXIT_CODE:-unknown}"

# kubectl merges the container's stdout and stderr. cmd/soak pretty-prints
# its summary, the only block that opens with `{` and closes with `}` at
# column 0. Exit codes: 0 pass, 1 verdict is not "pass", 2 no summary,
# 3 summary is not JSON, 4 summary has no "verdict".
python3 - "$LOG_RAW" "$OUT" <<'PY'
import json, re, sys

src, dst = sys.argv[1], sys.argv[2]
with open(src) as f:
    blocks = re.findall(r"(?ms)^\{.*?^\}", f.read())
if not blocks:
    sys.exit(2)
try:
    obj = json.loads(blocks[-1])
except json.JSONDecodeError:
    sys.exit(3)
with open(dst, "w") as f:
    json.dump(obj, f, indent=2)
    f.write("\n")
if not isinstance(obj, dict) or "verdict" not in obj:
    sys.exit(4)
print(f"verdict: {obj['verdict']}")
for failure in obj.get("failures") or []:
    print(f"  - {failure}")
sys.exit(0 if obj["verdict"] == "pass" else 1)
PY
VERDICT_RC=$?

if [ -s "$OUT" ]; then
    echo
    echo "==> JSON summary saved to: $OUT"
    cat "$OUT"
    echo
fi

RC=0
case "$VERDICT_RC" in
    0) ;;
    1) echo "soak-harvest: FAIL: cmd/soak's verdict is not \"pass\"" >&2; RC=1 ;;
    2) echo "soak-harvest: FAIL: no JSON summary in the Pod's log" >&2; RC=1 ;;
    3) echo "soak-harvest: FAIL: the summary in the Pod's log is not valid JSON" >&2; RC=1 ;;
    4) echo "soak-harvest: FAIL: the JSON summary has no \"verdict\" key" >&2; RC=1 ;;
    *) echo "soak-harvest: FAIL: could not read the summary (rc=$VERDICT_RC)" >&2; RC=1 ;;
esac
if [ "$EXIT_CODE" != "0" ]; then
    echo "soak-harvest: FAIL: the soak container exited with code '${EXIT_CODE:-unknown}', want 0" >&2
    RC=1
fi
if [ "$RC" != "0" ] && [ "$VERDICT_RC" -ge 2 ]; then
    echo "  Last 30 log lines:" >&2
    tail -30 "$LOG_RAW" >&2 || true
fi

if [ "$RC" = "0" ]; then
    echo "soak-harvest: OK: exit code 0 and verdict \"pass\""
fi
finish "$RC"
