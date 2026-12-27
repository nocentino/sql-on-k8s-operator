#!/bin/bash
# test-f-template-change.sh — Change the pod template twice under write load (issue #4).
#
# Round 1 changes the CPU limit, round 2 restores it. Each round must replace every pod,
# one at a time, and move the primary role to an updated replica before its pod restarts.
set -uo pipefail
REPORT="$(dirname "$0")/logs/report-test-f-template-change.txt"
source "$(dirname "$0")/lib-ag.sh"
MAX_PAUSE=10
READY_CAP=600

# Records once per second how many pods are running and not being deleted.
sample_running() {
    local out
    while true; do
        out=$(kubectl get pods -l "app=$AG" -o jsonpath='{range .items[*]}{.metadata.deletionTimestamp}{"|"}{.status.containerStatuses[0].state.running.startedAt}{"\n"}{end}' 2>/dev/null) \
            && echo "$out" | grep -c '^|.'
        sleep 1
    done
}
cleanup() { kill "${SAMPLER:-}" 2>/dev/null; write_check_stop; }
trap cleanup EXIT

all_replaced()  { [ -z "$(comm -12 <(echo "$1") <(pod_uids))" ]; }
one_at_a_time() { [ "$(sort -n "$1" | head -1)" -ge $(($(replica_count) - 1)) ]; }
have_limit()    { [ "$(kubectl get pods -l "app=$AG" -o jsonpath='{range .items[*]}{.spec.containers[0].resources.limits.cpu}{"\n"}{end}' | sort -u)" = "$1" ]; }

echo "=== TEST F: Pod template change ===" | tee "$REPORT"
wait_healthy "$READY_CAP" || abort "AG not healthy before the test"
ORIGINAL=$(spec resources.limits.cpu)
[ -n "$ORIGINAL" ] || abort "spec.resources.limits.cpu is not set"
CHANGED=1500m; [ "$ORIGINAL" = "$CHANGED" ] && CHANGED=1400m
write_check_start

for limit in "$CHANGED" "$ORIGINAL"; do
    say ""
    say "=== CPU limit $limit ==="
    before=$(pod_uids); old_primary=$(get_primary); start=$SECONDS
    samples="$LOGDIR/test-f-running-$limit.txt"
    write_check_reset
    sample_running > "$samples" & SAMPLER=$!

    kubectl patch sqlag "$AG" --type=merge -p "{\"spec\":{\"resources\":{\"limits\":{\"cpu\":\"$limit\"}}}}" | tee -a "$REPORT"
    kubectl wait "sqlag/$AG" --for=condition=RolloutInProgress=True --timeout=2m >/dev/null || abort "the rollout did not start"
    kubectl wait "sqlag/$AG" --for=condition=RolloutInProgress=False --timeout=20m >/dev/null || abort "the rollout did not finish"
    say "  Rollout finished after $((SECONDS - start))s"
    check "all replicas healthy within ${READY_CAP}s" wait_healthy "$READY_CAP"
    kill "$SAMPLER" 2>/dev/null; wait "$SAMPLER" 2>/dev/null

    write_check_report "test-f-$limit"
    check "every pod was replaced" all_replaced "$before"
    check "every pod has the new limit" have_limit "$limit"
    check "at most one pod was down at a time" one_at_a_time "$samples"
    check "primary moved away from $old_primary" [ "$(get_primary)" != "$old_primary" ]
    check "no confirmed write was lost" no_writes_lost
    check "writes paused for less than ${MAX_PAUSE}s" paused_less_than "$MAX_PAUSE"
done
finish
