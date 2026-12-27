#!/bin/bash
# test-i-add-replica.sh — Add a replica under write load, fail over to it, change its settings.
#
# Replicas cannot be removed, so the AG keeps the new one. Run phase1-deploy.sh to start over.
# The cluster needs room for one more SQL Server pod.
set -uo pipefail
REPORT="$(dirname "$0")/logs/report-test-i-add-replica.txt"
source "$(dirname "$0")/lib-ag.sh"
MAX_PAUSE=10
READY_CAP=600
SEED_CAP=1200
trap write_check_stop EXIT

settings() { sql "$(get_primary)" "SELECT availability_mode_desc, secondary_role_allow_connections_desc FROM sys.availability_replicas WHERE replica_server_name = '$NEW';" | head -1 | tr -d '[:space:]'; }
wait_settings() {
    local i
    for i in $(seq 1 40); do
        [ "$(settings)" = "$1" ] && return 0
        sleep 3
    done
    say "  Settings are $(settings)"
    return 1
}
rows() { sql "$1" "SELECT COUNT(*) FROM [$DB].dbo.write_check WHERE id <= $2;" | head -1 | tr -d '[:space:]'; }
same_rows() {
    local last expected i
    last=$(sql "$(get_primary)" "SELECT MAX(id) FROM [$DB].dbo.write_check;" | head -1 | tr -d '[:space:]')
    expected=$(rows "$(get_primary)" "$last")
    # A readable secondary applies the log slightly after the primary commits.
    for i in $(seq 1 10); do
        [ "$(rows "$NEW" "$last")" = "$expected" ] && { say "  $NEW has all $expected rows"; return 0; }
        sleep 2
    done
    return 1
}
insert_in_middle_rejected() {
    local out
    out=$(kubectl patch sqlag "$AG" --type=json --dry-run=server -p \
        '[{"op":"add","path":"/spec/replicas/1","value":{"name":"in-the-middle","availabilityMode":"SynchronousCommit","failoverMode":"Automatic"}}]' 2>&1)
    say "  $out"
    echo "$out" | grep -q "must keep its position"
}

echo "=== TEST I: Add a replica ===" | tee "$REPORT"
wait_healthy "$READY_CAP" || abort "AG not healthy before the test"
INDEX=$(replica_count); NEW="$AG-$INDEX"; ORIGINAL=$(get_primary)
check "a replica in the middle of the list is rejected" insert_in_middle_rejected
write_check_start

say ""
say "=== Add $NEW ==="
write_check_reset; start=$SECONDS
kubectl patch sqlag "$AG" --type=json -p \
    "[{\"op\":\"add\",\"path\":\"/spec/replicas/-\",\"value\":{\"name\":\"added-$INDEX\",\"availabilityMode\":\"SynchronousCommit\",\"failoverMode\":\"Automatic\",\"readableSecondary\":true}}]" \
    | tee -a "$REPORT" || abort "could not add the replica"
check "all replicas healthy within ${SEED_CAP}s" wait_healthy "$SEED_CAP"
[ "$FAILED" -eq 0 ] || abort "$NEW did not become healthy; check its memory limit and the ReplicaRecoveryFailed condition"
say "  $NEW joined and seeded in $((SECONDS - start))s"
write_check_report test-i-add
check "$NEW is synchronous and readable" wait_settings "SYNCHRONOUS_COMMIT|ALL"
check "$NEW has the same data as the primary" same_rows
check "no confirmed write was lost" no_writes_lost
check "writes paused for less than ${MAX_PAUSE}s" paused_less_than "$MAX_PAUSE"

say ""
say "=== Fail over to $NEW and back ==="
write_check_reset
for target in "$NEW" "$ORIGINAL"; do
    check "$target became the only primary" planned_failover "$target"
    check "all replicas healthy within ${READY_CAP}s" wait_healthy "$READY_CAP"
done
write_check_report test-i-failover
check "no confirmed write was lost" no_writes_lost

say ""
say "=== Make $NEW asynchronous and not readable ==="
write_check_reset
kubectl patch sqlag "$AG" --type=json -p \
    "[{\"op\":\"replace\",\"path\":\"/spec/replicas/$INDEX/availabilityMode\",\"value\":\"AsynchronousCommit\"},{\"op\":\"replace\",\"path\":\"/spec/replicas/$INDEX/failoverMode\",\"value\":\"Manual\"},{\"op\":\"replace\",\"path\":\"/spec/replicas/$INDEX/readableSecondary\",\"value\":false}]" \
    | tee -a "$REPORT"
check "SQL Server has the new settings" wait_settings "ASYNCHRONOUS_COMMIT|NO"
check "all replicas healthy within ${READY_CAP}s" wait_healthy "$READY_CAP"
write_check_report test-i-settings
check "no confirmed write was lost" no_writes_lost
finish
