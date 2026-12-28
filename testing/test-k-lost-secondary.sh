#!/bin/bash
# test-k-lost-secondary.sh — Lose a synchronous secondary with unavailableSecondaryPolicy: AllowWrites.
#
# WARNING: cordons all nodes for a few minutes, so that the lost replica stays away.
#
# The replica returns while the primary is frozen. It missed confirmed writes but does not know
# that, so SQL Server would accept a failover to it. The operator must not promote it.
set -uo pipefail
REPORT="$(dirname "$0")/logs/report-test-k-lost-secondary.txt"
source "$(dirname "$0")/lib-ag.sh"
READY_CAP=900
PAUSE_CAP=150
CORDONED=""
POLICY=""

set_policy() { kubectl patch sqlag "$AG" --type=merge -p "{\"spec\":{\"unavailableSecondaryPolicy\":$1}}" >/dev/null; }
uncordon()   { local n; for n in $CORDONED; do kubectl uncordon "$n" >/dev/null; done; CORDONED=""; }
cleanup() {
    uncordon
    [ -z "$POLICY" ] || set_policy "$POLICY"
    write_check_stop
}
trap cleanup EXIT
local_role()   { sql "$1" "SELECT role_desc FROM sys.dm_hadr_availability_replica_states WHERE is_local = 1;" 2>/dev/null | head -1 | tr -d '[:space:]'; }
sync_count()   { sql "$1" "SELECT COUNT(*) FROM sys.availability_replicas WHERE availability_mode_desc = 'SYNCHRONOUS_COMMIT';" | head -1 | tr -d '[:space:]'; }
acked_count()  { kubectl exec write-check -- cat /tmp/acked | wc -l | tr -d ' '; }

echo "=== TEST K: Lost synchronous secondary, writes allowed ===" | tee "$REPORT"
wait_healthy "$READY_CAP" || abort "AG not healthy before the test"
PRIMARY=$(get_primary)
for pod in $(ag_pods); do [ "$pod" = "$PRIMARY" ] || LOST=$pod; done
SYNC=$(sync_count "$PRIMARY")
say "  Primary $PRIMARY, replica to lose $LOST, synchronous replicas $SYNC"
write_check_start
POLICY=$(spec unavailableSecondaryPolicy); POLICY=${POLICY:+\"$POLICY\"}; POLICY=${POLICY:-null}
set_policy '"AllowWrites"' || abort "could not set the policy"

say ""
say "=== Lose the secondary ==="
for n in $(kubectl get nodes --field-selector spec.unschedulable=false -o jsonpath='{.items[*].metadata.name}'); do
    kubectl cordon "$n" >/dev/null && CORDONED="$CORDONED $n"
done
[ -n "$CORDONED" ] || abort "no node was cordoned"
write_check_reset
start=$SECONDS
kubectl exec "$LOST" -c mssql -- bash -c 'kill -9 $(pgrep -x sqlservr)' 2>/dev/null
kubectl delete pod "$LOST" --grace-period=0 --force 2>/dev/null | tee -a "$REPORT"
kubectl wait "sqlag/$AG" --for=condition=ReplicaDegraded=True --timeout=4m >/dev/null || abort "the operator did not report the lost replica"
say "  Reported after $((SECONDS - start))s: $(kubectl get sqlag "$AG" -o jsonpath='{.status.degradedReplicas}')"
sleep 90
before=$(acked_count); sleep 15; after=$(acked_count)
check "writes are confirmed without the replica" [ "$after" -gt "$before" ]
write_check_report test-k-lost
check "no confirmed write was lost" no_writes_lost
check "writes paused less than ${PAUSE_CAP}s" paused_less_than "$PAUSE_CAP"

say ""
say "=== The replica returns while the primary is frozen ==="
kubectl exec "$PRIMARY" -c mssql -- bash -c 'kill -STOP $(pgrep -x sqlservr)' || abort "could not freeze the primary"
uncordon
kubectl wait "pod/$LOST" --for=condition=Ready --timeout=5m >/dev/null || abort "$LOST did not come back"
promoted=no
for _ in $(seq 1 24); do
    [ "$(local_role "$LOST")" = PRIMARY ] && promoted=yes
    sleep 5
done
check "the replica was not promoted" [ "$promoted" = no ]
kubectl exec "$PRIMARY" -c mssql -- bash -c 'kill -CONT $(pgrep -x sqlservr)' 2>/dev/null

say ""
say "=== Recovery ==="
check "all replicas healthy within ${READY_CAP}s" wait_healthy "$READY_CAP"
check "the condition was cleared" kubectl wait "sqlag/$AG" --for=condition=ReplicaDegraded=False --timeout=5m
check "all replicas healthy within ${READY_CAP}s" wait_healthy "$READY_CAP"
check "all $SYNC replicas are synchronous again" [ "$(sync_count "$(get_primary)")" = "$SYNC" ]
write_check_report test-k
check "no confirmed write was lost" no_writes_lost
finish
