#!/bin/bash
# test-h-recreate-ag.sh — Delete the AG resource and create it again over the same volumes.
#
# The primary is moved off pod-0 first: an operator that assumes pod-0 is the primary would
# recreate the AG there. Clients are disconnected while the pods are gone, so the pause is
# reported but not checked. The resource is saved to logs/test-h-ag.json and applied again
# even if the test is interrupted.
set -uo pipefail
REPORT="$(dirname "$0")/logs/report-test-h-recreate-ag.txt"
source "$(dirname "$0")/lib-ag.sh"
READY_CAP=600
SAVED="$LOGDIR/test-h-ag.json"
DELETED=false

restore() { kubectl apply -f "$SAVED" | tee -a "$REPORT" && DELETED=false; }
cleanup() { $DELETED && restore; write_check_stop; }
trap cleanup EXIT

group_id()     { sql "$1" "SELECT group_id FROM sys.availability_groups_cluster;" | head -1 | tr -d '[:space:]'; }
volumes()      { kubectl get pvc -l "app=$AG" -o jsonpath='{range .items[*]}{.metadata.name} {.spec.volumeName}{"\n"}{end}' | sort; }

echo "=== TEST H: Recreate the AG resource ===" | tee "$REPORT"
wait_healthy "$READY_CAP" || abort "AG not healthy before the test"
PRIMARY=$(get_primary)
if [ "$PRIMARY" = "$AG-0" ]; then
    say "  Moving the primary to $AG-1"
    planned_failover "$AG-1" || abort "planned failover failed"
    wait_healthy "$READY_CAP" || abort "AG not healthy after the planned failover"
    PRIMARY=$(get_primary)
fi
ID=$(group_id "$PRIMARY"); VOLUMES=$(volumes)
[ -n "$ID" ] || abort "could not read the AG id"
[ "$(echo "$VOLUMES" | grep -c .)" -eq "$(replica_count)" ] || abort "expected one volume claim per replica"
kubectl get sqlag "$AG" -o json | python3 -c '
import json, sys
ag = json.load(sys.stdin)
ag.pop("status", None)
ag["metadata"] = {k: ag["metadata"][k] for k in ("name", "namespace", "labels") if k in ag["metadata"]}
json.dump(ag, sys.stdout, indent=2)' > "$SAVED" || abort "could not save the AG resource"
say "  Primary $PRIMARY, AG id $ID"
write_check_start

DELETED=true
kubectl delete sqlag "$AG" --timeout=3m | tee -a "$REPORT"
kubectl wait pod -l "app=$AG" --for=delete --timeout=5m >/dev/null || abort "the pods did not stop"
check "the volumes were kept" [ "$(volumes)" = "$VOLUMES" ]
start=$SECONDS
restore
kubectl wait "sqlag/$AG" --for=jsonpath='{.status.initializationComplete}'=true --timeout=15m >/dev/null || abort "the AG was not initialized"
say "  Initialized after $((SECONDS - start))s"
check "all replicas healthy within ${READY_CAP}s" wait_healthy "$READY_CAP"
say "  Healthy $((SECONDS - start))s after the resource was created"

NOW=$(get_primary)
write_check_report test-h
check "$PRIMARY is the primary again" [ "$NOW" = "$PRIMARY" ]
check "the AG is the same one, not a new one" [ "$(group_id "$NOW")" = "$ID" ]
check "no confirmed write was lost" no_writes_lost
finish
