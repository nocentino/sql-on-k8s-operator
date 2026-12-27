#!/bin/bash
# test-g-operator-upgrade.sh — Change the operator image under write load.
#
# Usage: ./testing/test-g-operator-upgrade.sh <image>
#
# Pods may restart only if the new version generates a different pod template.
# This changes the image only: apply new CRDs and RBAC first if the version needs them.
set -uo pipefail
IMAGE="${1:?Usage: $0 <operator image>}"
REPORT="$(dirname "$0")/logs/report-test-g-operator-upgrade.txt"
source "$(dirname "$0")/lib-ag.sh"
MAX_PAUSE=10
READY_CAP=600
trap write_check_stop EXIT

revision()     { kubectl get statefulset "$AG" -o jsonpath='{.status.updateRevision}'; }
all_replaced() { [ -z "$(comm -12 <(echo "$1") <(pod_uids))" ]; }

echo "=== TEST G: Operator upgrade ===" | tee "$REPORT"
wait_healthy "$READY_CAP" || abort "AG not healthy before the test"
OLD_IMAGE=$(kubectl -n "$OPERATOR_NS" get "$OPERATOR" -o jsonpath='{.spec.template.spec.containers[?(@.name=="manager")].image}')
[ "$OLD_IMAGE" != "$IMAGE" ] || abort "the operator already runs $IMAGE"
say "From: $OLD_IMAGE"
say "To:   $IMAGE"
before=$(pod_uids); old_revision=$(revision)
write_check_start

kubectl -n "$OPERATOR_NS" set image "$OPERATOR" "manager=$IMAGE" | tee -a "$REPORT"
kubectl -n "$OPERATOR_NS" rollout status "$OPERATOR" --timeout=5m >/dev/null || abort "the operator did not start"

# The new version has to become leader and reconcile before the template can change.
for _ in $(seq 1 40); do
    [ "$(revision)" != "$old_revision" ] && break
    sleep 3
done
if [ "$(revision)" != "$old_revision" ]; then
    say "  The new version changed the pod template; waiting for the rollout"
    kubectl wait "sqlag/$AG" --for=condition=RolloutInProgress=False --timeout=20m >/dev/null || abort "the rollout did not finish"
    check "all replicas healthy within ${READY_CAP}s" wait_healthy "$READY_CAP"
    check "every pod was replaced" all_replaced "$before"
else
    say "  The pod template did not change"
    check "all replicas healthy within ${READY_CAP}s" wait_healthy "$READY_CAP"
    check "no pod was restarted" [ "$before" = "$(pod_uids)" ]
fi
write_check_report test-g
check "no confirmed write was lost" no_writes_lost
check "writes paused for less than ${MAX_PAUSE}s" paused_less_than "$MAX_PAUSE"
finish
