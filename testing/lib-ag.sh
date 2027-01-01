#!/bin/bash
# lib-ag.sh — Helpers shared by write-check.sh and tests F to J. Source it, do not run it.
#
# Uses the current kubectl context and namespace, like the other scripts.

AG=mssql-ag
DB="${DB:-testdb}"
OPERATOR_NS=sql-on-k8s-operator-system
OPERATOR=deployment/sql-on-k8s-operator-controller-manager
LOGDIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/logs"
REPORT="${REPORT:-/dev/null}"
FAILED=0
mkdir -p "$LOGDIR"

say()   { echo "$@" | tee -a "$REPORT"; }
abort() { say "ABORTED: $*"; exit 1; }
check() {
    local what=$1; shift
    if "$@"; then say "  PASS: $what"; else say "  FAIL: $what"; FAILED=1; fi
}
finish() {
    say ""
    if [ "$FAILED" -eq 0 ]; then say "RESULT: PASS"; else say "RESULT: FAIL"; fi
    say "Completed: $(date -u)"
    exit "$FAILED"
}

# sql <pod> <query>: the password never leaves the pod.
sql() {
    printf 'SET NOCOUNT ON; %s\nGO\n' "$2" | kubectl exec -i "$1" -c mssql -- /bin/bash -c \
        'SQLCMDPASSWORD="$MSSQL_SA_PASSWORD" /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -h -1 -W -s "|"'
}

spec()          { kubectl get sqlag "$AG" -o jsonpath="{.spec.$1}"; }
condition()     { kubectl get sqlag "$AG" -o jsonpath="{.status.conditions[?(@.type==\"$1\")].status}"; }
replica_count() { spec 'replicas[*].name' | wc -w | tr -d ' '; }
ag_pods()       { local i; for i in $(seq 0 $(($(replica_count) - 1))); do echo "$AG-$i"; done; }
pod_uids()      { kubectl get pods -l "app=$AG" -o jsonpath='{range .items[*]}{.metadata.name} {.metadata.uid}{"\n"}{end}' | sort; }

# Prints the primary according to SQL Server; fails unless exactly one replica has that role.
get_primary() {
    local pod found=""
    for pod in $(ag_pods); do
        if sql "$pod" "SELECT role_desc FROM sys.dm_hadr_availability_replica_states WHERE is_local = 1;" 2>/dev/null | grep -q '^PRIMARY'; then
            found="$found $pod"
        fi
    done
    # shellcheck disable=SC2086
    set -- $found
    [ $# -eq 1 ] && echo "$1"
}

is_healthy() {
    local n primary healthy ready
    n=$(replica_count)
    primary=$(get_primary) || return 1
    healthy=$(sql "$primary" "SELECT COUNT(*) FROM sys.dm_hadr_availability_replica_states WHERE synchronization_health_desc = 'HEALTHY';" 2>/dev/null | head -1 | tr -d '[:space:]')
    ready=$(kubectl get pods -l "app=$AG" -o jsonpath='{range .items[*]}{.status.conditions[?(@.type=="Ready")].status}{"\n"}{end}' | grep -c True)
    [ "$healthy" = "$n" ] && [ "$ready" = "$n" ] && [ "$(condition RolloutInProgress)" != "True" ]
}

wait_healthy() {
    local cap=$1 start=$SECONDS
    while [ $((SECONDS - start)) -lt "$cap" ]; do
        if is_healthy; then
            say "  All $(replica_count) replicas healthy after $((SECONDS - start))s, primary $(get_primary)"
            return 0
        fi
        sleep 3
    done
    say "  Not healthy after ${cap}s"
    return 1
}

planned_failover() {
    local target=$1 start=$SECONDS old ag_name
    old=$(get_primary) || return 1
    ag_name=$(spec agName)
    # Otherwise the old primary keeps confirming writes that the new one never receives.
    sql "$old" "ALTER AVAILABILITY GROUP [$ag_name] OFFLINE;" | tee -a "$REPORT"
    sql "$target" "EXEC sp_set_session_context @key = N'external_cluster', @value = N'yes'; ALTER AVAILABILITY GROUP [$ag_name] FAILOVER;" | tee -a "$REPORT"
    while [ $((SECONDS - start)) -lt 120 ]; do
        [ "$(get_primary)" = "$target" ] && return 0
        sleep 2
    done
    return 1
}

# ── Confirmed-write check ────────────────────────────────────────────────────

write_check_start() {
    local primary image secret key listener port i
    primary=$(get_primary) || abort "no single primary"
    sql "$primary" "SELECT database_name FROM sys.availability_databases_cluster;" | grep -qx "$DB" \
        || abort "$DB is not in the AG; run setup-db.sh first"
    sql "$primary" "DROP TABLE IF EXISTS [$DB].dbo.write_check; CREATE TABLE [$DB].dbo.write_check (id INT IDENTITY PRIMARY KEY, ts DATETIME2 DEFAULT SYSUTCDATETIME());" \
        || abort "could not create the write_check table"

    image=$(spec image); listener=$(spec listener.name); port=$(spec listener.port)
    secret=$(spec saPasswordSecretRef.name); key=$(spec saPasswordSecretRef.key)
    write_check_stop
    kubectl apply -f - >/dev/null <<EOF || abort "could not create the write-check pod"
apiVersion: v1
kind: Pod
metadata:
  name: write-check
spec:
  restartPolicy: Never
  terminationGracePeriodSeconds: 0
  containers:
    - name: writer
      image: ${image}
      env:
        - name: SQLCMDPASSWORD
          valueFrom: {secretKeyRef: {name: ${secret}, key: ${key}}}
      resources:
        requests: {cpu: 50m, memory: 64Mi}
        limits: {cpu: 300m, memory: 256Mi}
      command: ["/bin/bash", "-c"]
      args:
        - |
          touch /tmp/acked
          # SIGKILL: sqlcmd ignores SIGTERM while it waits for a server that is gone.
          while true; do
            id=\$(timeout -s KILL 8 /opt/mssql-tools18/bin/sqlcmd -S ${listener},${port:-1433} -U sa -C -b -h -1 -W -l 2 -t 5 \
              -Q "SET NOCOUNT ON; INSERT [${DB}].dbo.write_check DEFAULT VALUES; SELECT CAST(SCOPE_IDENTITY() AS INT);" 2>/dev/null | head -1 | tr -d '[:space:]')
            [[ "\$id" =~ ^[0-9]+\$ ]] && echo "\$(date +%s.%N) \$id" >> /tmp/acked
          done
EOF
    kubectl wait pod/write-check --for=condition=Ready --timeout=3m >/dev/null || abort "write-check pod did not start"
    for i in $(seq 1 30); do
        kubectl exec write-check -- test -s /tmp/acked && return 0
        sleep 1
    done
    abort "no write was confirmed through $listener"
}

# Sets ACKED, MISSING and MAX_GAP for the writes confirmed since the start or the last reset.
write_check_report() {
    local base="$LOGDIR/write-check-$1" primary now
    primary=$(get_primary) || { say "  Write check: no single primary"; ACKED=0; MISSING=unknown; MAX_GAP=999; return 1; }
    # The confirmed list is read before the table, so a write in between cannot look lost.
    now=$(kubectl exec write-check -- date +%s.%N)
    kubectl exec write-check -- cat /tmp/acked > "$base.acked"
    # READPAST: a stalled insert holds its lock, and it was not confirmed anyway.
    sql "$primary" "SELECT id FROM [$DB].dbo.write_check WITH (READPAST);" > "$base.found" \
        || { say "  Write check: could not read the table on $primary"; ACKED=0; MISSING=unknown; MAX_GAP=999; return 1; }
    grep -E '^[0-9]+$' "$base.found" | LC_ALL=C sort > "$base.rows" && mv "$base.rows" "$base.found"
    awk '{print $2}' "$base.acked" | LC_ALL=C sort > "$base.ids"
    ACKED=$(wc -l < "$base.ids" | tr -d ' ')
    MISSING=$(LC_ALL=C comm -23 "$base.ids" "$base.found" | wc -l | tr -d ' ')
    MAX_GAP=$(awk -v now="$now" 'NR > 1 && $1 - prev > max {max = $1 - prev} {prev = $1} END {if (NR && now - prev > max) max = now - prev; printf "%.1f", NR ? max : 999}' "$base.acked")
    say "  Write check: confirmed=$ACKED missing=$MISSING longest pause=${MAX_GAP}s"
}

write_check_reset() { kubectl exec write-check -- bash -c ': > /tmp/acked'; }
write_check_stop()  { kubectl delete pod write-check --ignore-not-found --grace-period=0 --force >/dev/null 2>&1; }

no_writes_lost()    { [ "$MISSING" = 0 ] && [ "$ACKED" -gt 0 ]; }
paused_less_than()  { awk -v gap="$MAX_GAP" -v cap="$1" 'BEGIN {exit !(gap < cap)}'; }
