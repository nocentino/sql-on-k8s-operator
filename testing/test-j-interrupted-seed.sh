#!/bin/bash
# test-j-interrupted-seed.sh — Kill a replica while it is being seeded, then recover it.
#
# WARNING: drops testdb on the last replica. The other replicas keep their copies.
#
# SQL Server cannot continue an interrupted seed. The operator must report it in the
# ReplicaRecoveryFailed condition and clear that after the recovery steps from the README.
set -uo pipefail
REPORT="$(dirname "$0")/logs/report-test-j-interrupted-seed.txt"
source "$(dirname "$0")/lib-ag.sh"
READY_CAP=1200
MIN_MB=1024   # a smaller database is seeded before the pod can be killed
trap write_check_stop EXIT

copy_state() { sql "$TARGET" "SELECT 'state=' + state_desc + CASE WHEN replica_id IS NULL THEN ' not joined' ELSE ' joined' END FROM sys.databases WHERE name = '$DB';" 2>/dev/null | grep '^state=' | tr -d '\r'; }
restart_count() { kubectl get pod "$TARGET" -o jsonpath='{.status.containerStatuses[0].restartCount}'; }
restart_seed() {
    local mode
    for mode in MANUAL AUTOMATIC; do
        sql "$PRIMARY" "ALTER AVAILABILITY GROUP [$AGNAME] MODIFY REPLICA ON N'$TARGET' WITH (SEEDING_MODE = $mode);" || return 1
    done
}
condition_names_target() {
    local message
    message=$(kubectl get sqlag "$AG" -o jsonpath='{.status.conditions[?(@.type=="ReplicaRecoveryFailed")].reason}: {.status.conditions[?(@.type=="ReplicaRecoveryFailed")].message}')
    say "  $message"
    [[ "$message" == SeedingInterrupted:*"$TARGET"* ]]
}

echo "=== TEST J: Interrupted seeding ===" | tee "$REPORT"
wait_healthy "$READY_CAP" || abort "AG not healthy before the test"
[ "$(condition ReplicaRecoveryFailed)" != "True" ] || abort "ReplicaRecoveryFailed is already set"
AGNAME=$(spec agName); TARGET="$AG-$(($(replica_count) - 1))"; PRIMARY=$(get_primary)
if [ "$PRIMARY" = "$TARGET" ]; then
    planned_failover "$AG-0" || abort "could not move the primary off $TARGET"
    wait_healthy "$READY_CAP" || abort "AG not healthy after the planned failover"
    PRIMARY=$(get_primary)
fi
say "  Primary $PRIMARY, replica to interrupt $TARGET"
write_check_start

size=$(sql "$PRIMARY" "USE [$DB]; SELECT SUM(used_page_count) / 128 FROM sys.dm_db_partition_stats;" | grep -E '^[0-9]+$' | head -1)
if [ "${size:-0}" -lt "$MIN_MB" ]; then
    say "  $DB uses ${size:-0} MB; adding rows until it uses at least $MIN_MB MB"
    sql "$PRIMARY" "USE [$DB];
IF OBJECT_ID('dbo.seed_filler') IS NULL CREATE TABLE dbo.seed_filler (id INT IDENTITY PRIMARY KEY, filler CHAR(8000) NOT NULL);
DECLARE @batches INT = ($MIN_MB - ${size:-0}) * 128 / 8000 + 1;
WHILE @batches > 0
BEGIN
    INSERT dbo.seed_filler (filler) SELECT TOP (8000) 'x' FROM sys.all_columns a CROSS JOIN sys.all_columns b;
    SET @batches -= 1;
END" >/dev/null || abort "could not enlarge $DB"
    wait_healthy "$READY_CAP" || abort "AG not healthy after enlarging $DB"
fi
# Nothing backs up the test database, so its log grows and would be seeded too.
sql "$PRIMARY" "USE [$DB]; BACKUP LOG [$DB] TO DISK = 'NUL'; CHECKPOINT; BACKUP LOG [$DB] TO DISK = 'NUL'; DBCC SHRINKFILE (2, 256) WITH NO_INFOMSGS;" >/dev/null \
    || abort "could not trim the log of $DB"

say ""
say "=== Interrupt the seed ==="
[ "$(get_primary)" = "$PRIMARY" ] || abort "the primary changed; not dropping anything"
sql "$TARGET" "ALTER DATABASE [$DB] SET HADR OFF; WAITFOR DELAY '00:00:03'; DROP DATABASE [$DB];" || abort "could not drop $DB on $TARGET"
restart_seed || abort "could not start the seed"
sql "$TARGET" "DECLARE @i INT = 0;
WHILE @i < 300 AND NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = '$DB' AND state_desc = 'RESTORING')
BEGIN WAITFOR DELAY '00:00:00.200'; SET @i += 1; END" >/dev/null
start=$SECONDS
kubectl delete pod "$TARGET" --grace-period=0 --force 2>/dev/null | tee -a "$REPORT"
kubectl wait "sqlag/$AG" --for=condition=ReplicaRecoveryFailed=True --timeout=6m >/dev/null \
    || abort "the operator did not report the interrupted seed; copy on $TARGET: $(copy_state)"
say "  Reported after $((SECONDS - start))s"
check "the condition names the replica" condition_names_target
check "the copy is incomplete" [ "$(copy_state)" = "state=RESTORING not joined" ]

say ""
say "=== Recover with the README steps ==="
sql "$TARGET" "IF EXISTS (SELECT 1 FROM sys.databases WHERE name = '$DB' AND state_desc = 'RESTORING' AND replica_id IS NULL) DROP DATABASE [$DB];"
restart_seed || abort "could not restart the seed"
restarts=$(restart_count)
check "all replicas healthy within ${READY_CAP}s" wait_healthy "$READY_CAP"
[ "$(restart_count)" = "$restarts" ] \
    || say "  SQL Server on $TARGET restarted during the recovery; look for Msg 701 in its error log and raise the memory limit"
check "the condition was cleared" kubectl wait "sqlag/$AG" --for=condition=ReplicaRecoveryFailed=False --timeout=3m
write_check_report test-j
check "no confirmed write was lost" no_writes_lost
finish
