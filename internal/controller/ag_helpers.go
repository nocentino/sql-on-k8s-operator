/*
Copyright 2026 Anthony Nocentino

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as published by
the Free Software Foundation, either version 3 of the License, or
(at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.
*/

package controller

import (
	"fmt"
	"strings"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
)

// Container, endpoint, and label constants used across the AG controller.
// Keeping them here (rather than magic strings sprinkled in the code) makes
// future renames safe and grep-friendly.
const (
	// containerName is the single SQL Server container inside every managed pod.
	containerName = "mssql"
	// agEndpointName is the T-SQL endpoint name created on every replica during
	// bootstrap for HADR mirroring. Must be a valid SQL identifier.
	agEndpointName = "AGEP"
	// agFinalizer blocks deletion of the CR until the controller has had a chance
	// to clean up controller-local state (recovery timers in sync.Map) keyed by
	// this AG. Kubernetes owner references already handle the StatefulSet/Service
	// tear-down, so the finalizer does not issue any SQL (the pods may already
	// be gone).
	agFinalizer = "sql.mssql.microsoft.com/ag-finalizer"
)

// clearAllRecoveryState removes every entry in the shared sync.Map that was
// keyed by this AG's namespace/name prefix. Called from the finalizer path so
// a deleted AG does not leak timer state into the next AG that happens to be
// created with the same name.
func (r *SQLServerAvailabilityGroupReconciler) clearAllRecoveryState(ag *sqlv1alpha1.SQLServerAvailabilityGroup) {
	prefix := ag.Namespace + "/" + ag.Name + "/"
	r.reseatFirstFailureTime.Range(func(key, _ any) bool {
		if s, ok := key.(string); ok && strings.HasPrefix(s, prefix) {
			r.reseatFirstFailureTime.Delete(key)
		}
		return true
	})
}

// podNameForReplica returns the pod name for the replica at index i in the
// StatefulSet. Centralising the naming convention here means a future rename
// (e.g. to support the "replicaset" PodManagementPolicy naming) needs to
// change a single line.
func podNameForReplica(ag *sqlv1alpha1.SQLServerAvailabilityGroup, i int) string {
	return fmt.Sprintf("%s-%d", ag.Name, i)
}

// preStopScript is executed by the container's lifecycle.preStop hook when a
// pod is about to be removed. It attempts a clean planned failover from the
// current primary to a HEALTHY synchronous secondary so draining the pod does
// not leave the AG headless, then shuts SQL Server down.
//
// The shutdown is explicit because the image's launch script (PID 1) ignores
// SIGTERM: without it SQL Server runs until the grace period ends and is killed,
// which leaves the primary waiting on a dead connection.
//
// Extracted to a constant so the shell is reviewable and unit-testable rather
// than being lost in a >1 KB one-liner inside buildAGStatefulSet. Uses the
// SQLCMDPASSWORD environment variable (populated from MSSQL_SA_PASSWORD) so
// the SA password never appears on sqlcmd's command line.
const preStopScript = `set -o pipefail
export SQLCMDPASSWORD="${MSSQL_SA_PASSWORD}"
failover() {
# Defence in depth: $AG_NAME is injected into a T-SQL statement below. The CRD
# already pattern-validates agName at admission, but if admission is bypassed
# (e.g. --validate=false) this guard prevents brackets/quotes from escaping the
# bracket-delimited identifier. Must match quoteBracketIdentifier's safe subset.
if ! printf %s "$AG_NAME" | grep -qE '^[A-Za-z_][A-Za-z0-9_]*$'; then
    echo "preStop: invalid AG_NAME value; skipping failover" >&2
    return 0
fi
ROLE=$(/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -h -1 -W -l 5 -t 5 \
    -Q "SET NOCOUNT ON; SELECT role FROM sys.dm_hadr_availability_replica_states WHERE is_local = 1" \
    2>/dev/null | head -1 | tr -d '[:space:]')
if [ "$ROLE" != "1" ]; then return 0; fi
TARGET=$(/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -h -1 -W -l 5 -t 5 \
    -Q "SET NOCOUNT ON;
        SELECT TOP 1 ar.replica_server_name
        FROM sys.dm_hadr_availability_replica_states ars
        JOIN sys.availability_replicas ar ON ars.replica_id = ar.replica_id
        JOIN sys.availability_groups ag ON ar.group_id = ag.group_id
        WHERE ag.cluster_type_desc = 'EXTERNAL'
          AND ar.availability_mode_desc = 'SYNCHRONOUS_COMMIT'
          AND ars.role_desc = 'SECONDARY'
          AND ars.synchronization_health_desc = 'HEALTHY'
          AND ars.connected_state_desc = 'CONNECTED'
        ORDER BY ar.replica_server_name" \
    2>/dev/null | head -1 | tr -d '[:space:]')
if [ -z "$TARGET" ]; then return 0; fi
SVC="${HOSTNAME%-*}-headless"
PROMOTE="EXEC sp_set_session_context @key = N'external_cluster', @value = N'yes'; ALTER AVAILABILITY GROUP [$AG_NAME] FAILOVER;"
REMOTE="${TARGET}.${SVC},1433"
/opt/mssql-tools18/bin/sqlcmd -S "$REMOTE" -U sa -C -b -l 5 -t 5 -Q "SELECT 1" >/dev/null 2>&1 || return 0
# Promoting while this replica is still PRIMARY can leave two primaries.
/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -l 5 -t 15 -Q "ALTER AVAILABILITY GROUP [$AG_NAME] OFFLINE;" >/dev/null 2>&1
if ! /opt/mssql-tools18/bin/sqlcmd -S "$REMOTE" -U sa -C -b -l 5 -t 30 -Q "$PROMOTE" >/dev/null 2>&1; then
    /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -l 5 -t 15 -Q "$PROMOTE" >/dev/null 2>&1
fi
}
failover
if [ "$ROLE" = "2" ]; then
    # The primary holds every commit for a secondary that disappears without being suspended.
    /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -l 5 -t 15 -Q "SET NOCOUNT ON;
        DECLARE @s nvarchar(max) = N'';
        SELECT @s += N'ALTER DATABASE ' + QUOTENAME(DB_NAME(database_id)) + N' SET HADR SUSPEND;'
        FROM sys.dm_hadr_database_replica_states WHERE is_local = 1 AND is_suspended = 0;
        EXEC(@s);" >/dev/null 2>&1
fi
/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -l 5 -t 45 -Q "SHUTDOWN" >/dev/null 2>&1
exit 0
`

// probeScript is the shell one-liner used by both liveness and readiness probes.
// It connects to the local SQL Server, runs a sentinel query, and exits non-zero
// on any failure. SQLCMDPASSWORD is sourced from the MSSQL_SA_PASSWORD env var so
// the password never appears on the sqlcmd command line (visible to ps inside the pod).
//
// Correctness notes -- earlier versions used `sqlcmd -Q "SELECT 1" 2>&1 | grep -q "1"`
// which silently passed against a frozen/unreachable SQL Server because:
//  1. `2>&1` piped sqlcmd's error messages (containing digits like "Driver 18" and
//     "Timeout error [258]") into grep's input, so `grep -q "1"` always matched.
//  2. Without `set -o pipefail`, the pipeline's exit status came from grep, not
//     sqlcmd -- masking sqlcmd's non-zero exit from `-b`.
//
// This version fixes both issues:
//   - `set -o pipefail` surfaces sqlcmd's non-zero exit through the pipe.
//   - `-l 5 -t 5` cap the login and query timeouts at 5s each so a stalled server
//     fails within the probe's TimeoutSeconds budget.
//   - A unique sentinel `PROBEOK` anchored with `^PROBEOK$` cannot be accidentally
//     matched by any ODBC/sqlcmd error text.
//   - `SET NOCOUNT ON` suppresses the "(1 rows affected)" line so only the sentinel
//     reaches grep.
//   - `2>/dev/null` drops sqlcmd stderr entirely (kubelet captures it from the
//     container exec anyway) so it can never pollute grep's input.
const probeScript = `set -o pipefail; SQLCMDPASSWORD="${MSSQL_SA_PASSWORD}" /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -l 5 -t 5 -Q "SET NOCOUNT ON; SELECT 'PROBEOK'" 2>/dev/null | grep -q '^PROBEOK$'`

// readinessProbeScript extends probeScript with a storage-failure check that only
// applies when the local replica is PRIMARY. When the primary loses its volume,
// SQL Server keeps answering on the network but takes the affected databases to
// SUSPECT / RECOVERY_PENDING / OFFLINE (errors 823/824/9001). sp_server_diagnostics
// does NOT surface this (its io_subsystem component can only report clean|warning),
// so the readiness probe is the signal that flips the pod NotReady and starts the
// automatic failover timer. The listener still publishes the pod until failover,
// because it includes not-ready pods. Secondaries are exempt because
// RESTORING/RECOVERING are normal there.
//
// Liveness intentionally keeps the plain probeScript: restarting the container
// would not fix storage and would destroy the errorlog needed for diagnosis.
const readinessProbeScript = `set -o pipefail; SQLCMDPASSWORD="${MSSQL_SA_PASSWORD}" /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b -l 5 -t 5 -Q "SET NOCOUNT ON; IF EXISTS (SELECT 1 FROM sys.databases d JOIN sys.dm_hadr_database_replica_states drs ON drs.database_id = d.database_id AND drs.is_local = 1 JOIN sys.dm_hadr_availability_replica_states rs ON rs.replica_id = drs.replica_id AND rs.is_local = 1 WHERE rs.role_desc = 'PRIMARY' AND d.state_desc IN ('SUSPECT','RECOVERY_PENDING','OFFLINE','EMERGENCY')) SELECT 'DBFAIL' ELSE SELECT 'PROBEOK'" 2>/dev/null | grep -q '^PROBEOK$'`
