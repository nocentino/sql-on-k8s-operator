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

// Package sqlutil provides helpers for executing T-SQL queries against SQL Server
// from within the Kubernetes operator via kubectl exec into the pod.
package sqlutil

import (
	"bytes"
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
)

// DefaultExecTimeout caps every sqlcmd invocation. Without this bound a stuck
// SQL Server (CrashLoopBackOff mid-exec, network-partitioned pod, etc.) can
// hang a reconcile goroutine indefinitely. 30 s is long enough for the slowest
// observed CREATE AVAILABILITY GROUP / JOIN operations and short enough to
// keep the reconciler responsive.
const DefaultExecTimeout = 30 * time.Second

// stateQueryTimeout bounds role and health queries, so that a frozen SQL Server cannot delay a failover.
const stateQueryTimeout = 5 * time.Second

// Executor runs T-SQL statements inside a running SQL Server pod using kubectl exec.
type Executor struct {
	Client     kubernetes.Interface
	RestConfig *rest.Config
}

// ExecResult holds the stdout/stderr from a kubectl exec operation.
type ExecResult struct {
	Stdout string
	Stderr string
}

// ExecSQL executes a T-SQL query inside the named pod/container using sqlcmd.
//
// The SA password is NEVER passed on the sqlcmd command line (which would expose
// it via the pod's /proc/*/cmdline). Instead, a shell wrapper reads the already-
// populated MSSQL_SA_PASSWORD container environment variable — populated from
// the same Kubernetes Secret the caller uses — and forwards it to sqlcmd via
// the SQLCMDPASSWORD variable that sqlcmd consults before falling back to -P.
// The query text is piped to sqlcmd's stdin (no argv exposure either).
//
// saPassword remains in the signature to let callers signal "we verified the
// Secret exists and is reachable". It is intentionally unused by this function.
//
// ctx is automatically bounded by DefaultExecTimeout if the caller did not set
// a deadline; this protects the reconciler from a stuck sqlcmd invocation.
func (e *Executor) ExecSQL(ctx context.Context, namespace, podName, containerName, saPassword, query string) (ExecResult, error) {
	_ = saPassword // see godoc — password flows via MSSQL_SA_PASSWORD env in the pod

	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, DefaultExecTimeout)
		defer cancel()
	}

	// The shell wrapper keeps the password out of argv. `exec` replaces the
	// shell process so signal handling works as expected. -b makes sqlcmd exit
	// non-zero on SQL errors; -C trusts self-signed TLS (mssql images default).
	cmd := []string{
		"/bin/sh", "-c",
		`SQLCMDPASSWORD="${MSSQL_SA_PASSWORD}" exec /opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -C -b`,
	}

	req := e.Client.CoreV1().RESTClient().Post().
		Resource("pods").
		Name(podName).
		Namespace(namespace).
		SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: containerName,
			Command:   cmd,
			Stdin:     true,
			Stdout:    true,
			Stderr:    true,
		}, scheme.ParameterCodec)

	exec, err := remotecommand.NewSPDYExecutor(e.RestConfig, "POST", req.URL())
	if err != nil {
		return ExecResult{}, fmt.Errorf("could not create SPDY executor: %w", err)
	}

	// Append a trailing GO so sqlcmd actually executes the batch before EOF.
	stdin := strings.NewReader(query + "\nGO\n")
	var stdout, stderr bytes.Buffer
	err = exec.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin:  stdin,
		Stdout: &stdout,
		Stderr: &stderr,
	})

	result := ExecResult{
		Stdout: strings.TrimSpace(stdout.String()),
		Stderr: strings.TrimSpace(stderr.String()),
	}

	if err != nil {
		// sqlcmd sends T-SQL error messages to stdout, not stderr, so include both.
		return result, fmt.Errorf("sqlcmd exec failed (stdout=%q stderr=%q): %w",
			result.Stdout, result.Stderr, err)
	}
	return result, nil
}

// ServerDiagnostics holds the per-component health reported by sp_server_diagnostics.
// A true value means the component is healthy (state != 3/error).
type ServerDiagnostics struct {
	System          bool // OS schedulers, CPU, memory allocator
	Resource        bool // Buffer pool, out-of-memory conditions
	QueryProcessing bool // Deadlocked workers, long-running queries
	// IOSubsystem is diagnostic only: SQL Server reports it as clean|warning, never
	// error, so it is deliberately excluded from IsHealthyAt. false means "warning"
	// (long I/Os or latch timeouts observed) and is surfaced in logs.
	IOSubsystem bool
}

// IsHealthyAt returns true when the diagnostics pass the given threshold, where threshold
// is one of "system", "resource", or "query_processing". The semantics match Microsoft's
// health level constants (ServerCriticalError, ServerModerateError, ServerAnyQualifiedError):
//
//   - "system"           → only system errors cause unhealthy (default, least sensitive)
//   - "resource"         → system or resource errors cause unhealthy
//   - "query_processing" → system, resource, or query-processing errors cause unhealthy
//
// Storage failures are not detectable here; see readinessProbeScript in the controller.
func (d ServerDiagnostics) IsHealthyAt(threshold string) bool {
	switch threshold {
	case "query_processing":
		return d.System && d.Resource && d.QueryProcessing
	case "resource":
		return d.System && d.Resource
	default: // "system"
		return d.System
	}
}

// CheckServerDiagnostics runs EXEC sp_server_diagnostics on the named pod and returns
// the per-component health state. This is the Kubernetes-native equivalent of the
// OpenDBWithHealthCheck + QueryDiagnostics pattern used in Microsoft's mssql-server-ha
// ag-helper binary.
//
// The query captures the stored procedure output into a table variable and extracts
// just the component_name and state columns to keep sqlcmd output easy to parse.
// state = 3 means error for a component; other values (1=clean, 2=warning) are healthy.
//
// If the stored procedure cannot be reached (SQL Server down, exec failure), an error
// is returned. Callers should treat exec errors conservatively (assume healthy) so that
// the Kubernetes pod readiness probe — which also connects to SQL — remains the primary
// liveness signal.
func (e *Executor) CheckServerDiagnostics(ctx context.Context, namespace, podName, containerName, saPassword string) (ServerDiagnostics, error) {
	const query = `SET NOCOUNT ON;
DECLARE @diag TABLE (
    creation_time  NVARCHAR(50),
    component_type NVARCHAR(50),
    component_name NVARCHAR(100),
    state          INT,
    state_desc     NVARCHAR(50),
    data           XML
);
INSERT INTO @diag EXEC sp_server_diagnostics;
SELECT component_name + '|' + CAST(state AS NVARCHAR(5))
FROM   @diag
WHERE  component_name IN ('system', 'resource', 'query_processing', 'io_subsystem');`

	res, err := e.ExecSQL(ctx, namespace, podName, containerName, saPassword, query)
	if err != nil {
		return ServerDiagnostics{}, err
	}

	return parseServerDiagnostics(res.Stdout), nil
}

func parseServerDiagnostics(stdout string) ServerDiagnostics {
	// sp_server_diagnostics state values: 0=unknown, 1=clean, 2=warning, 3=error.
	const stateWarning, stateError = 2, 3

	// Components that are missing from the output count as healthy.
	diag := ServerDiagnostics{System: true, Resource: true, QueryProcessing: true, IOSubsystem: true}
	for line := range strings.SplitSeq(stdout, "\n") {
		line = strings.TrimSpace(line)
		parts := strings.SplitN(line, "|", 2)
		if len(parts) != 2 {
			continue
		}
		name := strings.TrimSpace(parts[0])
		state, parseErr := strconv.Atoi(strings.TrimSpace(parts[1]))
		if parseErr != nil {
			continue
		}
		switch name {
		case "system":
			diag.System = state != stateError
		case "resource":
			diag.Resource = state != stateError
		case "query_processing":
			diag.QueryProcessing = state != stateError
		case "io_subsystem":
			diag.IOSubsystem = state < stateWarning
		}
	}
	return diag
}

// IsReady returns true when a SELECT 1 query succeeds, indicating SQL Server is up.
func (e *Executor) IsReady(ctx context.Context, namespace, podName, containerName, saPassword string) bool {
	res, err := e.ExecSQL(ctx, namespace, podName, containerName, saPassword, "SELECT 1")
	if err != nil {
		return false
	}
	return strings.Contains(res.Stdout, "1")
}

// GetAGRole returns the current AG role of the named instance (PRIMARY, SECONDARY, or RESOLVING).
func (e *Executor) GetAGRole(ctx context.Context, namespace, podName, containerName, saPassword, agName string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, stateQueryTimeout)
	defer cancel()
	query := fmt.Sprintf(`
SET NOCOUNT ON;
SELECT rs.role_desc
FROM sys.availability_groups ag
JOIN sys.dm_hadr_availability_replica_states rs ON ag.group_id = rs.group_id
WHERE ag.name = '%s' AND rs.is_local = 1;`, escapeSQLString(agName))

	res, err := e.ExecSQL(ctx, namespace, podName, containerName, saPassword, query)
	if err != nil {
		return "", err
	}

	for line := range strings.SplitSeq(res.Stdout, "\n") {
		line = strings.TrimSpace(line)
		if line == "PRIMARY" || line == "SECONDARY" || line == "RESOLVING" {
			return line, nil
		}
	}
	return "", nil
}

// LocalReplicaState is a replica's own view of its AG membership; the zero value means it has not joined.
type LocalReplicaState struct {
	Role          string
	Health        string
	Connected     bool
	Sequence      int64
	FailoverReady bool
	Databases     int
}

// GetLocalReplicaState queries the named pod for its own AG replica state.
func (e *Executor) GetLocalReplicaState(ctx context.Context, namespace, podName, containerName, saPassword, agName string) (LocalReplicaState, error) {
	ctx, cancel := context.WithTimeout(ctx, stateQueryTimeout)
	defer cancel()
	res, err := e.ExecSQL(ctx, namespace, podName, containerName, saPassword, LocalReplicaStateSQL(agName))
	if err != nil {
		return LocalReplicaState{}, err
	}
	return parseLocalReplicaState(res.Stdout)
}

func parseLocalReplicaState(stdout string) (LocalReplicaState, error) {
	for line := range strings.SplitSeq(stdout, "\n") {
		fields := strings.Split(strings.TrimSpace(line), "|")
		if len(fields) != 7 || fields[0] != "REPLICA" {
			continue
		}
		sequence, err := strconv.ParseInt(fields[4], 10, 64)
		if err != nil {
			return LocalReplicaState{}, fmt.Errorf("could not parse AG sequence number %q: %w", fields[4], err)
		}
		databases, err := strconv.Atoi(fields[6])
		if err != nil {
			return LocalReplicaState{}, fmt.Errorf("could not parse AG database count %q: %w", fields[6], err)
		}
		return LocalReplicaState{
			Role:          fields[1],
			Health:        fields[2],
			Connected:     fields[3] == "CONNECTED",
			Sequence:      sequence,
			FailoverReady: fields[5] == "1",
			Databases:     databases,
		}, nil
	}
	return LocalReplicaState{}, nil
}

// GetInterruptedSeed returns the AG database whose seed to this pod was interrupted, or "", and the age of its copy.
func (e *Executor) GetInterruptedSeed(ctx context.Context, namespace, podName, containerName, saPassword string) (string, time.Duration, error) {
	res, err := e.ExecSQL(ctx, namespace, podName, containerName, saPassword, InterruptedSeedSQL())
	if err != nil {
		return "", 0, err
	}
	return parseInterruptedSeed(res.Stdout)
}

func parseInterruptedSeed(stdout string) (string, time.Duration, error) {
	for line := range strings.SplitSeq(stdout, "\n") {
		value, ok := strings.CutPrefix(strings.TrimSpace(line), "INTERRUPTED|")
		if !ok {
			continue
		}
		// A database name may itself contain the separator.
		if i := strings.LastIndex(value, "|"); i >= 0 {
			age, err := strconv.Atoi(value[i+1:])
			return value[:i], time.Duration(age) * time.Second, err
		}
	}
	return "", 0, fmt.Errorf("no seed state in output %q", stdout)
}

// GetSeedAges returns how long ago each incomplete seed of the database to the replica started, as seen by the primary.
func (e *Executor) GetSeedAges(ctx context.Context, namespace, primary, containerName, saPassword, replicaName, database string) ([]time.Duration, error) {
	res, err := e.ExecSQL(ctx, namespace, primary, containerName, saPassword, SeedAgesSQL(replicaName, database))
	if err != nil {
		return nil, err
	}
	var ages []time.Duration
	for line := range strings.SplitSeq(res.Stdout, "\n") {
		if value, ok := strings.CutPrefix(strings.TrimSpace(line), "SEEDAGE|"); ok {
			age, err := strconv.Atoi(value)
			if err != nil {
				return nil, err
			}
			ages = append(ages, time.Duration(age)*time.Second)
		}
	}
	return ages, nil
}

// GetRevertProgress reports whether the pod has databases in REVERTING state and how much is left to undo.
func (e *Executor) GetRevertProgress(ctx context.Context, namespace, podName, containerName, saPassword string) (remainingKB int64, reverting bool, err error) {
	res, err := e.ExecSQL(ctx, namespace, podName, containerName, saPassword, RevertProgressSQL())
	if err != nil {
		return 0, false, err
	}
	return parseRevertProgress(res.Stdout)
}

func parseRevertProgress(stdout string) (remainingKB int64, reverting bool, err error) {
	for line := range strings.SplitSeq(stdout, "\n") {
		if fields := strings.Split(strings.TrimSpace(line), "|"); len(fields) == 3 && fields[0] == "REVERTING" {
			remainingKB, err = strconv.ParseInt(fields[2], 10, 64)
			return remainingKB, fields[1] != "0", err
		}
	}
	return 0, false, fmt.Errorf("no revert progress in output %q", stdout)
}

// GetReplicaConfig returns the settings of every replica in the AG, keyed by replica name.
func (e *Executor) GetReplicaConfig(ctx context.Context, namespace, podName, containerName, saPassword, agName string) (map[string]ReplicaConfig, error) {
	res, err := e.ExecSQL(ctx, namespace, podName, containerName, saPassword, ReplicaConfigSQL(agName))
	if err != nil {
		return nil, err
	}
	return parseReplicaConfig(res.Stdout)
}

func parseReplicaConfig(stdout string) (map[string]ReplicaConfig, error) {
	configs := map[string]ReplicaConfig{}
	for line := range strings.SplitSeq(stdout, "\n") {
		if fields := strings.Split(strings.TrimSpace(line), "|"); len(fields) == 5 && fields[0] == "CONFIG" {
			configs[fields[1]] = ReplicaConfig{AvailabilityMode: fields[2], AllowConnections: fields[3], Connected: fields[4] == "CONNECTED"}
		}
	}
	// An empty result would look as if every replica had to be added.
	if len(configs) == 0 {
		return nil, fmt.Errorf("no replicas in output %q", stdout)
	}
	return configs, nil
}

// ResumeAfterRestart resumes the pod's AG databases and returns how many were suspended by a restart.
func (e *Executor) ResumeAfterRestart(ctx context.Context, namespace, podName, containerName, saPassword string) (int, error) {
	res, err := e.ExecSQL(ctx, namespace, podName, containerName, saPassword, ResumeAfterRestartSQL())
	if err != nil {
		return 0, err
	}
	return parseResumedCount(res.Stdout)
}

func parseResumedCount(stdout string) (int, error) {
	for line := range strings.SplitSeq(stdout, "\n") {
		if count, ok := strings.CutPrefix(strings.TrimSpace(line), "RESUMED|"); ok {
			return strconv.Atoi(count)
		}
	}
	return 0, fmt.Errorf("no resume count in output %q", stdout)
}

// GetRequiredSyncSecondaries returns the AG's REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT.
func (e *Executor) GetRequiredSyncSecondaries(ctx context.Context, namespace, podName, containerName, saPassword, agName string) (int32, error) {
	res, err := e.ExecSQL(ctx, namespace, podName, containerName, saPassword, RequiredSyncSecondariesSQL(agName))
	if err != nil {
		return 0, err
	}
	for line := range strings.SplitSeq(res.Stdout, "\n") {
		if n, perr := strconv.Atoi(strings.TrimSpace(line)); perr == nil {
			return int32(n), nil
		}
	}
	return 0, fmt.Errorf("no numeric value in output %q", res.Stdout)
}

// ReadFileFromPod reads a file from inside a pod and returns its raw bytes.
// Uses `cat` over SPDY streaming to transfer binary-safe content.
func (e *Executor) ReadFileFromPod(ctx context.Context, namespace, podName, containerName, remotePath string) ([]byte, error) {
	cmd := []string{"cat", remotePath}
	req := e.Client.CoreV1().RESTClient().Post().
		Resource("pods").Name(podName).Namespace(namespace).SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: containerName, Command: cmd, Stdout: true, Stderr: true,
		}, scheme.ParameterCodec)

	ex, err := remotecommand.NewSPDYExecutor(e.RestConfig, "POST", req.URL())
	if err != nil {
		return nil, fmt.Errorf("could not create SPDY executor for read: %w", err)
	}
	var stdout, stderr bytes.Buffer
	if err := ex.StreamWithContext(ctx, remotecommand.StreamOptions{Stdout: &stdout, Stderr: &stderr}); err != nil {
		return nil, fmt.Errorf("read file %s from %s failed (stderr=%q): %w", remotePath, podName, stderr.String(), err)
	}
	return stdout.Bytes(), nil
}

// WriteFileToPod writes raw bytes to a file inside a pod via stdin streaming.
// Uses `cat >` to pipe stdin directly to the target path.  Stdout is explicitly
// disabled in PodExecOptions to avoid a SPDY deadlock that occurs when the server
// opens a stdout channel but the client provides no reader to drain it.
func (e *Executor) WriteFileToPod(ctx context.Context, namespace, podName, containerName, remotePath string, data []byte) error {
	cmd := []string{"/bin/bash", "-c", fmt.Sprintf("cat > '%s'", remotePath)}
	req := e.Client.CoreV1().RESTClient().Post().
		Resource("pods").Name(podName).Namespace(namespace).SubResource("exec").
		VersionedParams(&corev1.PodExecOptions{
			Container: containerName, Command: cmd, Stdin: true, Stdout: false, Stderr: true,
		}, scheme.ParameterCodec)

	ex, err := remotecommand.NewSPDYExecutor(e.RestConfig, "POST", req.URL())
	if err != nil {
		return fmt.Errorf("could not create SPDY executor for write: %w", err)
	}
	var stderr bytes.Buffer
	if err := ex.StreamWithContext(ctx, remotecommand.StreamOptions{
		Stdin: bytes.NewReader(data), Stderr: &stderr,
	}); err != nil {
		return fmt.Errorf("write file %s to %s failed (stderr=%q): %w", remotePath, podName, stderr.String(), err)
	}
	return nil
}

// GetAGSyncState returns the synchronization health for the local replica in the named AG.
// It queries synchronization_health_desc from sys.dm_hadr_availability_replica_states,
// which returns HEALTHY, PARTIALLY_HEALTHY, or NOT_HEALTHY at the replica level.
// Note: synchronization_state_desc (SYNCHRONIZED/SYNCHRONIZING) is a database-level column
// found only in sys.dm_hadr_database_replica_states, not in the replica-level DMV.
func (e *Executor) GetAGSyncState(ctx context.Context, namespace, podName, containerName, saPassword, agName string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, stateQueryTimeout)
	defer cancel()
	query := fmt.Sprintf(`
SET NOCOUNT ON;
SELECT rs.synchronization_health_desc
FROM sys.availability_groups ag
JOIN sys.dm_hadr_availability_replica_states rs ON ag.group_id = rs.group_id
WHERE ag.name = '%s' AND rs.is_local = 1;`, escapeSQLString(agName))

	res, err := e.ExecSQL(ctx, namespace, podName, containerName, saPassword, query)
	if err != nil {
		return "", err
	}

	// Parse output the same way GetAGRole does: only return recognised values,
	// skipping the column header and separator lines that sqlcmd always emits.
	for line := range strings.SplitSeq(res.Stdout, "\n") {
		line = strings.TrimSpace(line)
		switch line {
		case "HEALTHY", "PARTIALLY_HEALTHY", "NOT_HEALTHY":
			return line, nil
		}
	}
	return "", nil
}
