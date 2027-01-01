# sql-on-k8s-operator

A Kubernetes operator for **SQL Server on Linux** that automates the full lifecycle of standalone instances and Always On Availability Groups (AG).

## About

For a detailed introduction to see [Introducing sql-on-k8s-operator](https://www.nocentino.com/posts/2026-04-12-introducing-sql-on-k8s-operator/).

## Table of Contents

- [About](#about)
- [Overview](#overview)
- [Quick Start](#quick-start)
- [Automatic Failover](#automatic-failover)
- [Volume Expansion](#volume-expansion)
- [Admission Webhooks](#admission-webhooks)
- [API Reference](#api-reference)
- [Testing](#testing)
- [Troubleshooting](#troubleshooting)
- [Development](#development)
- [Uninstall](#uninstall)



## Overview

The operator provides two custom resources:

| Kind | API | Purpose |
|------|-----|---------|
| `SQLServerInstance` | `sql.mssql.microsoft.com/v1alpha1` | Standalone SQL Server — one pod, one PVC, one Service |
| `SQLServerAvailabilityGroup` | `sql.mssql.microsoft.com/v1alpha1` | Multi-replica AG with automatic T-SQL bootstrap, certificate-based endpoint auth, and read-write / read-only listener Services |

### What the operator manages:

**SQLServerInstance** — for each CR the operator creates and reconciles:
- A `ConfigMap` containing `mssql.conf` (memory limits, SQL Agent, arbitrary settings)
- A `StatefulSet` with a single SQL Server pod and a persistent data volume
- A headless `Service` (pod DNS) and a ClusterIP `Service` (client access)
- Status conditions including `Available` and the current pod phase

**SQLServerAvailabilityGroup** — for each CR the operator creates and reconciles:
- A `StatefulSet` with one pod per replica, each with its own PVC
- A headless `Service` for intra-cluster DNS (`<pod>.<ag>.svc.cluster.local`)
- A `ConfigMap` with `mssql.conf` applied to every replica
- Certificate-based AG endpoint authentication (self-signed, managed by the operator)
- T-SQL bootstrap: `CREATE AVAILABILITY GROUP … WITH (CLUSTER_TYPE = NONE|EXTERNAL)` and `SEEDING_MODE = AUTOMATIC`
- A read-write **listener** `Service` whose selector tracks the current PRIMARY replica
- An optional read-only **listener** `Service` that targets readable SECONDARY replicas with `ClientIP` session affinity
- Per-replica status (role, synchronization state, connected)
- **Automatic unplanned failover** (when `clusterType: EXTERNAL`) — the operator promotes the best synchronous secondary when the primary pod is continuously unhealthy beyond a configurable threshold, then recovers the restarted replica via bilateral HADR endpoint restarts
- **Graceful planned failover via preStop hook** — rolling updates and node drains trigger `ALTER AVAILABILITY GROUP FAILOVER` on a synchronized secondary before SIGTERM, converting maintenance into zero-downtime events
- **Two-tier endpoint restart escalation** — persistent NOT SYNCHRONIZING replicas are recovered with secondary-only restart at 15 s, escalating to bilateral restart (secondary + primary) at 30 s
- **Bootstrap circuit breaker** — if secondaries repeatedly fail to converge during initial `CREATE AVAILABILITY GROUP`, the operator caps DROP-and-recreate retries at 3 and surfaces a `BootstrapFailed` condition rather than looping indefinitely
- **Validating admission webhooks** — admission-time rejection of unsupported mutations (rename, `clusterType` switch, edition/storage changes, replica removal) and cross-field invariants the CRD schema can't express (see [Admission Webhooks](#admission-webhooks))

## Quick Start

### Prerequisites

- Go **1.25+**
- Docker **17.03+** (or compatible container runtime)
- kubectl **v1.11.3+**
- A Kubernetes **v1.11.3+** cluster
- [cert-manager](https://cert-manager.io/) must be installed first. Both `dist/install.yaml` and `make deploy` use it for the admission webhook and metrics certificates. The operator manages the AG endpoint certificates itself.

### 1. Deploy the operator

**Option A — from Docker Hub (recommended):**

```sh
# Install CRDs and deploy the controller directly from the published image
kubectl apply -f https://raw.githubusercontent.com/nocentino/sql-on-k8s-operator/main/dist/install.yaml
```

The controller image (`nocentino/sql-on-k8s-operator:latest`) is available on Docker Hub for both `linux/amd64`.

**Option B — build from source:**

```sh
# Build and push the controller image
make docker-build docker-push IMG=<registry>/sql-on-k8s-operator:latest

# Install CRDs
make install

# Deploy the controller
make deploy IMG=<registry>/sql-on-k8s-operator:latest
```

### 2. Create a standalone SQL Server instance

```sh
# Create the SA password secret
kubectl create secret generic mssql-secret \
  --from-literal=SA_PASSWORD='YourStrong!Passw0rd'

# Apply the sample CR
kubectl apply -f config/samples/sql_v1alpha1_sqlserverinstance.yaml

# Watch until Available
kubectl get sqli mssql-standalone -w

# Connect (Docker Desktop exposes LoadBalancer services on localhost)
sqlcmd -S localhost,1433 -U sa -P 'YourStrong!Passw0rd'
```

The full annotated sample CR is at [`config/samples/sql_v1alpha1_sqlserverinstance.yaml`](config/samples/sql_v1alpha1_sqlserverinstance.yaml). Key fields are documented in the [API Reference](#api-reference).

### 3. Create an Availability Group

```sh
# Create the SA password secret
kubectl create secret generic mssql-ag-secret \
  --from-literal=SA_PASSWORD='YourStrong!Passw0rd'

# Apply the sample CR
kubectl apply -f config/samples/sql_v1alpha1_sqlserveravailabilitygroup.yaml

# Watch bootstrap — initializationComplete flips to true when the AG is ready
kubectl get sqlag mssql-ag -w

# Connect via the read-write listener
sqlcmd -S localhost,1433 -U sa -P 'YourStrong!Passw0rd' \
  -Q "SELECT @@SERVERNAME, role_desc FROM sys.dm_hadr_availability_replica_states WHERE is_local = 1"
```

The full annotated sample CR is at [`config/samples/sql_v1alpha1_sqlserveravailabilitygroup.yaml`](config/samples/sql_v1alpha1_sqlserveravailabilitygroup.yaml). The sample configures a three-replica AG (`clusterType: EXTERNAL`) with two synchronous replicas and one asynchronous replica, LoadBalancer listeners, and SQL Agent enabled. A three-synchronous-replica variant for failover testing is available at [`config/samples/sql_v1alpha1_sqlserveravailabilitygroup_3sync.yaml`](config/samples/sql_v1alpha1_sqlserveravailabilitygroup_3sync.yaml). Key fields are documented in the [API Reference](#api-reference).

## Automatic Failover

Automatic failover is active when `clusterType: EXTERNAL` and `automaticFailover.enabled: true`. The operator acts as the external cluster manager, replacing Pacemaker in a Kubernetes-native way.

### Two-layer health model

The operator uses two independent signals to decide whether the primary is healthy. Together they cover every real-world failure mode.

**Layer 1 — Kubernetes pod readiness (process-level)**

The kubelet continuously evaluates the readiness probe on each pod. When the primary pod transitions to `Ready=False` (crash, OOMKill, failed probe), the operator starts the `failoverThresholdSeconds` countdown timer. This is the primary liveness signal and carries zero SQL overhead — the kubelet owns it.

**Layer 2 — `sp_server_diagnostics` (SQL-internal health)**

On every reconcile the operator runs `EXEC sp_server_diagnostics` directly inside the primary pod via `kubectl exec`. This mirrors the `OpenDBWithHealthCheck` + `QueryDiagnostics` pattern in Microsoft's [mssql-server-ha](https://github.com/microsoft/mssql-server-ha) Pacemaker resource agent. It catches SQL Server internal failures that don't immediately crash the process — and therefore don't flip the pod to `NotReady`:

| `sp_server_diagnostics` component | What it detects |
|---|---|
| `system` | Non-yielding schedulers, OS-level errors |
| `resource` | Buffer pool exhaustion, out-of-memory pressure |
| `query_processing` | Deadlocked worker threads, runaway queries |

When the primary pod **is** `Ready` but `sp_server_diagnostics` reports a failure at or beyond the configured `healthThreshold`, the operator treats the pod as degraded and starts the same failover timer — exactly as if the pod had become `NotReady`.

**Storage-loss detection**

`sp_server_diagnostics`'s `io_subsystem` component cannot be used to detect storage failure: per Microsoft's documentation it only ever reports `clean` or `warning`, never `error` — it's diagnostic-only and excluded from the health check above. Instead, the readiness probe itself checks for storage-driven database failure directly: when the local replica is PRIMARY, the probe queries whether any AG database is in `SUSPECT`, `RECOVERY_PENDING`, `OFFLINE`, or `EMERGENCY` state (the states a lost/detached volume actually produces). If so, the probe fails, the pod goes `NotReady`, and Layer 1 takes over — the same path as a process crash. The liveness probe intentionally does **not** run this check: restarting the container cannot fix a storage failure, and doing so would destroy the errorlog needed to diagnose it.

In practice, a full storage-backend outage (e.g. the underlying CSI driver going offline on a node) tends to hang SQL Server entirely rather than surface a clean `SUSPECT` state — both probes then simply time out, which Layer 1 already treats as `NotReady`. The database-state check is most valuable for a narrower failure: a single-file I/O error that SQL Server recovers from by taking just the affected database offline while the instance keeps responding.

**Why both layers are needed:**

| Failure scenario | K8s Ready | `sp_server_diagnostics` | Detected by |
|---|---|---|---|
| Pod crash / OOMKill | → NotReady | exec fails | Layer 1 |
| SQL process killed | → NotReady | exec fails | Layer 1 |
| Non-yielding scheduler | → Ready | `system` = error | Layer 2 |
| Memory pressure | → Ready | `resource` = error | Layer 2 |
| Worker deadlock | → Ready | `query_processing` = error | Layer 2 |
| Frozen SQL Server process | → Ready for another 30 to 45 s | no answer | Layer 2 |
| Node lost | → Ready for about another 40 s | no answer | Layer 2 |

If `sp_server_diagnostics` cannot be run, or the primary does not answer at all (a frozen process, a lost node), the operator looks again every few seconds. The primary counts as failed after 3 failed attempts in a row, or at once if the secondaries have lost their connection to it too. Then the same `failoverThresholdSeconds` timer starts. If the primary answers again before it expires, nothing happens. With automatic failover enabled, the operator checks the primary every 15 s.

### `healthThreshold` configuration

The `healthThreshold` field maps directly to the component hierarchy checked by `sp_server_diagnostics`. It controls how deep the health check descends before declaring the primary degraded:

| Value | Trigger condition | Equivalent Microsoft constant |
|---|---|---|
| `system` (default) | `system` component in error state | `ServerCriticalError` |
| `resource` | `system` **or** `resource` in error state | `ServerModerateError` |
| `query_processing` | `system`, `resource`, **or** `query_processing` in error state | `ServerAnyQualifiedError` |

Example — increase sensitivity to memory pressure:

```yaml
spec:
  clusterType: EXTERNAL
  automaticFailover:
    enabled: true
    failoverThresholdSeconds: 30
    healthThreshold: resource
```

### Planned failover (preStop hook)

The operator sets a `preStop` lifecycle hook on every SQL Server container. When Kubernetes terminates a pod (node drain, manual delete with grace period), the hook runs while SQL Server is still fully alive:

1. If the pod is PRIMARY, find a HEALTHY, CONNECTED, synchronous secondary and check that it accepts connections.
2. Take the AG offline on this pod, then promote the secondary. Taking the old primary offline first means two primaries can never exist at the same time. If the promotion fails, this pod is promoted again.
3. If the pod is a secondary, suspend its databases so the primary stops waiting for it to acknowledge commits.
4. Shut SQL Server down. The container image does not act on SIGTERM, so without this step SQL Server would run until the grace period ends and then be killed.

If no eligible secondary exists, the failover is skipped. The hook always exits 0 to avoid blocking shutdown, and the pod has a 120 s grace period.

### Pod template changes

Changing the image, `resources`, `nodeSelector`, `tolerations`, `mssqlConf`, `timezone` or `additionalEnvVars` replaces the AG's pods. The operator does this itself (the StatefulSet uses `OnDelete`), because Kubernetes cannot tell whether a replica is synchronized:

1. Restart the secondaries one at a time, waiting for each to synchronize.
2. Move the primary role to an updated synchronous secondary.
3. Restart the former primary.

`status.conditions[type=RolloutInProgress]` shows what the rollout is doing or waiting for. If an updated pod does not come back healthy, the rollout stops there and the remaining replicas keep running.

**Upgrading the operator:** when a new operator version changes the pod template, every AG goes through this rollout once, right after the upgrade. Plan it for a time when one short failover per AG is acceptable.

### Unplanned failover (automatic promotion)

When the primary pod crashes or is force-deleted (`--grace-period=0`), the preStop hook cannot run. The operator detects the failure through Kubernetes pod readiness and promotes a secondary:

1. The kubelet marks the primary pod `NotReady`. The operator starts the `failoverThresholdSeconds` countdown and checks the pod every 2 s.
2. If SQL Server on that pod answers again but is no longer PRIMARY, it has restarted and lost the role. The operator fails over at once. It does the same when the container has restarted and the secondaries have lost their connection to it, even if SQL Server does not answer yet, provided that every other replica answers. This is the usual case after a crash. Otherwise, the operator fails over when the threshold expires (default 30 s).
3. The operator issues `ALTER AVAILABILITY GROUP FAILOVER` on the best synchronous secondary (see [Replica selection](#replica-selection)) and points the listener Service at it.
4. The new primary can hold every write until a synchronous secondary follows it. The operator therefore issues `SET (ROLE = SECONDARY)` on the other replicas right away and repeats it until one is synchronized. If the new primary is connected to no replica after 4 s, or a replica still has no connection to it after 13 s, the operator restarts the HADR endpoints on both.
5. The killed pod restarts and re-joins the AG in `RESOLVING` state. The operator issues `SET (ROLE = SECONDARY)` to transition it. A **primary guard** ensures the operator never re-seats the pod recorded as the current primary — after a planned failover, the outgoing primary's DMVs can briefly report the new primary as a RESOLVING secondary, and re-seating it would wreck the AG.
6. If `SET (ROLE = SECONDARY)` fails with Msg 41104 (stale AG resource state), the operator escalates:
   - **If the pod reports PRIMARY locally**: compare the AG sequence numbers of all replicas, and issue `ALTER AG OFFLINE` only on a primary that is older than another one.
   - **If the pod is in RESOLVING** (unplanned failover): after 15 s, issue `ALTER AG OFFLINE` + bilateral HADR endpoint restart (restart endpoints on both the stuck replica and the current primary). The mirroring transport caches connection state on both sides — restarting only one side is insufficient. While another secondary is healthy, the primary's endpoint is left alone for the first 90 s.
7. If the first bilateral restart doesn't resolve it, retry every 90 s.

### Headless AG detection

After an unplanned kill + pod restart, the recorded primary may come back K8s-Ready but serving as SECONDARY or RESOLVING — leaving the AG with no active PRIMARY. On every reconcile the operator verifies the recorded primary's actual SQL role:

1. If another pod is already PRIMARY (e.g. a preStop-triggered failover completed before the operator noticed), the operator corrects `status.primaryReplica` and requeues.
2. If **no** pod is PRIMARY, the AG is headless. The operator triggers an immediate failover to the best synchronous secondary — bypassing the `failoverThresholdSeconds` timer since the AG is already degraded.

This catches edge cases where the NotReady timer never fires because the pod is technically Ready but not serving as PRIMARY.

### Post-failover NOT SYNCHRONIZING recovery

After any failover, secondaries may lose database synchronization with the new primary. Their replica role is SECONDARY but databases are stuck in NOT SYNCHRONIZING state. The operator handles this with two-tier escalation:

1. If a restart left the databases suspended, resume them. This is usually all a restarted replica needs.
2. Otherwise re-issue `SET (ROLE = SECONDARY)` to force re-establishment of the database mirroring session. The **primary guard** ensures the operator never re-seats the pod recorded as the current primary — stale DMV data after a planned failover can briefly report the new primary as a NOT SYNCHRONIZING secondary.
3. If the replica is actively seeding (automatic seeding has not yet delivered all databases), the operator skips re-seating to avoid destabilising the data transfer. If SQL Server restarted during seeding, the seed cannot continue; the operator then drops the incomplete copy and seeds again, see [Restart an interrupted seed](#restart-an-interrupted-seed).
4. If the replica is still DISCONNECTED after 15 s, restart its HADR endpoint; after 30 s, restart the endpoints on both the secondary and the primary. While another secondary is healthy, the primary's endpoint is restarted only after 90 s, because that disconnects the healthy one too and pauses writes.
5. A replica that is CONNECTED is left alone for 90 s after each re-seat, because SQL Server needs that long to resynchronize and every re-seat starts it over. Endpoint restarts follow only after 180 s and 270 s.

This layered approach handles direct connectivity failures, collateral damage from primary endpoint restarts, and transient DMV inconsistencies after role transitions.

### Node failures

The operator asks Kubernetes to place each replica of an AG, and its own two pods, on different nodes. This is a preference: with fewer nodes than replicas, some still share a node. If a lost node held the primary and another replica, the remaining one may be unable to take over until a second replica is back, so run at least as many nodes as replicas.

### Replica selection

When a failover is triggered the operator selects the best available synchronous secondary:

1. Only replicas configured with `availabilityMode: SynchronousCommit` and `failoverMode: Automatic` are candidates (asynchronous replicas are never auto-promoted). A replica listed in `status.degradedReplicas` is not one either.
2. A replica that answers comes before one that does not, and one that reports itself ready for failover before one that does not.
3. Among those, the replica with the most log (`last_hardened_lsn`) is promoted. A replica with more log than the new primary would have to undo it before it can follow, and writes wait for that. The extra log only holds transactions that were never confirmed.

The choice affects speed, not safety: SQL Server itself refuses to promote a replica that was not synchronized.

### Guaranteeing a synchronized failover target: `requiredSynchronizedSecondariesToCommit`

By default, SQL Server can commit a transaction on the primary as soon as *any* configured number of synchronous secondaries acknowledge it — which is zero unless told otherwise. If the primary fails at a moment when no secondary happens to be caught up, `ALTER AVAILABILITY GROUP FAILOVER` is rejected with **error 41142** and the operator retries on the next reconcile rather than risk data loss.

Setting `spec.requiredSynchronizedSecondariesToCommit: N` closes most of this gap — the same mechanism Pacemaker uses on Linux via `REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT`. The primary will not acknowledge a commit until N synchronous secondaries have hardened the log, so a synchronized failover target almost always exists when the primary dies. The operator enforces the configured value on every reconcile once the AG is initialized (`status.requiredSynchronizedSecondariesToCommit` reflects the value last observed on the primary).

```yaml
spec:
  clusterType: EXTERNAL
  requiredSynchronizedSecondariesToCommit: 1   # recommended for 3+ synchronous replicas
  replicas:
    - name: primary
      availabilityMode: SynchronousCommit
      failoverMode: Automatic
    - name: secondary-1
      availabilityMode: SynchronousCommit
      failoverMode: Automatic
    - name: secondary-2
      availabilityMode: SynchronousCommit
      failoverMode: Automatic
```

**Trade-off:** if fewer than N synchronous secondaries are reachable (e.g. a 2-replica AG where the only secondary is down), the primary blocks new writes until one recovers. The webhook enforces `0 <= N <= (SynchronousCommit replicas - 1)` so misconfiguration is rejected at admission time rather than causing a surprise write stall.

**Known limitation:** `requiredSynchronizedSecondariesToCommit` measurably reduces but does not deterministically eliminate the 41142 dead-end under a *compound* failure — a second primary failure landing while the operator is still mid-recovery from a first one (e.g. during the bilateral HADR endpoint restart for a stuck NOT SYNCHRONIZING secondary) can still leave every candidate unsynchronized. When this happens the operator does not fall back to `FORCE_FAILOVER_ALLOW_DATA_LOSS` — it surfaces a `FailoverBlocked` status condition (see below) and waits for manual intervention, the same behavior Pacemaker's `ag-helper` uses.

### Two-replica AG considerations

Deploying with exactly one primary and one synchronous secondary is fully supported — bootstrap and automatic failover both work the same as with 3+ replicas. However, a 2-replica AG has no fallback secondary, which matters if the sole secondary goes down while the primary is serving writes.

Even with `requiredSynchronizedSecondariesToCommit` left unset (default), a `SynchronousCommit` secondary that has not been definitively marked disconnected keeps the primary waiting on `HADR_SYNC_COMMIT` for its commit acknowledgment — this is SQL Server's own Always On behavior, not something the operator introduces. In testing on AKS, killing the sole secondary during active writes stalled a subsequent write on the primary for several minutes, bounded by how long the operator's [NOT SYNCHRONIZING recovery](#post-failover-not-synchronizing-recovery) ladder (re-seat → HADR endpoint restart → bilateral restart) took to reconnect it — reads were unaffected until the pending write's schema lock caused other sessions on the same database to stall too. With 3+ replicas this isn't visible because the primary always has another synchronized partner to fall back on.

The operator does **not** switch a lost secondary to `ASYNCHRONOUS_COMMIT` unless you ask for it: trading durability for availability is an administrator decision. To opt in, see [Allowing writes without a lost secondary](#allowing-writes-without-a-lost-secondary-unavailablesecondarypolicy).

**Recommendation:** use 3+ replicas if write availability during a single secondary outage matters. If you do use a 2-replica AG, leave `requiredSynchronizedSecondariesToCommit` unset (setting it to 1 only makes the stall worse, since the primary would never proceed until the secondary reconnects) and expect a multi-minute write stall as a possible outcome of any secondary disruption.

### Allowing writes without a lost secondary: `unavailableSecondaryPolicy`

Off by default. Enable it per AG if writes matter more to you than a second copy of every write:

```yaml
spec:
  clusterType: EXTERNAL
  unavailableSecondaryPolicy: AllowWrites   # default: BlockWrites
```

It can be changed at any time and restarts nothing. With `AllowWrites`:

1. When a synchronous secondary has been disconnected from the primary for 30 s, the operator makes it asynchronous, so the primary stops waiting for it. It is listed in `status.degradedReplicas`, and the condition `ReplicaDegraded` is `True`.
2. When it is back and has caught up, the operator makes it synchronous again.
3. Until then the operator never promotes it. It missed confirmed writes without knowing it, so SQL Server itself would accept a failover to it.

**The risk:** in a 2-replica AG, everything written in that time exists only on the primary. If the primary's volume is lost before the secondary has caught up, those writes are lost. If only the primary's pod fails, no data is lost, but the AG is down until the pod is back.

A secondary is not made asynchronous if fewer than `requiredSynchronizedSecondariesToCommit` others would remain, so in a 2-replica AG leave that at 0 or unset.

### `FailoverBlocked` status condition

If every failover candidate has rejected `ALTER AVAILABILITY GROUP FAILOVER` with error 41142 for longer than `failoverThresholdSeconds` + 5 minutes, the operator sets a `FailoverBlocked=True` condition on `status.conditions` with reason `AllCandidatesUnsynchronized`, so the stuck state is visible via `kubectl get sqlag` instead of only in operator logs. It is cleared (`False`, reason `FailoverSucceeded` or `PrimaryRecovered`) as soon as a failover succeeds or the recorded primary is confirmed healthy again. Manual recovery from a `FailoverBlocked=True` state — accepting data loss on whichever replica is most caught up — requires an out-of-band `ALTER AVAILABILITY GROUP [...] FORCE_FAILOVER_ALLOW_DATA_LOSS`; the operator will never issue this automatically.

### Failover DDL and external cluster authorization

With `CLUSTER_TYPE = EXTERNAL`, SQL Server requires the cluster manager to identify itself before issuing failover DDL:

```sql
EXEC sp_set_session_context @key = N'external_cluster', @value = N'yes';
ALTER AVAILABILITY GROUP [AG1] FAILOVER;
```

This mirrors the promote action in Microsoft's [mssql-server-ha](https://github.com/microsoft/mssql-server-ha) ag-helper. SQL Server verifies from its local copy of the AG configuration that the target replica had received every committed transaction. If not, it rejects the command with **error 41142** and the operator retries on the next reconcile. `FORCE_FAILOVER_ALLOW_DATA_LOSS` is never used.

### Manual failover and data loss

**To move the primary, delete the primary pod.** Do not run `ALTER AVAILABILITY GROUP ... FAILOVER` on its own: it can lose confirmed writes, even with synchronous replicas.

With `CLUSTER_TYPE = EXTERNAL`, SQL Server leaves it to the cluster manager to stop the old primary. A `FAILOVER` that you run yourself only promotes the new one. Until the operator notices, up to 60 s later, both are primary, and clients that are still connected to the old one can keep writing to it. When it rejoins as a secondary, those writes are undone.

| What you do | Can confirmed writes be lost? |
|---|---|
| Delete the primary pod, drain its node, or change the pod template | No. The old primary is taken offline before the new one is promoted |
| Automatic failover by the operator | No. Only a replica that SQL Server accepts as synchronized is promoted |
| `FAILOVER` on a secondary while the old primary is running | **Yes**, everything the old primary confirms until the operator stops it |
| `FAILOVER` on a secondary listed in `status.degradedReplicas` | **Yes**, everything it missed. SQL Server may accept the command |
| `FORCE_FAILOVER_ALLOW_DATA_LOSS`, or promoting an asynchronous replica | **Yes**, everything the replica had not received |

**No setting makes a bare `FAILOVER` safe.** `requiredSynchronizedSecondariesToCommit: 1` does not prevent the loss: with 3 synchronous replicas, the old primary can still get its confirmations from the third one. In one test with that setting, 1,204 confirmed writes were lost. Requiring every secondary closes that gap in theory, and two tests with it lost nothing, but writes then stop whenever any secondary is unavailable. The loss depends on timing and does not happen every time, so a failover that went well once proves nothing. Use the procedure below.

#### Procedure

1. Check that all replicas are healthy and that `degradedReplicas` is empty:

   ```bash
   kubectl get sqlag mssql-ag -o jsonpath='{.status.primaryReplica}{"\n"}{.status.degradedReplicas}{"\n"}{range .status.replicaStatuses[*]}{.name} {.role} {.synchronizationState}{"\n"}{end}'
   ```

2. Delete the primary pod. Do not add `--force` or `--grace-period=0`: the preStop hook needs the time to fail over.

   ```bash
   kubectl delete pod "$(kubectl get sqlag mssql-ag -o jsonpath='{.status.primaryReplica}')"
   ```

3. Repeat step 1 until there is a new primary and every replica is `HEALTHY`.

#### If you must use T-SQL

Use this to choose the new primary, or to fail over without restarting a pod. Take the old primary offline **first**, and run the steps without a pause, because the AG has no primary in between:

```sql
-- 1. On the primary: the target must be SYNCHRONIZED for every database
SELECT ar.replica_server_name, d.database_name, d.is_failover_ready
FROM sys.dm_hadr_database_replica_cluster_states d
JOIN sys.availability_replicas ar ON ar.replica_id = d.replica_id;

-- 2. On the primary: stop accepting writes
ALTER AVAILABILITY GROUP [AG1] OFFLINE;

-- 3. On the target
EXEC sp_set_session_context @key = N'external_cluster', @value = N'yes';
ALTER AVAILABILITY GROUP [AG1] FAILOVER;

-- 4. On the old primary, so that the new one does not wait for it
ALTER AVAILABILITY GROUP [AG1] SET (ROLE = SECONDARY);
```

If step 3 fails, run its two statements on the old primary to put it back into service.

### Typical planned failover timeline

| Time | Event |
|---|---|
| T+0 s | The AG is taken offline on the old primary, then `ALTER AVAILABILITY GROUP FAILOVER` is issued on a SYNCHRONIZED secondary |
| T+~1 s | Target secondary becomes PRIMARY |
| T+~2 s | Operator detects role change; updates `status.primaryReplica`; listener Service re-points via `ag-role=primary` label |
| T+~10 s | Demoted replica re-establishes database mirroring session with the new primary |
| T+~60 s | All replicas HEALTHY + SYNCHRONIZED |

During a rollout or a pod deletion the old primary's pod is then restarted. Recovery time is dominated by the demoted replica re-synchronizing its databases with the new primary.

### Typical unplanned failover timeline

Times count from the last committed write, with the default `failoverThresholdSeconds` of 30.

| Crashed primary | Lost node | Event |
|---|---|---|
| T+~1 s | T+~16 s | The operator sees that the primary is gone and starts the threshold timer |
| T+8 to 21 s | – | The old primary has restarted and is no longer PRIMARY, so the operator promotes a secondary without waiting for the threshold |
| – | T+~56 s | The threshold is exceeded |
| – | T+~59 s | The new primary is promoted; the listener Service points to it |
| T+19 to 42 s | T+~68 s | A secondary follows the new primary and writes continue |

A frozen primary follows the lost node column. The old primary rejoins as a secondary once its pod runs again, which does not hold up writes.

### Measured failover results (3-node AKS, 3 synchronous replicas)

Longest time without a committed write, with the default `failoverThresholdSeconds` of 30, with and without a TPC-C load. No committed transaction was lost in any round.

| Unplanned failover | Rounds | Time without writes |
|---|---|---|
| **SQL Server crashes** | 18 | 19–42 s |
| **SQL Server process freezes** | 8 | 61–75 s |
| **Node is lost** | 4 | 66–75 s |

The slowest crashes came less than a minute after the previous crash had been repaired. That repair restarts the primary's HADR endpoint, which also pauses writes for about 9 s by itself.

A planned failover switches roles in seconds. All replicas were HEALTHY + SYNCHRONIZED again after about 60 s without load and 88 s under load (measured with v0.41).

## Volume Expansion

When the bound StorageClass supports it (`allowVolumeExpansion: true`), the operator can grow a running `SQLServerInstance` or `SQLServerAvailabilityGroup`'s data volume in place:

```bash
kubectl patch sqlag mssql-ag --type=merge -p '{"spec":{"storage":{"dataVolumeSize":"25Gi"}}}'
```

**Admission time:** the validating webhook allows `spec.storage.dataVolumeSize` to increase only when the bound StorageClass (explicit `storageClassName`, or the cluster's default StorageClass when unset) has `allowVolumeExpansion: true`. Decreases are always rejected — Kubernetes cannot shrink a PVC.

**Reconcile time:** on every reconcile the operator compares each replica's PVC size against `spec.storage.dataVolumeSize` and patches `spec.resources.requests.storage` directly on any PVC that is smaller than desired. This is a defense-in-depth check independent of the webhook (which can be disabled — see [Admission Webhooks](#admission-webhooks)): if the bound StorageClass doesn't support expansion, the operator does not attempt the patch and instead surfaces a `StorageResizing=False` condition with reason `ExpansionUnsupported`. For a `SQLServerAvailabilityGroup`, every replica's PVC is patched — there is no rolling/staged resize; all replicas grow together.

**Status:** `status.conditions[type=StorageResizing]` reflects progress:

| Status | Reason | Meaning |
|---|---|---|
| `True` | `ResizeInProgress` | At least one PVC has been patched to the new size and the CSI driver is (or has just finished) expanding it |
| `False` | `ResizeComplete` | All PVCs are at or above the desired size |
| `False` | `ExpansionUnsupported` | Desired size exceeds at least one PVC's current size, but the bound StorageClass does not support expansion — message explains why |

Most modern CSI drivers (Azure Disk, Portworx, Ceph RBD) support `ExpandInUsePersistentVolumes`: the filesystem grows online with zero pod restarts, as observed with Portworx (`px-csi-mssql`) on AKS — all three AG replicas grew from 20Gi to 25Gi in under 20 seconds with no interruption to the running AG. If your CSI driver instead requires a pod restart to finish the resize (PVC condition `FileSystemResizePending`), restart the pod manually (`kubectl delete pod ...`); for an AG primary, a planned failover first (see [Automatic Failover](#automatic-failover)) keeps this a zero-downtime operation.

**Known limitation:** the StatefulSet's `volumeClaimTemplates` field is immutable and is intentionally left untouched — the CR spec is the source of truth for *existing* PVCs, which are resized directly. A *new* replica added later (e.g. scaling an AG from 3 to 4 replicas) would still get the StatefulSet template's original size; recreating the StatefulSet (`kubectl delete sts <name> --cascade=orphan`, then let the operator recreate it) picks up the current spec size for any new replica.

## Admission Webhooks

When deployed via `make deploy` (or any kustomize overlay that includes `config/webhook` and `config/certmanager`), the operator runs a **validating admission webhook** for both CRDs. The webhook rejects mutations that the reconciler cannot safely apply to a live resource and enforces cross-field invariants that the CRD OpenAPI schema cannot express.

**Immutable fields (`SQLServerAvailabilityGroup`):**

| Field | Why it's immutable |
|---|---|
| `spec.agName` | Renaming a live AG requires `ALTER AVAILABILITY GROUP MODIFY NAME`, which is not supported by the reconciler |
| `spec.clusterType` | Switching `NONE`\u2194`EXTERNAL` on a running AG silently breaks failover and listener behaviour |
| `spec.edition` | A SQL Server edition change requires a full reinstall of the binary |
| `spec.endpointPort` | Every replica's endpoint and endpoint URL would have to change together, which is not supported by the reconciler |
| `spec.storage.storageClassName` / `accessModes` | PVC recreation is not supported in v1alpha1 |
| `spec.storage.dataVolumeSize` | Decreases are always rejected (Kubernetes cannot shrink a PVC); increases are accepted when the bound StorageClass supports expansion — see [Volume Expansion](#volume-expansion) |

**Other checks:**

- `spec.agName` must match `^[A-Za-z_][A-Za-z0-9_]*$` (valid SQL identifier).
- At least one replica is required; **removing** an existing replica is rejected (drop from AG, endpoint grant removal, and PVC cleanup are not automated).
- New replicas must be added at the end of `spec.replicas`; the operator then adds them to the AG and seeds their databases. Changing the order is rejected, because settings belong to pods by position.
- `automaticFailover.failoverThresholdSeconds` \u2265 10 when set (prevents spurious failovers from transient probe flaps).
- `listener.port` must be in 1\u201365535 when specified.
- `saPasswordSecretRef.name` and `.key` are both required.

`SQLServerInstance` is validated with the same pattern: `edition`, `storage.storageClassName`, and `storage.accessModes` are immutable after creation; `storage.dataVolumeSize` may only increase, gated on StorageClass expansion support (see [Volume Expansion](#volume-expansion)).

Webhook certificates are provisioned by cert-manager (see `config/certmanager/`) and injected into the `ValidatingWebhookConfiguration` via the standard `cert-manager.io/inject-ca-from` annotation. `dist/install.yaml` includes the webhook. To run without it, set `ENABLE_WEBHOOKS=false` on the manager and delete the `ValidatingWebhookConfiguration`; otherwise the API server rejects every change to these resources.

## API Reference

### SQLServerInstance spec fields

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `image` | string | `mcr.microsoft.com/mssql/server:2025-latest` | SQL Server container image |
| `edition` | string | `Developer` | `Developer`, `Express`, `Standard`, `Enterprise`, `EnterpriseCore` |
| `acceptEula` | string | `Y` | Must be `Y` to accept the SQL Server EULA |
| `saPasswordSecretRef` | SecretKeySelector | — | Secret containing the `SA_PASSWORD` key |
| `port` | int32 | `1433` | TCP port SQL Server listens on |
| `storage.dataVolumeSize` | Quantity | `10Gi` | PVC size for data and log files |
| `storage.storageClassName` | string | — | StorageClass name (cluster default if omitted) |
| `storage.reclaimPolicy` | string | `Retain` | PersistentVolume reclaim policy: `Retain` (data preserved after PVC deletion) or `Delete` (PV removed with PVC). The operator patches the bound PV directly so the StorageClass default is overridden. |
| `mssqlConf` | map[string]string | — | Key-value pairs written to `mssql.conf` |
| `resources` | ResourceRequirements | — | CPU and memory requests/limits |
| `timezone` | string | — | TZ environment variable for the container |
| `additionalEnvVars` | []EnvVar | — | Extra environment variables injected into the pod |

### SQLServerAvailabilityGroup spec fields

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `agName` | string | — | T-SQL name of the Availability Group |
| `image` | string | `mcr.microsoft.com/mssql/server:2025-latest` | SQL Server container image (all replicas) |
| `edition` | string | `Developer` | SQL Server edition |
| `acceptEula` | string | `Y` | Must be `Y` |
| `saPasswordSecretRef` | SecretKeySelector | — | Secret containing the `SA_PASSWORD` key |
| `endpointPort` | int32 | `5022` | TCP port for the AG mirroring endpoint |
| `replicas` | []AGReplicaSpec | — | 1–9 replica definitions (see below) |
| `storage.dataVolumeSize` | Quantity | `10Gi` | PVC size per replica |
| `storage.storageClassName` | string | — | StorageClass name |
| `storage.reclaimPolicy` | string | `Retain` | PersistentVolume reclaim policy: `Retain` or `Delete`. Applied to each replica's bound PV. Defaults to `Retain` to protect AG data. |
| `mssqlConf` | map[string]string | — | Key-value pairs written to `mssql.conf` on every replica; `hadr.hadrenabled=1` is always set automatically |
| `clusterType` | string | `NONE` | AG cluster type: `NONE` (read-scale, manual failover) or `EXTERNAL` (operator-managed, enables automatic failover) |
| `automaticFailover.enabled` | bool | `true` | Promote a synchronous secondary automatically when the primary is unhealthy (requires `clusterType: EXTERNAL`) |
| `automaticFailover.failoverThresholdSeconds` | int32 | `30` | Seconds the primary must be continuously unhealthy before an automatic failover is triggered (minimum 10) |
| `automaticFailover.healthThreshold` | string | `system` | SQL Server internal health sensitivity: `system` (default), `resource`, or `query_processing` — see [Automatic Failover](#automatic-failover) |
| `requiredSynchronizedSecondariesToCommit` | int32 | — | Sets `REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT`; guarantees N synchronous secondaries have hardened the log before commit. Must be `<= (SynchronousCommit replicas - 1)`. See [Automatic Failover](#automatic-failover) |
| `unavailableSecondaryPolicy` | string | `BlockWrites` | `BlockWrites` or `AllowWrites`: whether the primary may continue without a lost synchronous secondary, see [Allowing writes without a lost secondary](#allowing-writes-without-a-lost-secondary-unavailablesecondarypolicy) |
| `listener` | ListenerSpec | — | Read-write Service pointing at the current PRIMARY |
| `readOnlyListener` | ListenerSpec | — | Read-only Service pointing at readable SECONDARY replicas |
| `resources` | ResourceRequirements | — | CPU and memory requests/limits per replica |
| `nodeSelector` | map[string]string | — | Node label constraints for all replica pods |
| `tolerations` | []Toleration | — | Pod tolerations for all replica pods |
| `timezone` | string | — | `TZ` environment variable for every replica (for example `Europe/Berlin`); UTC when unset. Changing it restarts the replicas one at a time |
| `additionalEnvVars` | []EnvVar | — | Extra environment variables for every replica. Variables the operator manages (such as `MSSQL_SA_PASSWORD` and `AG_NAME`) are rejected. Changing them restarts the replicas one at a time |

**AGReplicaSpec fields:**

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `name` | string | — | Replica name (used as the pod name suffix) |
| `availabilityMode` | string | `SynchronousCommit` | `SynchronousCommit` or `AsynchronousCommit` |
| `failoverMode` | string | `Automatic` | `Automatic` or `Manual` |
| `readableSecondary` | bool | `false` | Allow read queries on this secondary (`SECONDARY_ROLE (ALLOW_CONNECTIONS = ALL)`) |

### SQLServerAvailabilityGroup status fields

| Field | Type | Description |
|-------|------|-------------|
| `initializationComplete` | bool | `true` once the AG T-SQL bootstrap has completed |
| `primaryReplica` | string | Pod name of the current PRIMARY replica |
| `phase` | string | Overall lifecycle phase |
| `bootstrapAttempts` | int32 | Number of DROP-and-recreate bootstrap retries; resets to `0` on success and caps at 3 before surfacing `BootstrapFailed` |
| `degradedReplicas` | []string | Synchronous replicas that are asynchronous for now and are not promoted (`unavailableSecondaryPolicy: AllowWrites`) |
| `replicaStatuses` | []AGReplicaStatus | Per-replica role, synchronization state, and connectivity |
| `conditions` | []Condition | Includes `BootstrapFailed` when the circuit breaker trips after repeated bootstrap failures |

## Testing

See [testing.md](testing.md) for all tests: the unit tests, the e2e suite, the failover scenarios with and without TPC-C load, and the lifecycle scenarios (pod template changes, operator upgrades, recreating the AG, adding a replica, interrupted seeding).

A quick smoke test, run from the repository root with the operator installed and no AG named `mssql-ag` yet:

```bash
kubectl create secret generic mssql-ag-secret --from-literal=SA_PASSWORD='YourStrong!Passw0rd'
kubectl apply -f config/samples/sql_v1alpha1_sqlserveravailabilitygroup_3sync.yaml
./testing/wait-ag-init.sh
./testing/setup-db.sh
./testing/test-a-planned-stub.sh
./testing/test-b-unplanned-stub.sh
```

This deploys a three-replica AG in the `default` namespace, adds a test database, and runs three planned and three unplanned failovers.

Additional helpers under `testing/`:

- `setup-tpcc.sh` — restores the 5 GB `TPCC-5G.bak` from Azure Blob into the current primary, switches the database to FULL recovery, adds it to the AG, and waits for all three replicas to report `SYNCHRONIZED`.
- `test-d-slow-failover.sh` — cordons the primary's node and force-deletes its pod, so that failover happens only after `failoverThresholdSeconds`.
- `write-check.sh` — checks that no confirmed write is lost during a test and measures how long writes pause.
- `wait-synchronized.sh` — finds the current primary by asking each replica before polling `sys.dm_hadr_availability_replica_states`, so it keeps working after unplanned failovers rotate the role off `mssql-ag-0`.

## Troubleshooting

### Operator

```sh
# Stream operator logs
kubectl logs -n sql-on-k8s-operator-system \
  deployment/sql-on-k8s-operator-controller-manager -f

# Filter for errors and reconcile decisions
kubectl logs -n sql-on-k8s-operator-system \
  deployment/sql-on-k8s-operator-controller-manager --since=10m \
  | grep -E "ERROR|error|Failover|NotReady|threshold|bootstrap|InitializationComplete"

# Check the operator pod itself (ImagePullBackOff, CrashLoopBackOff, etc.)
kubectl describe pod -n sql-on-k8s-operator-system \
  -l control-plane=controller-manager
```

### Standalone instance

```sh
kubectl get sqli mssql-standalone -o yaml | grep -A 20 "^status:"
kubectl describe statefulset mssql-standalone
kubectl describe pod mssql-standalone-0
kubectl get pvc -l app=mssql-standalone
kubectl get configmap mssql-standalone-mssql-conf -o yaml
```

### Availability Group — bootstrap

```sh
# Status and primary replica
kubectl get sqlag mssql-ag -o jsonpath='{.status}' | python3 -m json.tool

# Pod readiness and ag-role labels
kubectl get pods -l app=mssql-ag \
  -o custom-columns='POD:.metadata.name,READY:.status.containerStatuses[0].ready,ROLE:.metadata.labels.sql\.mssql\.microsoft\.com/ag-role'

# Pod events
kubectl describe pod mssql-ag-0 | grep -A 20 "^Events:"

# Verify AG cluster type (NONE vs EXTERNAL)
sqlcmd -S localhost,1433 -U sa -P 'YourStrong!Passw0rd' \
  -Q "SELECT name, cluster_type_desc FROM sys.availability_groups"
```

### Availability Group — synchronization health

```sh
# Replica health: role, sync state, queue depths
sqlcmd -S localhost,1433 -U sa -P 'YourStrong!Passw0rd' -Q \
  "SELECT r.replica_server_name, rs.role_desc,
          rs.synchronization_health_desc,
          drs.synchronization_state_desc,
          drs.log_send_queue_size, drs.redo_queue_size
   FROM sys.dm_hadr_availability_replica_states rs
   JOIN sys.availability_replicas r ON rs.replica_id = r.replica_id
   LEFT JOIN sys.dm_hadr_database_replica_states drs
       ON rs.replica_id = drs.replica_id AND drs.is_local = 0
   ORDER BY rs.role_desc, r.replica_server_name"

# Automatic seeding history and state
sqlcmd -S localhost,1433 -U sa -P 'YourStrong!Passw0rd' -Q \
  "SELECT r.replica_server_name, das.current_state, das.failure_state_desc,
          das.start_time, das.completion_time
   FROM sys.dm_hadr_automatic_seeding das
   JOIN sys.availability_replicas r ON das.ag_remote_replica_id = r.replica_id"

# Connect directly to a specific pod (bypass listener)
kubectl port-forward pod/mssql-ag-1 14331:1433 &
sqlcmd -S localhost,14331 -U sa -P 'YourStrong!Passw0rd' \
  -Q "SELECT @@SERVERNAME, role_desc FROM sys.dm_hadr_availability_replica_states WHERE is_local = 1"
kill %1
```

### Availability Group — restart an interrupted seed

<a id="restart-an-interrupted-seed"></a>

The operator restarts an interrupted seed itself, up to three times. It drops only a copy that is still `RESTORING`, never joined the AG, and appeared when a seed recorded on the primary started, so a backup that you restore by hand is left alone. In all other cases it sets the condition `ReplicaRecoveryFailed` with reason `SeedingInterrupted` and leaves the replica to you.

Check the replica's error log first: running out of memory (Msg 701) is a common cause, and the next seed fails the same way until you raise the container memory limit. Seeding needs memory on top of `memory.memorylimitmb`, so leave a wide margin between the two: in tests 1 GiB was not enough and 4 GiB was.

```sql
-- On the replica named in the condition: the copy is incomplete and still RESTORING
DROP DATABASE [mydb];

-- On the primary: cancel the old seed, then start a new one
ALTER AVAILABILITY GROUP [AG1] MODIFY REPLICA ON N'mssql-ag-2' WITH (SEEDING_MODE = MANUAL);
ALTER AVAILABILITY GROUP [AG1] MODIFY REPLICA ON N'mssql-ag-2' WITH (SEEDING_MODE = AUTOMATIC);
```

### Availability Group — failover

```sh
# Check which replicas are failover candidates
sqlcmd -S localhost,1433 -U sa -P 'YourStrong!Passw0rd' -Q \
  "SELECT r.replica_server_name, r.availability_mode_desc,
          r.failover_mode_desc, rs.synchronization_health_desc
   FROM sys.availability_replicas r
   JOIN sys.dm_hadr_availability_replica_states rs ON r.replica_id = rs.replica_id
   WHERE r.availability_mode_desc = 'SYNCHRONOUS_COMMIT'
     AND r.failover_mode_desc     = 'AUTOMATIC'"

# Check RESOLVING replicas (operator will transition these on next reconcile)
sqlcmd -S localhost,1433 -U sa -P 'YourStrong!Passw0rd' -Q \
  "SELECT r.replica_server_name, rs.role_desc, rs.operational_state_desc
   FROM sys.dm_hadr_availability_replica_states rs
   JOIN sys.availability_replicas r ON rs.replica_id = r.replica_id
   WHERE rs.role_desc = 'RESOLVING'"
```

### Services and connectivity

```sh
kubectl get svc -l app=mssql-ag -o wide
kubectl get svc mssql-ag-listener -o jsonpath='{.spec.selector}' | python3 -m json.tool
kubectl get svc mssql-ag-listener

# Force a reconcile
kubectl annotate sqlag mssql-ag reconcile-trigger="$(date +%s)" --overwrite
```

### CRD schema errors

```sh
# Re-apply CRDs after editing *_types.go
kubectl apply -f config/crd/bases/sql.mssql.microsoft.com_sqlserveravailabilitygroups.yaml
kubectl apply -f config/crd/bases/sql.mssql.microsoft.com_sqlserverinstances.yaml
```

## Development

```sh
# Run unit tests
make test

# Run the e2e suite in a Kind cluster; read testing.md first, it uses the current kubeconfig context
make test-e2e

# Regenerate CRDs and RBAC after editing *_types.go
make manifests generate

# Auto-fix lint issues
make lint-fix

# Run locally (no in-cluster deployment required)
make run
```

Run `make help` for the full list of available targets.

## Uninstall

```sh
# Remove CRs
kubectl delete -k config/samples/

# Remove the controller and CRDs
make undeploy
make uninstall
```

## License

Copyright 2026 Anthony Nocentino

This program is free software: you can redistribute it and/or modify it under
the terms of the GNU Affero General Public License as published by the Free
Software Foundation, either version 3 of the License, or (at your option) any
later version.

This program is distributed in the hope that it will be useful, but WITHOUT
ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License for more
details.

You should have received a copy of the GNU Affero General Public License along
with this program. If not, see <https://www.gnu.org/licenses/>.

Releases prior to this license change (v0.46 and earlier) remain available
under their original Apache License, Version 2.0 terms.

If you use this project, please cite it — see [CITATION.cff](CITATION.cff).
