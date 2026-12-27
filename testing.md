# Testing

This document covers the failover and lifecycle testing infrastructure for the sql-on-k8s-operator. All scripts live in the `testing/` directory.

## Test plans

Three test plans define the failover validation strategy, each building on the previous:

### 1. Stub database — no load ([Test-ThreeReplica-DBStub.md](testing/Test-ThreeReplica-DBStub.md))

Validates failover mechanics in isolation. Deploys a 3-sync-replica AG, creates a lightweight `tpcc` database (empty, no restore), adds it to the AG, and runs failover scenarios with no transactional load. This is the fastest way to verify operator logic after code changes.

### 2. TPCC-5G database — no load ([Test-ThreeReplica-TPCC-5G.md](testing/Test-ThreeReplica-TPCC-5G.md))

Same failover scenarios but with a real 6.3 GB TPC-C database (50 warehouses) restored from Azure Blob Storage. Tests that the operator handles the seeding, synchronization, and failover of a production-sized database correctly — without concurrent write pressure.

### 3. TPCC-5G database — under TPC-C load ([Test-ThreeReplica-TPCC-5G-Load.md](testing/Test-ThreeReplica-TPCC-5G-Load.md))

The full validation. Restores the same 6.3 GB database, starts HammerDB TPC-C workload (50 warehouses, 8 virtual users), waits 5 minutes for steady state, then runs failover scenarios under continuous transactional pressure. HammerDB is stopped before each failover and restarted after recovery.

## Failover scenarios

All three test plans exercise scenarios A to C. D and E cover slower failure modes:

| Scenario | Script (stub) | Script (load) | What it tests |
|----------|--------------|---------------|---------------|
| **Test A — Planned rotation** | `test-a-planned-stub.sh` | `test-a-load.sh` | Coordinated failover: 0→1→2→0. Each hop uses `ALTER AG FAILOVER` with external cluster session context. Validates the preStop hook path. |
| **Test B — Unplanned failover** | `test-b-unplanned-stub.sh` | `test-b-load.sh` | Force-delete the primary pod 3 times. The operator detects the failure, promotes a sync secondary, and recovers the restarted replica via bilateral HADR endpoint restart. |
| **Test C — PreStop hook** | `test-c-prestop-stub.sh` | `test-c-load.sh` | Graceful delete (with grace period) 3 times. The preStop lifecycle hook takes the AG offline on the old primary, runs `ALTER AG FAILOVER` on a synchronized secondary and then shuts SQL Server down, so the operator never triggers unplanned failover. |
| **Test D — Slow failover** | `test-d-slow-failover.sh` | — | Cordon the node, then force-delete the primary. Its replacement stays Pending, so the operator promotes a secondary only after `failoverThresholdSeconds`. |
| **Test E — Frozen primary** | `test-e-sigstop-stub.sh` | `test-e-load.sh` | `SIGSTOP` the `sqlservr` process. The pod keeps running, so only the readiness probe reveals the failure. |

### Pass criteria

Each round must satisfy:
- All 3 replicas reach `HEALTHY` + `SYNCHRONIZED` within 120 seconds (300 seconds for tests D and E)
- The operator updates `status.primaryReplica` to match the actual SQL Server primary
- No data loss (planned failover uses `ALTER AG FAILOVER`, never `FORCE_FAILOVER_ALLOW_DATA_LOSS`)

Tests A to E do not check for data loss themselves. Run them together with the [confirmed-write check](#confirmed-write-check) to prove it.

## Lifecycle scenarios

These tests change the AG instead of breaking it. Each one writes through the listener the whole time, prints PASS or FAIL per check, and exits with 1 if a check failed.

| Scenario | Script | What it tests | Pass criteria |
|----------|--------|---------------|---------------|
| **Test F — Pod template change** | `test-f-template-change.sh` | Change the CPU limit and change it back | Every pod is replaced, at most one is down at a time, the primary role moves, writes pause for less than 10 s |
| **Test G — Operator upgrade** | `test-g-operator-upgrade.sh <image>` | Change the operator image | Pods restart only if the new version changes the pod template, writes pause for less than 10 s |
| **Test H — Recreate the AG resource** | `test-h-recreate-ag.sh` | Delete the resource while pod-0 is not the primary, then apply it again over the same volumes | Same primary, same AG id, volumes kept |
| **Test I — Add a replica** | `test-i-add-replica.sh` | Add a replica, fail over to it and back, then change its availability mode and readable setting. Also tries to insert one in the middle of the list | It joins with the same data, can be the primary, SQL Server has the new settings, the insert is rejected |
| **Test J — Interrupted seeding** | `test-j-interrupted-seed.sh` | Kill the last replica while it is being seeded, then follow the README recovery steps | `ReplicaRecoveryFailed` is set with reason `SeedingInterrupted`, then cleared after the recovery |

All of them also require that no confirmed write is lost and that every replica is healthy at the end.

They need an AG with at least 2 synchronous replicas and the database from `setup-db.sh`, and an operator version that supports these changes:

```bash
make deploy IMG=<registry>/sql-on-k8s-operator:<tag>
kubectl create secret generic mssql-ag-secret --from-literal=SA_PASSWORD='YourStrong!Passw0rd'
kubectl apply -f config/samples/sql_v1alpha1_sqlserveravailabilitygroup_3sync.yaml
./testing/wait-ag-init.sh
./testing/setup-db.sh
./testing/test-f-template-change.sh
```

- `phase1-deploy.sh` installs the released version from `dist/install.yaml`, not your working copy.
- Run test I last. Replicas cannot be removed, so the AG keeps the new one. The cluster needs room for one more SQL Server pod.
- Tests H and I report some write pauses without checking them. Test H stops all pods. Test I fails over directly in SQL Server, and the listener only follows once the operator notices the new primary (48 to 59 s when tested).
- Test J drops `testdb` on the last replica and adds about 1 GB of rows if the database is smaller, because a small database is seeded before the pod can be killed.
- Tests I and J seed a full copy of the database. If SQL Server restarts with Msg 701 during seeding, raise the memory limit, see [the README](README.md#restart-an-interrupted-seed).

## Confirmed-write check

`write-check.sh` starts a pod that inserts rows through the listener and records every id SQL Server confirmed. The report compares those ids with the rows on the current primary, and shows the longest time without a confirmed write. Tests F to J use it automatically; run it around any other test like this:

```bash
./testing/write-check.sh start
./testing/test-b-unplanned-stub.sh
./testing/write-check.sh report test-b   # exit code 1 if a confirmed write is missing
./testing/write-check.sh stop
```

## End-to-end failover test

`test-ag-failover.sh` is a self-contained script that deploys an AG from scratch and exercises both planned and unplanned failover. It does not require HammerDB or a pre-existing database.

```bash
./testing/test-ag-failover.sh all        # Run all 5 phases
./testing/test-ag-failover.sh deploy     # Phase 1: clean deploy
./testing/test-ag-failover.sh verify     # Phase 2: wait for bootstrap
./testing/test-ag-failover.sh adddb      # Phase 3: create + seed testdb
./testing/test-ag-failover.sh planned    # Phase 4: planned failover
./testing/test-ag-failover.sh unplanned  # Phase 5: unplanned failover
```

## Scripts

### Test scripts

| Script | Description |
|--------|-------------|
| `test-ag-failover.sh` | End-to-end: deploy AG + planned + unplanned failover (no load) |
| `test-a-planned-stub.sh` | Planned failover rotation with stub DB |
| `test-a-load.sh` | Planned failover rotation under TPC-C load |
| `test-b-unplanned-stub.sh` | Unplanned failover ×3 with stub DB |
| `test-b-load.sh` | Unplanned failover ×3 under TPC-C load |
| `test-c-prestop-stub.sh` | PreStop hook failover ×3 with stub DB |
| `test-c-load.sh` | PreStop hook failover ×3 under TPC-C load |
| `test-d-slow-failover.sh` | Failover after the NotReady threshold, with the node cordoned |
| `test-e-sigstop-stub.sh` | Frozen primary with stub DB |
| `test-e-load.sh` | Frozen primary ×3 under TPC-C load |
| `test-f-template-change.sh` | Pod template change ×2 under write load |
| `test-g-operator-upgrade.sh` | Operator image change under write load |
| `test-h-recreate-ag.sh` | Delete and recreate the AG resource over its volumes |
| `test-i-add-replica.sh` | Add a replica, fail over to it and change its settings |
| `test-j-interrupted-seed.sh` | Interrupt seeding and recover the replica |

### Helper scripts (called by test scripts)

| Script | Description | Used by |
|--------|-------------|---------|
| `monitor-ag.sh` | Writes 1-second CSV of AG role/health/pod readiness | Tests A to E |
| `write-check.sh` | Checks for lost confirmed writes and measures write pauses | Run by hand |
| `lib-ag.sh` | Shared functions, sourced by other scripts | `write-check.sh`, tests F to J |
| `logbackup-loop.sh` | `BACKUP LOG [tpcc] TO DISK='NUL'` every 30 s | Load test scripts |
| `wait-synchronized.sh` | Polls until all replicas are SYNCHRONIZED + HEALTHY | `setup-db.sh` |

### Setup scripts

| Script | Description |
|--------|-------------|
| `phase1-deploy.sh` | Clean-slate: tear down existing AG, deploy operator + 3-sync CR |
| `setup-db.sh` | Create test DB, add to AG, wait for synchronization |
| `setup-tpcc.sh` | Restore TPCC-5G from Azure Blob Storage, add to AG, wait for synchronization |
| `wait-ag-init.sh` | Block until `initializationComplete=true` |

### Diagnostic scripts

| Script | Description |
|--------|-------------|
| `check-health.sh` | Check if all replicas are healthy and synchronized |
| `check-seeding.sh` | Debug automatic seeding progress and failures |
| `diagnose-ag.sh` | Per-pod role/health snapshot (useful when primary is unknown) |
| `collect-logs.sh` | Gather operator + SQL Server logs into `logs/` |

## Load testing prerequisites

The load test scripts (`test-a-load.sh`, `test-b-load.sh`, `test-c-load.sh`, `test-e-load.sh`) require:

1. A [HammerDB](https://github.com/nocentino/hammerdb) Docker setup
2. A `hammerdb.env` file pointing at the AG listener IP
3. TPCC-5G database (50 warehouses, ~6.3 GB) restored and added to the AG

## Output

All test scripts save their results to `testing/logs/`. Tests A to E also save a CSV from `monitor-ag.sh` with 1-second snapshots of replica role, sync state, and pod readiness for post-test analysis.
