//go:build e2e
// +build e2e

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

package e2e

// agCRYAML is a 3-replica AG CR used in AG lifecycle tests.
// CLUSTER_TYPE = EXTERNAL lets the operator act as the external cluster manager:
//   - ALTER AVAILABILITY GROUP ... FAILOVER is available for clean planned failovers.
//   - The operator detects primary failure via pod health checks and issues the same
//     non-forced FAILOVER on a synchronized secondary; it never forces data loss.
//
// No Pacemaker installation is required; the operator fulfils the cluster-manager role.
// The secret mssql-ag-secret must be created before applying.
const agCRYAML = `
apiVersion: sql.mssql.microsoft.com/v1alpha1
kind: SQLServerAvailabilityGroup
metadata:
  name: mssql-ag
  namespace: default
spec:
  agName: AG1
  image: mcr.microsoft.com/mssql/server:2022-latest
  edition: Developer
  acceptEula: "Y"
  saPasswordSecretRef:
    name: mssql-ag-secret
    key: SA_PASSWORD
  clusterType: EXTERNAL
  automaticFailover:
    enabled: true
    failoverThresholdSeconds: 30
  replicas:
    - name: primary
      availabilityMode: SynchronousCommit
      failoverMode: Automatic
    - name: secondary-1
      availabilityMode: SynchronousCommit
      failoverMode: Automatic
      readableSecondary: true
    - name: secondary-2
      availabilityMode: AsynchronousCommit
      failoverMode: Manual
      readableSecondary: true
  endpointPort: 5022
  listener:
    name: mssql-ag-listener
    port: 1433
    serviceType: ClusterIP
  mssqlConf:
    memory.memorylimitmb: "2048"
  storage:
    accessModes: [ReadWriteOnce]
    dataVolumeSize: 20Gi
  resources:
    requests:
      cpu: "500m"
      memory: "2Gi"
    limits:
      cpu: "2"
      memory: "4Gi"
`

// ag2ReplicaCRYAML is agCRYAML without its last replica, used for the scale-up and scale-down tests.
const ag2ReplicaCRYAML = `
apiVersion: sql.mssql.microsoft.com/v1alpha1
kind: SQLServerAvailabilityGroup
metadata:
  name: mssql-ag
  namespace: default
spec:
  agName: AG1
  image: mcr.microsoft.com/mssql/server:2022-latest
  edition: Developer
  acceptEula: "Y"
  saPasswordSecretRef:
    name: mssql-ag-secret
    key: SA_PASSWORD
  clusterType: EXTERNAL
  automaticFailover:
    enabled: true
    failoverThresholdSeconds: 30
  replicas:
    - name: primary
      availabilityMode: SynchronousCommit
      failoverMode: Automatic
    - name: secondary-1
      availabilityMode: SynchronousCommit
      failoverMode: Automatic
      readableSecondary: true
  endpointPort: 5022
  listener:
    name: mssql-ag-listener
    port: 1433
    serviceType: ClusterIP
  mssqlConf:
    memory.memorylimitmb: "2048"
  storage:
    accessModes: [ReadWriteOnce]
    dataVolumeSize: 20Gi
  resources:
    requests:
      cpu: "500m"
      memory: "2Gi"
    limits:
      cpu: "2"
      memory: "4Gi"
`

// agPendingCRYAML is an AG whose pods stay Pending because no node matches the selector.
const agPendingCRYAML = `
apiVersion: sql.mssql.microsoft.com/v1alpha1
kind: SQLServerAvailabilityGroup
metadata:
  name: mssql-ag-pending
  namespace: default
spec:
  agName: AG2
  image: mcr.microsoft.com/mssql/server:2022-latest
  edition: Developer
  acceptEula: "Y"
  saPasswordSecretRef:
    name: mssql-ag-secret
    key: SA_PASSWORD
  clusterType: EXTERNAL
  nodeSelector:
    e2e.example.com/no-such-node: "true"
  replicas:
    - name: primary
      availabilityMode: SynchronousCommit
      failoverMode: Automatic
    - name: secondary-1
      availabilityMode: SynchronousCommit
      failoverMode: Automatic
  storage:
    accessModes: [ReadWriteOnce]
    dataVolumeSize: 1Gi
`

// instanceCRYAML is a standalone SQLServerInstance used in standalone tests.
const instanceCRYAML = `
apiVersion: sql.mssql.microsoft.com/v1alpha1
kind: SQLServerInstance
metadata:
  name: mssql-e2e
  namespace: default
spec:
  image: mcr.microsoft.com/mssql/server:2022-latest
  edition: Developer
  acceptEula: "Y"
  saPasswordSecretRef:
    name: mssql-secret
    key: SA_PASSWORD
  mssqlConf:
    memory.memorylimitmb: "2048"
  storage:
    accessModes: [ReadWriteOnce]
    dataVolumeSize: 10Gi
  resources:
    requests:
      cpu: "500m"
      memory: "2Gi"
    limits:
      cpu: "2"
      memory: "4Gi"
`

// createTestDB is T-SQL that creates a test database and table for data-loss validation.
const createTestDB = `
IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = 'testdb')
  CREATE DATABASE testdb;
`

const createTestTable = `
IF NOT EXISTS (SELECT 1 FROM testdb.sys.tables WHERE name = 't')
BEGIN
  CREATE TABLE testdb.dbo.t (
    id   INT IDENTITY(1,1) PRIMARY KEY,
    val  NVARCHAR(64)      NOT NULL,
    ts   DATETIME2         NOT NULL DEFAULT SYSDATETIME()
  );
END
`

// addDBToAG takes a full backup of testdb then adds it to the AG.
// With SEEDING_MODE = AUTOMATIC the primary VDI-seeds secondaries automatically.
// Use this when the secondaries have never had testdb (first-time seeding).
const addDBtoAGSQL = `
BACKUP DATABASE testdb TO DISK = '/var/opt/mssql/data/testdb.bak' WITH INIT, FORMAT;
ALTER AVAILABILITY GROUP AG1 ADD DATABASE testdb;
`

// backupTestDBSQL takes a full backup of testdb without adding it to the AG.
// Used when the caller needs to pre-restore the backup on secondaries BEFORE
// the ADD DATABASE step to avoid conflicts with automatic seeding.
const backupTestDBSQL = `BACKUP DATABASE testdb TO DISK = '/var/opt/mssql/data/testdb.bak' WITH INIT, FORMAT;`

// addTestDBtoAGSQL adds the already-backed-up testdb to the AG.
// Run on primary AFTER secondaries have been pre-restored WITH NORECOVERY.
const addTestDBtoAGSQL = `ALTER AVAILABILITY GROUP AG1 ADD DATABASE testdb;`

// restoreTestDBForHADR restores testdb on a secondary in NORECOVERY state,
// ready to join the AG. Run BEFORE addTestDBtoAGSQL on the primary.
const restoreTestDBForHADR = `RESTORE DATABASE testdb FROM DISK = '/var/opt/mssql/data/testdb.bak' WITH NORECOVERY, REPLACE;`

// joinDBOnSecondarySQL joins an already-restored testdb to the named AG,
// guarded by an idempotency check so that re-running it does not produce
// the noisy Error 41145 ("The database has already joined the AG").
// Run AFTER addTestDBtoAGSQL on the primary.
const joinDBOnSecondarySQL = `
IF NOT EXISTS (
    SELECT 1
    FROM sys.dm_hadr_database_replica_states drs
    JOIN sys.availability_groups ag ON drs.group_id = ag.group_id
    JOIN sys.databases d ON drs.database_id = d.database_id
    WHERE ag.name = 'AG1' AND d.name = 'testdb' AND drs.is_local = 1
)
BEGIN
    ALTER DATABASE testdb SET HADR AVAILABILITY GROUP = AG1;
END`

// removeDBFromAGSQL removes testdb from the AG gracefully (run on primary).
const removeDBFromAGSQL = `ALTER AVAILABILITY GROUP AG1 REMOVE DATABASE testdb;`
