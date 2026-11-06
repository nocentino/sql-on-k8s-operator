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

import (
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var _ = Describe("AG Database Membership", Ordered, Label("ag", "databases"), func() {
	var primary string

	AfterEach(func() { captureArtifacts("AG Databases " + CurrentSpecReport().FullText()) })

	BeforeAll(func() {
		By("waiting for AG bootstrap")
		waitForAGBootstrap("mssql-ag", 10*time.Minute)
		primary = getAGPrimary("mssql-ag")
		Expect(primary).NotTo(BeEmpty())

		// Idempotent cleanup: remove agdb from the AG and drop it on all replicas so
		// the test starts clean even if a previous run failed mid-way.
		By("cleaning up any leftover agdb from previous runs")
		// Remove from AG cluster-wide (best-effort; fails silently if not in AG).
		_, _ = execSQL(primary,
			"IF EXISTS (SELECT 1 FROM sys.availability_databases_cluster WHERE database_name = 'agdb') "+
				"ALTER AVAILABILITY GROUP AG1 REMOVE DATABASE agdb;")
		// Set HADR OFF on secondaries (handles databases stuck in RESTORING state).
		for _, pod := range []string{"mssql-ag-1", "mssql-ag-2"} {
			if pod != primary {
				_, _ = execSQL(pod,
					"IF EXISTS (SELECT 1 FROM sys.databases WHERE name = 'agdb') "+
						"ALTER DATABASE agdb SET HADR OFF;")
			}
		}
		// Drop database on all pods.
		for _, pod := range []string{"mssql-ag-0", "mssql-ag-1", "mssql-ag-2"} {
			_, _ = execSQL(pod, "DROP DATABASE IF EXISTS agdb;")
		}
	})

	Context("Add database to AG", func() {
		const dbName = "agdb"

		It("should add a database to the AG and synchronize it across replicas", func() {
			By("creating database " + dbName + " on primary")
			_, err := execSQL(primary, fmt.Sprintf(
				"IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = '%s') CREATE DATABASE %s", dbName, dbName))
			Expect(err).NotTo(HaveOccurred())

			By("creating a test table in " + dbName)
			_, err = execSQL(primary, fmt.Sprintf(
				"IF NOT EXISTS (SELECT 1 FROM %s.sys.tables WHERE name = 'records') "+
					"CREATE TABLE %s.dbo.records (id INT IDENTITY PRIMARY KEY, val NVARCHAR(64))", dbName, dbName))
			Expect(err).NotTo(HaveOccurred())

			By("inserting 10 rows before adding to AG")
			for i := 0; i < 10; i++ {
				_, err = execSQL(primary, fmt.Sprintf("INSERT INTO %s.dbo.records (val) VALUES ('pre-ag-%d')", dbName, i))
				Expect(err).NotTo(HaveOccurred())
			}

			By("taking full backup and adding " + dbName + " to AG1 – automatic seeding propagates to secondaries")
			// SQL Server requires at least one full backup before a database can join an AG.
			// With SEEDING_MODE = AUTOMATIC the primary VDI-seeds the database directly to every
			// connected secondary; no manual backup/restore is needed on secondaries.
			_, err = execSQL(primary, fmt.Sprintf(
				"BACKUP DATABASE %s TO DISK = '/var/opt/mssql/data/%s.bak' WITH INIT, FORMAT; "+
					"ALTER AVAILABILITY GROUP AG1 ADD DATABASE %s;", dbName, dbName, dbName))
			Expect(err).NotTo(HaveOccurred())

			By("waiting for " + dbName + " to be seeded on every secondary")
			for _, pod := range []string{"mssql-ag-1", "mssql-ag-2"} {
				if pod == primary {
					continue
				}
				Eventually(func(g Gomega) {
					out, err := execSQL(pod, fmt.Sprintf(
						"SET NOCOUNT ON; SELECT synchronization_state_desc "+
							"FROM sys.dm_hadr_database_replica_states "+
							"WHERE DB_NAME(database_id) = '%s' AND is_local = 1", dbName))
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(out).To(Or(
						ContainSubstring("SYNCHRONIZING"),
						ContainSubstring("SYNCHRONIZED"),
					), "database %s not yet seeded on %s", dbName, pod)
				}, 5*time.Minute, 10*time.Second).Should(Succeed())
			}

			By("verifying " + dbName + " is in AG on the primary")
			Eventually(func(g Gomega) {
				out, err := execSQL(primary, fmt.Sprintf(
					"SET NOCOUNT ON; SELECT COUNT(*) FROM sys.availability_databases_cluster WHERE database_name = '%s'", dbName))
				g.Expect(err).NotTo(HaveOccurred())
				var count int
				for _, line := range strings.Split(out, "\n") {
					line = strings.TrimSpace(line)
					if _, scanErr := fmt.Sscanf(line, "%d", &count); scanErr == nil {
						break
					}
				}
				g.Expect(count).To(Equal(1), "Database %s not in AG", dbName)
			}, 3*time.Minute, 10*time.Second).Should(Succeed())

			By("verifying row count consistency across replicas")
			Eventually(func(g Gomega) {
				for _, pod := range []string{"mssql-ag-1", "mssql-ag-2"} {
					out, err := execSQL(pod, fmt.Sprintf(
						"SET NOCOUNT ON; SELECT COUNT(*) FROM %s.dbo.records", dbName))
					g.Expect(err).NotTo(HaveOccurred(), "query failed on %s", pod)
					var count int
					for _, line := range strings.Split(out, "\n") {
						line = strings.TrimSpace(line)
						if _, scanErr := fmt.Sscanf(line, "%d", &count); scanErr == nil {
							break
						}
					}
					g.Expect(count).To(Equal(10), "replica %s has wrong row count for %s", pod, dbName)
				}
			}, 5*time.Minute, 10*time.Second).Should(Succeed())
		})
	})

	Context("Remove database from AG", func() {
		const dbName = "agdb"

		It("should remove a database from the AG without affecting data on the primary", func() {
			By("verifying " + dbName + " is in the AG before removal")
			out, err := execSQL(primary, fmt.Sprintf(
				"SET NOCOUNT ON; SELECT COUNT(*) FROM sys.availability_databases_cluster WHERE database_name = '%s'", dbName))
			Expect(err).NotTo(HaveOccurred())
			Expect(out).To(ContainSubstring("1"), dbName+" must be in the AG before removal test")

			By("counting rows before removal to confirm data is preserved")
			rowsBefore := 0
			for _, line := range strings.Split(out, "\n") {
				line = strings.TrimSpace(line)
				if _, scanErr := fmt.Sscanf(line, "%d", &rowsBefore); scanErr == nil {
					break
				}
			}
			// Re-count rows directly
			rowOut, _ := execSQL(primary, fmt.Sprintf(
				"SET NOCOUNT ON; SELECT COUNT(*) FROM %s.dbo.records", dbName))
			for _, line := range strings.Split(rowOut, "\n") {
				line = strings.TrimSpace(line)
				if _, scanErr := fmt.Sscanf(line, "%d", &rowsBefore); scanErr == nil {
					break
				}
			}

			By("removing " + dbName + " from AG1")
			_, err = execSQL(primary, fmt.Sprintf("ALTER AVAILABILITY GROUP AG1 REMOVE DATABASE %s", dbName))
			Expect(err).NotTo(HaveOccurred())

			By("verifying " + dbName + " is no longer in the AG")
			Eventually(func(g Gomega) {
				out, err := execSQL(primary, fmt.Sprintf(
					"SET NOCOUNT ON; SELECT COUNT(*) FROM sys.availability_databases_cluster WHERE database_name = '%s'", dbName))
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(out).To(ContainSubstring("0"), dbName+" should not be in the AG after removal")
			}, 2*time.Minute, 5*time.Second).Should(Succeed())

			By("verifying data is still intact on primary after removal")
			rowOut2, err := execSQL(primary, fmt.Sprintf(
				"SET NOCOUNT ON; SELECT COUNT(*) FROM %s.dbo.records", dbName))
			Expect(err).NotTo(HaveOccurred())
			var rowsAfter int
			for _, line := range strings.Split(rowOut2, "\n") {
				line = strings.TrimSpace(line)
				if _, scanErr := fmt.Sscanf(line, "%d", &rowsAfter); scanErr == nil {
					break
				}
			}
			Expect(rowsAfter).To(Equal(rowsBefore), "Data loss on primary after removing from AG!")

			// Final cleanup: drop agdb so the AG is back to clean state for subsequent runs.
			By("dropping " + dbName + " from all replicas")
			for _, pod := range []string{"mssql-ag-0", "mssql-ag-1", "mssql-ag-2"} {
				_, _ = execSQL(pod, "DROP DATABASE IF EXISTS agdb;")
			}
		})
	})
})
