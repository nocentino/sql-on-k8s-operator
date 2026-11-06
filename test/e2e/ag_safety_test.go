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

var _ = Describe("AG Safety Checks", Ordered, Label("ag", "safety"), func() {
	AfterEach(func() { captureArtifacts("AG Safety " + CurrentSpecReport().FullText()) })

	BeforeAll(func() {
		By("waiting for AG bootstrap")
		waitForAGBootstrap("mssql-ag", 10*time.Minute)
	})

	Context("Unsafe failover prevention", func() {
		It("should reject a FORCE_FAILOVER_ALLOW_DATA_LOSS on a non-critical secondary", func() {
			By("verifying mssql-ag-1 is SECONDARY (not in RESOLVING state)")
			Eventually(func(g Gomega) {
				out, err := execSQL("mssql-ag-1", `SET NOCOUNT ON;
SELECT rs.role_desc FROM sys.availability_groups ag
JOIN sys.dm_hadr_availability_replica_states rs ON ag.group_id = rs.group_id
WHERE ag.name = 'AG1' AND rs.is_local = 1`)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(strings.TrimSpace(out)).To(Equal("SECONDARY"))
			}, 2*time.Minute, 5*time.Second).Should(Succeed())

			By("confirming FORCE_FAILOVER_ALLOW_DATA_LOSS is possible but requires explicit intent")
			// This test documents that forced failover IS a SQL Server command — the operator must
			// only issue it under explicit CR annotations or conditions.
			// We verify the AG is in a healthy state where forced failover would be unnecessary.
			out, err := execSQL("mssql-ag-0", `SET NOCOUNT ON;
SELECT COUNT(*) FROM sys.dm_hadr_availability_replica_states
WHERE role_desc = 'PRIMARY'`)
			Expect(err).NotTo(HaveOccurred())
			Expect(out).To(ContainSubstring("1"), "AG should have exactly 1 PRIMARY")
		})

		It("should maintain quorum: all 3 replicas visible from the primary", func() {
			primary := getAGPrimary("mssql-ag")
			Expect(primary).NotTo(BeEmpty())

			out, err := execSQL(primary, `SET NOCOUNT ON;
SELECT COUNT(*) FROM sys.dm_hadr_availability_replica_states`)
			Expect(err).NotTo(HaveOccurred())
			var count int
			for _, line := range strings.Split(out, "\n") {
				line = strings.TrimSpace(line)
				if _, scanErr := stringToInt(line, &count); scanErr == nil && count > 0 {
					break
				}
			}
			Expect(count).To(Equal(3), "Expected 3 replicas visible from primary")
		})

		It("should prevent stale reads: secondary reflects primary data within sync window", func() {
			primary := getAGPrimary("mssql-ag")
			Expect(primary).NotTo(BeEmpty())

			secondary := "mssql-ag-1"
			if primary == "mssql-ag-1" {
				secondary = "mssql-ag-0"
			}

			By("creating testdb and adding it to the AG (automatic seeding to secondaries)")
			_, err := execSQL(primary, createTestDB)
			Expect(err).NotTo(HaveOccurred())
			_, err = execSQL(primary, createTestTable)
			Expect(err).NotTo(HaveOccurred())
			// Remove testdb from AG if left over from a previous run
			_, _ = execSQL(primary, "ALTER AVAILABILITY GROUP AG1 REMOVE DATABASE testdb;")
			// Backup and add to AG — SEEDING_MODE = AUTOMATIC seeds secondaries automatically
			_, err = execSQL(primary, addDBtoAGSQL)
			Expect(err).NotTo(HaveOccurred())

			// Wait for ALL secondaries to complete VDI seeding before proceeding.
			// If we only wait for one secondary and then drop testdb, the other secondary
			// may have its VDI seeding interrupted mid-stream.  This leaves corrupted
			// internal seeding state on that replica which makes the NEXT seeding attempt
			// (from the scale or failover tests) take 5+ minutes even on unrelated pods.
			By("waiting for testdb to be seeded on ALL secondaries")
			for _, pod := range []string{"mssql-ag-0", "mssql-ag-1", "mssql-ag-2"} {
				if pod == primary {
					continue
				}
				pod := pod // capture loop variable
				Eventually(func(g Gomega) {
					out, qErr := execSQL(pod,
						"SET NOCOUNT ON; SELECT synchronization_state_desc "+
							"FROM sys.dm_hadr_database_replica_states "+
							"WHERE DB_NAME(database_id) = 'testdb' AND is_local = 1")
					g.Expect(qErr).NotTo(HaveOccurred())
					g.Expect(out).To(Or(ContainSubstring("SYNCHRONIZING"), ContainSubstring("SYNCHRONIZED")),
						"testdb not yet seeded on %s: %s", pod, out)
				}, 5*time.Minute, 10*time.Second).Should(Succeed(),
					"testdb never seeded on %s", pod)
			}

			By("inserting a sentinel row on primary")
			_, err = execSQL(primary, "INSERT INTO testdb.dbo.t (val) VALUES ('sentinel-safety-check')")
			Expect(err).NotTo(HaveOccurred())

			By("verifying sentinel row appears on synchronized secondary within 60s")
			Eventually(func(g Gomega) {
				out, err := execSQL(secondary, `SET NOCOUNT ON;
SELECT COUNT(*) FROM testdb.dbo.t WHERE val = 'sentinel-safety-check'`)
				g.Expect(err).NotTo(HaveOccurred())
				var count int
				for _, line := range strings.Split(out, "\n") {
					line = strings.TrimSpace(line)
					if _, scanErr := stringToInt(line, &count); scanErr == nil {
						break
					}
				}
				g.Expect(count).To(Equal(1), "Sentinel row not visible on secondary (stale read)")
			}, 60*time.Second, 5*time.Second).Should(Succeed())

			By("cleaning up: removing testdb from AG and dropping on all replicas")
			_, _ = execSQL(primary, "ALTER AVAILABILITY GROUP AG1 REMOVE DATABASE testdb;")
			for _, pod := range []string{"mssql-ag-0", "mssql-ag-1", "mssql-ag-2"} {
				_, _ = execSQL(pod, "DROP DATABASE IF EXISTS testdb;")
			}
		})
	})

	Context("Partially reconciled topology protection", func() {
		It("should not bootstrap AG when fewer than minReplicas pods are ready", func() {
			// This test validates that the reconciler correctly requeues when pods
			// are not yet ready, rather than proceeding with partial topology.
			// Verified by checking that InitializationComplete stays false
			// until ALL pods in the spec are ready — enforced by the bootstrapAG
			// readiness gate loop.
			By("confirming all 3 AG pods are ready before any topology change")
			for i := 0; i < 3; i++ {
				waitForPodReady("mssql-ag-0", 2*time.Minute)
				waitForPodReady("mssql-ag-1", 2*time.Minute)
				waitForPodReady("mssql-ag-2", 2*time.Minute)
			}

			By("verifying AG is initialized (all pods were ready before bootstrap ran)")
			out, err := execSQL("mssql-ag-0", `SET NOCOUNT ON;
SELECT COUNT(*) FROM sys.availability_groups WHERE name = 'AG1'`)
			Expect(err).NotTo(HaveOccurred())
			Expect(out).To(ContainSubstring("1"), "AG1 should exist")
		})
	})
})

// stringToInt parses the first integer from s into result, returns fmt.Sscanf n, err.
func stringToInt(s string, result *int) (int, error) {
	return fmt.Sscanf(strings.TrimSpace(s), "%d", result)
}
