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
	"os"
	"os/exec"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/anocentino/sql-on-k8s-operator/test/utils"
)

var (
	// managerImage is the manager image to be built and loaded for testing.
	// Override with IMG env var (e.g. IMG=sql-on-k8s-operator:latest).
	managerImage = "sql-on-k8s-operator:latest"
	// shouldCleanupCertManager tracks whether CertManager was installed by this suite.
	shouldCleanupCertManager = false
	setupComplete            = false
)

// TestE2E runs the e2e test suite to validate the solution in a running cluster.
//
// Environment variables:
//   - IMG                     - override the operator image (default: sql-on-k8s-operator:latest)
//   - CERT_MANAGER_INSTALL_SKIP=true - skip cert-manager installation
//   - KIND_CLUSTER_SKIP=true  - skip Kind image loading (use this for Docker Desktop)
func TestE2E(t *testing.T) {
	if v := os.Getenv("IMG"); v != "" {
		managerImage = v
	}
	RegisterFailHandler(Fail)
	_, _ = fmt.Fprintf(GinkgoWriter, "Starting sql-on-k8s-operator e2e test suite (image=%s)\n", managerImage)
	RunSpecs(t, "e2e suite")
}

var _ = BeforeSuite(func() {
	// Build the operator image unless explicitly skipped.
	if os.Getenv("BUILD_IMAGE_SKIP") != "true" {
		By("building the manager image")
		cmd := exec.Command("make", "docker-build", fmt.Sprintf("IMG=%s", managerImage))
		_, err := utils.Run(cmd)
		ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to build the manager image")
	}

	// Only load into Kind when not using Docker Desktop.
	if os.Getenv("KIND_CLUSTER_SKIP") != "true" {
		By("loading the manager image on Kind")
		err := utils.LoadImageToKindClusterWithName(managerImage)
		ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to load the manager image into Kind")
	}

	setupCertManager()
	deployOperator(managerImage)
	setupAG()
	setupComplete = true
})

var _ = AfterSuite(func() {
	if !setupComplete {
		saveArtifacts("Suite setup")
	}
	teardownAG()
	teardownOperator()
	teardownCertManager()
})

// deployOperator installs CRDs and deploys the controller-manager into the cluster.
// This is called once in BeforeSuite so all specs share the same operator instance.
func deployOperator(image string) {
	By("creating manager namespace")
	cmd := exec.Command("kubectl", "create", "ns", "sql-on-k8s-operator-system")
	_, _ = utils.Run(cmd) // idempotent: ignore error if namespace already exists

	By("labeling the namespace to enforce the restricted security policy")
	cmd = exec.Command("kubectl", "label", "--overwrite", "ns", "sql-on-k8s-operator-system",
		"pod-security.kubernetes.io/enforce=restricted")
	_, err := utils.Run(cmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to label namespace")

	By("installing CRDs")
	cmd = exec.Command("make", "install")
	_, err = utils.Run(cmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to install CRDs")

	By("deploying the controller-manager")
	cmd = exec.Command("make", "deploy", fmt.Sprintf("IMG=%s", image))
	_, err = utils.Run(cmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to deploy controller-manager")

	// Force a rollout restart so that if a stale pod from a previous test run (same image
	// tag) is still running, it gets replaced with a fresh pod that runs the current image.
	By("restarting the controller-manager to ensure the current image is running")
	cmd = exec.Command("kubectl", "rollout", "restart", "deployment/sql-on-k8s-operator-controller-manager",
		"-n", "sql-on-k8s-operator-system")
	_, _ = utils.Run(cmd) // best-effort: may fail if deployment doesn't exist yet

	By("waiting for controller-manager to be ready")
	Eventually(func(g Gomega) {
		cmd := exec.Command("kubectl", "get", "pods",
			"-l", "control-plane=controller-manager",
			"-o", "jsonpath={.items[0].status.containerStatuses[0].ready}",
			"-n", "sql-on-k8s-operator-system")
		out, err := utils.Run(cmd)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(out).To(Equal("true"))
	}, 3*time.Minute, 5*time.Second).Should(Succeed(), "controller-manager pod never became Ready")
}

// teardownOperator undeploys the controller-manager and uninstalls CRDs.
func teardownOperator() {
	By("undeploying the controller-manager")
	cmd := exec.Command("make", "undeploy")
	_, _ = utils.Run(cmd)

	By("uninstalling CRDs")
	cmd = exec.Command("make", "uninstall")
	_, _ = utils.Run(cmd)

	By("removing manager namespace")
	cmd = exec.Command("kubectl", "delete", "ns", "sql-on-k8s-operator-system", "--ignore-not-found=true")
	_, _ = utils.Run(cmd)
}

// setupAG creates the AG secret, bootstraps a 2-replica AG and then adds the third replica.
// Called once in BeforeSuite so all AG specs share the same running AG.
func setupAG() {
	By("ensuring the AG secret exists")
	_ = exec.Command("kubectl", "create", "secret", "generic", agSecretName,
		"--from-literal=SA_PASSWORD="+sqlPassword,
		"-n", agNamespace).Run()

	// An AG left over from an interrupted run already has all replicas, and removing one is rejected.
	if exec.Command("kubectl", "get", "sqlag", "mssql-ag", "-n", agNamespace).Run() != nil {
		By("bootstrapping a 2-replica AG (up to 20 minutes)")
		applyYAML(ag2ReplicaCRYAML)
		waitForAGBootstrap("mssql-ag", 20*time.Minute)
	}

	By("adding the third replica")
	applyYAML(agCRYAML)
	waitForAGBootstrap("mssql-ag", 20*time.Minute)

	// After the HADR transport is established (initializationComplete=true), SQL Server
	// on each secondary continues internal initialization that can block client logins
	// for several minutes.  Wait here so that individual tests do not race against that
	// initialization window.
	By("waiting for all replica pods to accept SQL connections")
	waitForAllReplicasSQLReady([]string{"mssql-ag-0", "mssql-ag-1", "mssql-ag-2"}, 10*time.Minute)

	// Wait until all secondaries report CONNECTED from the primary's perspective.
	// synchronization_health_desc is NOT_HEALTHY for an empty AG (nothing to synchronize),
	// so connected_state_desc = CONNECTED is the right readiness signal here — the same
	// signal the controller uses to set initializationComplete=true.
	By("waiting for all secondaries to be CONNECTED from the primary's perspective")
	waitForReplicasConnected("mssql-ag-0", "AG1", 2, 5*time.Minute)
}

// teardownAG deletes the AG CR and its PVCs.
func teardownAG() {
	By("deleting the AG CR")
	_ = exec.Command("kubectl", "delete", "sqlag", "mssql-ag",
		"-n", agNamespace, "--ignore-not-found=true").Run()
	By("deleting AG PVCs")
	_ = exec.Command("kubectl", "delete", "pvc", "-l", "app=mssql-ag",
		"-n", agNamespace).Run()
}

// setupCertManager installs CertManager if needed for webhook tests.
// Skips installation if CERT_MANAGER_INSTALL_SKIP=true or if already present.
func setupCertManager() {
	if os.Getenv("CERT_MANAGER_INSTALL_SKIP") == "true" {
		_, _ = fmt.Fprintf(GinkgoWriter, "Skipping CertManager installation (CERT_MANAGER_INSTALL_SKIP=true)\n")
		return
	}

	By("checking if CertManager is already installed")
	if utils.IsCertManagerCRDsInstalled() {
		_, _ = fmt.Fprintf(GinkgoWriter, "CertManager is already installed. Skipping installation.\n")
		return
	}

	// Mark for cleanup before installation to handle interruptions and partial installs.
	shouldCleanupCertManager = true

	By("installing CertManager")
	Expect(utils.InstallCertManager()).To(Succeed(), "Failed to install CertManager")
}

// teardownCertManager uninstalls CertManager if it was installed by setupCertManager.
// This ensures we only remove what we installed.
func teardownCertManager() {
	if !shouldCleanupCertManager {
		_, _ = fmt.Fprintf(GinkgoWriter, "Skipping CertManager cleanup (not installed by this suite)\n")
		return
	}

	By("uninstalling CertManager")
	utils.UninstallCertManager()
}
