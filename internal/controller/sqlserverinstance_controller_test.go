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
	"context"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
)

// ── buildMSSQLConf unit tests (pure function, no envtest needed) ─────────────

var _ = Describe("buildMSSQLConf", func() {
	It("produces no duplicate sections when user supplies sqlagent key", func() {
		conf := map[string]string{
			"memory.memorylimitmb": "2048",
			"sqlagent.enabled":     "false",
		}
		out := buildMSSQLConf(conf)
		// Count occurrences of "[sqlagent]" — must be exactly 1
		Expect(strings.Count(out, "[sqlagent]")).To(Equal(1),
			"mssql.conf must not have duplicate [sqlagent] sections")
	})

	It("groups keys correctly under their sections", func() {
		conf := map[string]string{
			"memory.memorylimitmb": "4096",
			"network.tlsprotocols": "1.2",
		}
		out := buildMSSQLConf(conf)
		Expect(out).To(ContainSubstring("[memory]"))
		Expect(out).To(ContainSubstring("memorylimitmb = 4096"))
		Expect(out).To(ContainSubstring("[network]"))
		Expect(out).To(ContainSubstring("tlsprotocols = 1.2"))
	})

	It("handles top-level keys without a dot separator", func() {
		conf := map[string]string{"somekey": "somevalue"}
		out := buildMSSQLConf(conf)
		Expect(out).To(ContainSubstring("somekey = somevalue"))
		Expect(out).NotTo(ContainSubstring("[somekey]"))
	})

	It("returns a loadable file for empty config", func() {
		Expect(buildMSSQLConf(nil)).To(Equal("[network]\n"))
		Expect(buildMSSQLConf(map[string]string{})).To(Equal("[network]\n"))
	})
})

// ── SQLServerInstance controller integration tests (envtest) ─────────────────

var _ = Describe("SQLServerInstance Controller", func() {
	const (
		instanceName = "test-sqli"
		namespace    = "default"
		timeout      = 30 * time.Second
		interval     = 500 * time.Millisecond
	)

	ctx := context.Background()
	nn := types.NamespacedName{Name: instanceName, Namespace: namespace}

	var instance *sqlv1alpha1.SQLServerInstance
	var reconciler *SQLServerInstanceReconciler

	BeforeEach(func() {
		// Create the SA password Secret that the reconciler now requires up-front.
		saSecret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "mssql-test-secret", Namespace: namespace},
			Data:       map[string][]byte{"SA_PASSWORD": []byte("P@ssw0rd!")},
		}
		Expect(k8sClient.Create(ctx, saSecret)).To(Succeed())

		instance = &sqlv1alpha1.SQLServerInstance{
			ObjectMeta: metav1.ObjectMeta{Name: instanceName, Namespace: namespace},
			Spec: sqlv1alpha1.SQLServerInstanceSpec{
				Image:   "mcr.microsoft.com/mssql/server:2022-latest",
				Edition: "Developer",
				SAPasswordSecretRef: corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "mssql-test-secret"},
					Key:                  "SA_PASSWORD",
				},
				Storage: sqlv1alpha1.SQLServerStorageSpec{
					DataVolumeSize: resource.MustParse("1Gi"),
				},
				MSSQLConf: map[string]string{
					"memory.memorylimitmb": "512",
				},
				Port: 1433,
			},
		}
		Expect(k8sClient.Create(ctx, instance)).To(Succeed())

		reconciler = &SQLServerInstanceReconciler{
			Client: k8sClient,
			Scheme: k8sClient.Scheme(),
		}
	})

	AfterEach(func() {
		// Clean up instance (ignore not-found in case test deleted it)
		si := &sqlv1alpha1.SQLServerInstance{}
		if err := k8sClient.Get(ctx, nn, si); err == nil {
			_ = k8sClient.Delete(ctx, si)
		}
		// Clean up dependent resources
		_ = k8sClient.Delete(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
			Name: instanceName + "-mssql-conf", Namespace: namespace}})
		_ = k8sClient.Delete(ctx, &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{
			Name: instanceName, Namespace: namespace}})
		_ = k8sClient.Delete(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{
			Name: instanceName, Namespace: namespace}})
		_ = k8sClient.Delete(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{
			Name: instanceName + "-headless", Namespace: namespace}})
		_ = k8sClient.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
			Name: "mssql-test-secret", Namespace: namespace}})
	})

	It("reconciles without error", func() {
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
		Expect(err).NotTo(HaveOccurred())
	})

	It("creates the mssql.conf ConfigMap with correct INI content", func() {
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
		Expect(err).NotTo(HaveOccurred())

		cm := &corev1.ConfigMap{}
		Eventually(func() error {
			return k8sClient.Get(ctx, types.NamespacedName{
				Name: instanceName + "-mssql-conf", Namespace: namespace}, cm)
		}, timeout, interval).Should(Succeed())

		conf := cm.Data["mssql.conf"]
		Expect(conf).To(ContainSubstring("[memory]"))
		Expect(conf).To(ContainSubstring("memorylimitmb = 512"))
		// Must NOT have duplicate sections
		Expect(strings.Count(conf, "[memory]")).To(Equal(1))
	})

	It("creates a StatefulSet with correct image and port", func() {
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
		Expect(err).NotTo(HaveOccurred())

		sts := &appsv1.StatefulSet{}
		Eventually(func() error {
			return k8sClient.Get(ctx, nn, sts)
		}, timeout, interval).Should(Succeed())

		Expect(sts.Spec.Template.Spec.Containers).To(HaveLen(1))
		c := sts.Spec.Template.Spec.Containers[0]
		Expect(c.Image).To(Equal("mcr.microsoft.com/mssql/server:2022-latest"))
		Expect(c.Ports).To(ContainElement(
			HaveField("ContainerPort", BeEquivalentTo(1433))))
	})

	It("creates a StatefulSet with liveness and readiness probes", func() {
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
		Expect(err).NotTo(HaveOccurred())

		sts := &appsv1.StatefulSet{}
		Eventually(func() error {
			return k8sClient.Get(ctx, nn, sts)
		}, timeout, interval).Should(Succeed())

		c := sts.Spec.Template.Spec.Containers[0]
		Expect(c.LivenessProbe).NotTo(BeNil())
		Expect(c.ReadinessProbe).NotTo(BeNil())
		Expect(c.LivenessProbe.Exec).NotTo(BeNil())
		Expect(c.ReadinessProbe.Exec).NotTo(BeNil())
	})

	It("replaces outdated probes on an existing StatefulSet", func() {
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
		Expect(err).NotTo(HaveOccurred())

		sts := &appsv1.StatefulSet{}
		Expect(k8sClient.Get(ctx, nn, sts)).To(Succeed())
		old := []string{"/bin/bash", "-c", "true"}
		sts.Spec.Template.Spec.Containers[0].LivenessProbe.Exec.Command = old
		sts.Spec.Template.Spec.Containers[0].ReadinessProbe.Exec.Command = old
		Expect(k8sClient.Update(ctx, sts)).To(Succeed())

		_, err = reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
		Expect(err).NotTo(HaveOccurred())
		Expect(k8sClient.Get(ctx, nn, sts)).To(Succeed())
		c := sts.Spec.Template.Spec.Containers[0]
		Expect(c.LivenessProbe.Exec.Command).To(ContainElement(instanceProbeScript))
		Expect(c.ReadinessProbe.Exec.Command).To(ContainElement(instanceProbeScript))
	})

	It("reports Upgrading until the StatefulSet has replaced the pod", func() {
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
		Expect(err).NotTo(HaveOccurred())
		sts := &appsv1.StatefulSet{}
		Expect(k8sClient.Get(ctx, nn, sts)).To(Succeed())

		phaseAt := func(current, update string) string {
			sts.Status.Replicas, sts.Status.ReadyReplicas = 1, 1
			sts.Status.CurrentRevision, sts.Status.UpdateRevision = current, update
			Expect(k8sClient.Status().Update(ctx, sts)).To(Succeed())
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
			Expect(err).NotTo(HaveOccurred())
			instance := &sqlv1alpha1.SQLServerInstance{}
			Expect(k8sClient.Get(ctx, nn, instance)).To(Succeed())
			Expect(k8sClient.Get(ctx, nn, sts)).To(Succeed())
			return instance.Status.Phase
		}
		Expect(phaseAt("rev-1", "rev-2")).To(Equal(sqlv1alpha1.PhaseUpgrading))
		Expect(phaseAt("rev-2", "rev-2")).To(Equal(sqlv1alpha1.PhaseRunning))
	})

	It("creates a StatefulSet with a PVC template for mssql-data", func() {
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
		Expect(err).NotTo(HaveOccurred())

		sts := &appsv1.StatefulSet{}
		Eventually(func() error {
			return k8sClient.Get(ctx, nn, sts)
		}, timeout, interval).Should(Succeed())

		Expect(sts.Spec.VolumeClaimTemplates).To(HaveLen(1))
		Expect(sts.Spec.VolumeClaimTemplates[0].Name).To(Equal("mssql-data"))
	})

	It("creates both the headless and ClusterIP services", func() {
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
		Expect(err).NotTo(HaveOccurred())

		headless := &corev1.Service{}
		Eventually(func() error {
			return k8sClient.Get(ctx, types.NamespacedName{
				Name: instanceName + "-headless", Namespace: namespace}, headless)
		}, timeout, interval).Should(Succeed())
		Expect(headless.Spec.ClusterIP).To(Equal("None"))

		clusterSvc := &corev1.Service{}
		Eventually(func() error {
			return k8sClient.Get(ctx, nn, clusterSvc)
		}, timeout, interval).Should(Succeed())
		Expect(clusterSvc.Spec.Type).To(Equal(corev1.ServiceTypeClusterIP))
	})

	It("sets SA_PASSWORD from the secret reference", func() {
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
		Expect(err).NotTo(HaveOccurred())

		sts := &appsv1.StatefulSet{}
		Eventually(func() error {
			return k8sClient.Get(ctx, nn, sts)
		}, timeout, interval).Should(Succeed())

		c := sts.Spec.Template.Spec.Containers[0]
		var saEnv *corev1.EnvVar
		for i := range c.Env {
			if c.Env[i].Name == "SA_PASSWORD" {
				saEnv = &c.Env[i]
				break
			}
		}
		Expect(saEnv).NotTo(BeNil())
		Expect(saEnv.ValueFrom).NotTo(BeNil())
		Expect(saEnv.ValueFrom.SecretKeyRef.Name).To(Equal("mssql-test-secret"))
		Expect(saEnv.ValueFrom.SecretKeyRef.Key).To(Equal("SA_PASSWORD"))
	})

	It("sets the ACCEPT_EULA and MSSQL_PID env vars", func() {
		_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
		Expect(err).NotTo(HaveOccurred())

		sts := &appsv1.StatefulSet{}
		Eventually(func() error {
			return k8sClient.Get(ctx, nn, sts)
		}, timeout, interval).Should(Succeed())

		envMap := map[string]string{}
		for _, e := range sts.Spec.Template.Spec.Containers[0].Env {
			if e.Value != "" {
				envMap[e.Name] = e.Value
			}
		}
		Expect(envMap["ACCEPT_EULA"]).To(Equal("Y"))
		Expect(envMap["MSSQL_PID"]).To(Equal("Developer"))
	})

	It("is idempotent: reconciling twice does not error", func() {
		for i := range 2 {
			_, err := reconciler.Reconcile(ctx, reconcile.Request{NamespacedName: nn})
			Expect(err).NotTo(HaveOccurred(), "reconcile %d should not error", i+1)
		}
	})
})
