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

package v1alpha1

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
)

var _ = Describe("SQLServerAvailabilityGroup Webhook", func() {
	var (
		obj       *sqlv1alpha1.SQLServerAvailabilityGroup
		oldObj    *sqlv1alpha1.SQLServerAvailabilityGroup
		validator SQLServerAvailabilityGroupCustomValidator
		ctx       context.Context
	)

	BeforeEach(func() {
		ctx = context.Background()
		validator = SQLServerAvailabilityGroupCustomValidator{Client: k8sClient}
		obj = &sqlv1alpha1.SQLServerAvailabilityGroup{
			Spec: sqlv1alpha1.SQLServerAvailabilityGroupSpec{
				AGName:      "AG1",
				Image:       "mcr.microsoft.com/mssql/server:2022-latest",
				Edition:     "Developer",
				ClusterType: sqlv1alpha1.AGClusterTypeExternal,
				SAPasswordSecretRef: corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "sa"},
					Key:                  "SA_PASSWORD",
				},
				Replicas: []sqlv1alpha1.AGReplicaSpec{
					{Name: "r0"}, {Name: "r1"}, {Name: "r2"},
				},
				Storage: sqlv1alpha1.SQLServerStorageSpec{
					DataVolumeSize: resource.MustParse("10Gi"),
				},
			},
		}
		oldObj = obj.DeepCopy()
	})

	Context("ValidateCreate", func() {
		It("accepts a valid AG", func() {
			_, err := validator.ValidateCreate(ctx, obj)
			Expect(err).NotTo(HaveOccurred())
		})
		It("rejects invalid agName", func() {
			obj.Spec.AGName = "1-bad-name"
			_, err := validator.ValidateCreate(ctx, obj)
			Expect(err).To(HaveOccurred())
		})
		It("rejects empty replicas", func() {
			obj.Spec.Replicas = nil
			_, err := validator.ValidateCreate(ctx, obj)
			Expect(err).To(HaveOccurred())
		})
		It("rejects low failover threshold", func() {
			obj.Spec.AutomaticFailover = &sqlv1alpha1.AutomaticFailoverSpec{
				Enabled:                  true,
				FailoverThresholdSeconds: 5,
			}
			_, err := validator.ValidateCreate(ctx, obj)
			Expect(err).To(HaveOccurred())
		})
		It("accepts requiredSynchronizedSecondariesToCommit up to sync replicas - 1", func() {
			n := int32(2) // 3 sync replicas (default mode) -> max 2
			obj.Spec.RequiredSynchronizedSecondariesToCommit = &n
			_, err := validator.ValidateCreate(ctx, obj)
			Expect(err).NotTo(HaveOccurred())
		})
		It("rejects requiredSynchronizedSecondariesToCommit exceeding sync replicas - 1", func() {
			n := int32(3)
			obj.Spec.RequiredSynchronizedSecondariesToCommit = &n
			_, err := validator.ValidateCreate(ctx, obj)
			Expect(err).To(HaveOccurred())
		})
		It("accepts custom environment variables but not operator-managed ones", func() {
			obj.Spec.Timezone = "Europe/Berlin"
			obj.Spec.AdditionalEnvVars = []corev1.EnvVar{{Name: "MSSQL_LCID", Value: "1031"}}
			_, err := validator.ValidateCreate(ctx, obj)
			Expect(err).NotTo(HaveOccurred())
			obj.Spec.AdditionalEnvVars[0].Name = "MSSQL_SA_PASSWORD"
			_, err = validator.ValidateCreate(ctx, obj)
			Expect(err).To(MatchError(ContainSubstring("managed by the operator")))
		})
		It("does not count asynchronous replicas toward requiredSynchronizedSecondariesToCommit", func() {
			obj.Spec.Replicas[2].AvailabilityMode = sqlv1alpha1.AsynchronousCommit
			n := int32(2) // only 2 sync replicas -> max 1
			obj.Spec.RequiredSynchronizedSecondariesToCommit = &n
			_, err := validator.ValidateCreate(ctx, obj)
			Expect(err).To(HaveOccurred())
			n = 1
			_, err = validator.ValidateCreate(ctx, obj)
			Expect(err).NotTo(HaveOccurred())
		})
	})

	Context("ValidateUpdate", func() {
		It("rejects agName change", func() {
			obj.Spec.AGName = "AG2"
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
		})
		It("rejects clusterType change", func() {
			obj.Spec.ClusterType = sqlv1alpha1.AGClusterTypeNone
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
		})
		It("rejects replica removal", func() {
			obj.Spec.Replicas = obj.Spec.Replicas[:2]
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
		})
		It("accepts new replicas only at the end", func() {
			obj.Spec.Replicas = append(obj.Spec.Replicas, sqlv1alpha1.AGReplicaSpec{Name: "r3"})
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
			obj.Spec.Replicas[0], obj.Spec.Replicas[3] = obj.Spec.Replicas[3], obj.Spec.Replicas[0]
			_, err = validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(MatchError(ContainSubstring("must keep its position")))
		})
		It("rejects endpointPort change", func() {
			obj.Spec.EndpointPort = 5023
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
		})
		It("rejects dataVolumeSize decrease", func() {
			obj.Spec.Storage.DataVolumeSize = resource.MustParse("5Gi")
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
		})
		It("accepts dataVolumeSize increase when the StorageClass allows expansion", func() {
			allow := true
			sc := &storagev1.StorageClass{
				ObjectMeta:           metav1.ObjectMeta{Name: "ag-expandable-sc"},
				Provisioner:          "example.com/fake",
				AllowVolumeExpansion: &allow,
			}
			Expect(k8sClient.Create(ctx, sc)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, sc) })

			oldObj.Spec.Storage.StorageClassName = &sc.Name
			obj.Spec.Storage.StorageClassName = &sc.Name
			obj.Spec.Storage.DataVolumeSize = resource.MustParse("20Gi")
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
		})
		It("rejects dataVolumeSize increase when the StorageClass does not allow expansion", func() {
			sc := &storagev1.StorageClass{
				ObjectMeta:  metav1.ObjectMeta{Name: "ag-fixed-sc"},
				Provisioner: "example.com/fake",
			}
			Expect(k8sClient.Create(ctx, sc)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, sc) })

			oldObj.Spec.Storage.StorageClassName = &sc.Name
			obj.Spec.Storage.StorageClassName = &sc.Name
			obj.Spec.Storage.DataVolumeSize = resource.MustParse("20Gi")
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
		})
		It("accepts identical update", func() {
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
		})
	})
})
