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

var _ = Describe("SQLServerInstance Webhook", func() {
	var (
		obj       *sqlv1alpha1.SQLServerInstance
		oldObj    *sqlv1alpha1.SQLServerInstance
		validator SQLServerInstanceCustomValidator
		ctx       context.Context
	)

	BeforeEach(func() {
		ctx = context.Background()
		validator = SQLServerInstanceCustomValidator{Client: k8sClient}
		obj = &sqlv1alpha1.SQLServerInstance{
			Spec: sqlv1alpha1.SQLServerInstanceSpec{
				Image:   "mcr.microsoft.com/mssql/server:2022-latest",
				Edition: "Developer",
				SAPasswordSecretRef: corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: "sa"},
					Key:                  "SA_PASSWORD",
				},
				Storage: sqlv1alpha1.SQLServerStorageSpec{
					DataVolumeSize: resource.MustParse("10Gi"),
				},
				Port: 1433,
			},
		}
		oldObj = obj.DeepCopy()
	})

	Context("ValidateCreate", func() {
		It("accepts a valid instance", func() {
			_, err := validator.ValidateCreate(ctx, obj)
			Expect(err).NotTo(HaveOccurred())
		})
		It("rejects missing saPasswordSecretRef.name", func() {
			obj.Spec.SAPasswordSecretRef.Name = ""
			_, err := validator.ValidateCreate(ctx, obj)
			Expect(err).To(HaveOccurred())
		})
		It("rejects out-of-range port", func() {
			obj.Spec.Port = 70000
			_, err := validator.ValidateCreate(ctx, obj)
			Expect(err).To(HaveOccurred())
		})
	})

	Context("ValidateUpdate", func() {
		It("rejects edition change", func() {
			obj.Spec.Edition = "Standard"
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
		})
		It("rejects dataVolumeSize change when no StorageClass can be resolved", func() {
			obj.Spec.Storage.DataVolumeSize = resource.MustParse("20Gi")
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
		})
		It("accepts dataVolumeSize increase when the StorageClass allows expansion", func() {
			allow := true
			sc := &storagev1.StorageClass{
				ObjectMeta:           metav1.ObjectMeta{Name: "expandable-sc"},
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
				ObjectMeta:  metav1.ObjectMeta{Name: "fixed-sc"},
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
		It("rejects dataVolumeSize decrease even when the StorageClass allows expansion", func() {
			allow := true
			sc := &storagev1.StorageClass{
				ObjectMeta:           metav1.ObjectMeta{Name: "expandable-sc-2"},
				Provisioner:          "example.com/fake",
				AllowVolumeExpansion: &allow,
			}
			Expect(k8sClient.Create(ctx, sc)).To(Succeed())
			DeferCleanup(func() { _ = k8sClient.Delete(ctx, sc) })

			oldObj.Spec.Storage.StorageClassName = &sc.Name
			obj.Spec.Storage.StorageClassName = &sc.Name
			obj.Spec.Storage.DataVolumeSize = resource.MustParse("5Gi")
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
		})
		It("rejects storageClassName change", func() {
			sc := "fast-ssd"
			obj.Spec.Storage.StorageClassName = &sc
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).To(HaveOccurred())
		})
		It("accepts identical update", func() {
			_, err := validator.ValidateUpdate(ctx, oldObj, obj)
			Expect(err).NotTo(HaveOccurred())
		})
	})
})
