/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	"context"
	"fmt"

	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// +kubebuilder:rbac:groups=storage.k8s.io,resources=storageclasses,verbs=get;list;watch

// validateDataVolumeSizeChange allows spec.storage.dataVolumeSize to increase, gated on
// the bound StorageClass supporting expansion; decreases are always rejected because
// Kubernetes cannot shrink a PVC.
func validateDataVolumeSizeChange(ctx context.Context, cl client.Client, storageClassName *string, oldSize, newSize resource.Quantity, fldPath *field.Path) *field.Error {
	switch newSize.Cmp(oldSize) {
	case 0:
		return nil
	case -1:
		return field.Forbidden(fldPath, "dataVolumeSize cannot be decreased; Kubernetes does not support shrinking a PVC")
	}

	scName := storageClassName
	if scName == nil || *scName == "" {
		def, err := defaultStorageClassName(ctx, cl)
		if err != nil {
			return field.InternalError(fldPath, fmt.Errorf("could not determine default StorageClass: %w", err))
		}
		if def == "" {
			return field.Forbidden(fldPath, "dataVolumeSize increase requires a StorageClass with allowVolumeExpansion: true, but no storageClassName is set and no default StorageClass was found")
		}
		scName = &def
	}

	var sc storagev1.StorageClass
	if err := cl.Get(ctx, client.ObjectKey{Name: *scName}, &sc); err != nil {
		if apierrors.IsNotFound(err) {
			return field.Forbidden(fldPath, fmt.Sprintf("StorageClass %q not found; cannot verify volume expansion support", *scName))
		}
		return field.InternalError(fldPath, fmt.Errorf("could not get StorageClass %q: %w", *scName, err))
	}
	if sc.AllowVolumeExpansion == nil || !*sc.AllowVolumeExpansion {
		return field.Forbidden(fldPath, fmt.Sprintf("dataVolumeSize increase requires StorageClass %q to have allowVolumeExpansion: true", *scName))
	}
	return nil
}

// defaultStorageClassName returns the name of the cluster's default StorageClass
// (annotated storageclass.kubernetes.io/is-default-class=true), or "" if none is set.
func defaultStorageClassName(ctx context.Context, cl client.Client) (string, error) {
	var list storagev1.StorageClassList
	if err := cl.List(ctx, &list); err != nil {
		return "", err
	}
	for _, sc := range list.Items {
		if sc.Annotations["storageclass.kubernetes.io/is-default-class"] == "true" {
			return sc.Name, nil
		}
	}
	return "", nil
}
