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
