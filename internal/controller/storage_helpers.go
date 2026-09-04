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

package controller

import (
	"context"
	"fmt"

	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// +kubebuilder:rbac:groups=storage.k8s.io,resources=storageclasses,verbs=get;list;watch

// storageClassAllowsExpansion reports whether the named StorageClass (or the cluster's
// default StorageClass when name is nil/empty) has allowVolumeExpansion: true. This
// mirrors the webhook's admission-time check so a PVC size increase applied while the
// validating webhook is disabled (see README) still gets a clear status signal instead
// of a silent CSI-driver rejection.
func storageClassAllowsExpansion(ctx context.Context, c client.Client, name *string) (allowed bool, reason string, err error) {
	scName := ""
	if name != nil {
		scName = *name
	}
	if scName == "" {
		var list storagev1.StorageClassList
		if err := c.List(ctx, &list); err != nil {
			return false, "", err
		}
		for _, sc := range list.Items {
			if sc.Annotations["storageclass.kubernetes.io/is-default-class"] == "true" {
				scName = sc.Name
				break
			}
		}
		if scName == "" {
			return false, "no storageClassName set and no default StorageClass found", nil
		}
	}
	var sc storagev1.StorageClass
	if getErr := c.Get(ctx, client.ObjectKey{Name: scName}, &sc); getErr != nil {
		if errors.IsNotFound(getErr) {
			return false, fmt.Sprintf("StorageClass %q not found", scName), nil
		}
		return false, "", getErr
	}
	if sc.AllowVolumeExpansion == nil || !*sc.AllowVolumeExpansion {
		return false, fmt.Sprintf("StorageClass %q does not have allowVolumeExpansion: true", scName), nil
	}
	return true, "", nil
}
