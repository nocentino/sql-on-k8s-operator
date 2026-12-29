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
	"fmt"
	"strconv"
	"strings"

	storagev1 "k8s.io/api/storage/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// isDataPVCFor requires a numeric suffix so "mssql" does not claim the PVCs of "mssql-ag".
func isDataPVCFor(pvcName, crName string) bool {
	ordinal, ok := strings.CutPrefix(pvcName, "mssql-data-"+crName+"-")
	if !ok {
		return false
	}
	_, err := strconv.ParseUint(ordinal, 10, 31)
	return err == nil
}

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
