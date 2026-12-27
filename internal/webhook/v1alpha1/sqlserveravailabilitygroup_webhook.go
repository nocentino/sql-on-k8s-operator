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
	"regexp"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
)

var sqlserveravailabilitygrouplog = logf.Log.WithName("sqlserveravailabilitygroup-resource")

// agNameRegex matches valid SQL identifiers for the Availability Group name.
// The CRD schema enforces this pattern at the OpenAPI level; we re-check here
// for defense in depth and to short-circuit before reconciliation.
var agNameRegex = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// SetupSQLServerAvailabilityGroupWebhookWithManager registers the validating
// webhook for SQLServerAvailabilityGroup. This guards against silent drift of
// fields the reconciler cannot safely change on a live AG (e.g., agName,
// clusterType, removing replicas).
func SetupSQLServerAvailabilityGroupWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &sqlv1alpha1.SQLServerAvailabilityGroup{}).
		WithValidator(&SQLServerAvailabilityGroupCustomValidator{Client: mgr.GetClient()}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-sql-mssql-microsoft-com-v1alpha1-sqlserveravailabilitygroup,mutating=false,failurePolicy=fail,sideEffects=None,groups=sql.mssql.microsoft.com,resources=sqlserveravailabilitygroups,verbs=create;update,versions=v1alpha1,name=vsqlserveravailabilitygroup-v1alpha1.kb.io,admissionReviewVersions=v1

// SQLServerAvailabilityGroupCustomValidator enforces admission-time invariants
// for the SQLServerAvailabilityGroup CRD.
type SQLServerAvailabilityGroupCustomValidator struct {
	Client client.Client
}

var sqlAGGK = schema.GroupKind{Group: "sql.mssql.microsoft.com", Kind: "SQLServerAvailabilityGroup"}

// ValidateCreate runs cross-field checks not expressible in the CRD schema.
func (v *SQLServerAvailabilityGroupCustomValidator) ValidateCreate(_ context.Context, obj *sqlv1alpha1.SQLServerAvailabilityGroup) (admission.Warnings, error) {
	sqlserveravailabilitygrouplog.Info("Validate create", "name", obj.GetName())
	errs := validateAGSpec(obj)
	if len(errs) == 0 {
		return nil, nil
	}
	return nil, apierrors.NewInvalid(sqlAGGK, obj.Name, errs)
}

// ValidateUpdate rejects mutations that the reconciler cannot safely apply to
// a running AG: renaming the AG, switching cluster types, changing storage
// topology, or removing replicas (which requires explicit scale-down handling).
// dataVolumeSize may increase when the bound StorageClass supports online
// expansion; decreases are always rejected.
func (v *SQLServerAvailabilityGroupCustomValidator) ValidateUpdate(ctx context.Context, oldObj, newObj *sqlv1alpha1.SQLServerAvailabilityGroup) (admission.Warnings, error) {
	sqlserveravailabilitygrouplog.Info("Validate update", "name", newObj.GetName())
	errs := validateAGSpec(newObj)

	oldS := oldObj.Spec
	newS := newObj.Spec
	if oldS.AGName != newS.AGName {
		errs = append(errs, field.Forbidden(field.NewPath("spec", "agName"),
			"agName is immutable after creation"))
	}
	if oldS.ClusterType != newS.ClusterType {
		errs = append(errs, field.Forbidden(field.NewPath("spec", "clusterType"),
			"clusterType is immutable after creation; switching NONE↔EXTERNAL on a live AG is unsupported"))
	}
	if oldS.Edition != newS.Edition {
		errs = append(errs, field.Forbidden(field.NewPath("spec", "edition"),
			"edition is immutable after creation"))
	}
	if !storageClassEqual(oldS.Storage.StorageClassName, newS.Storage.StorageClassName) {
		errs = append(errs, field.Forbidden(field.NewPath("spec", "storage", "storageClassName"),
			"storageClassName is immutable after creation"))
	}
	if fErr := validateDataVolumeSizeChange(ctx, v.Client, newS.Storage.StorageClassName,
		oldS.Storage.DataVolumeSize, newS.Storage.DataVolumeSize, field.NewPath("spec", "storage", "dataVolumeSize")); fErr != nil {
		errs = append(errs, fErr)
	}
	if !accessModesEqual(oldS.Storage.AccessModes, newS.Storage.AccessModes) {
		errs = append(errs, field.Forbidden(field.NewPath("spec", "storage", "accessModes"),
			"accessModes is immutable after creation"))
	}
	if oldS.EndpointPort != newS.EndpointPort {
		errs = append(errs, field.Forbidden(field.NewPath("spec", "endpointPort"),
			"endpointPort is immutable after creation"))
	}
	// Replica removal needs explicit scale-down handling (drop from AG, remove
	// endpoint grants, optionally delete PVC). Reject via webhook so users do
	// not silently lose a replica the reconciler would leave orphaned.
	newNames := make(map[string]struct{}, len(newS.Replicas))
	for _, r := range newS.Replicas {
		newNames[r.Name] = struct{}{}
	}
	for i, r := range oldS.Replicas {
		if _, ok := newNames[r.Name]; !ok {
			errs = append(errs, field.Forbidden(field.NewPath("spec", "replicas"),
				"removing replicas is not supported; replica "+r.Name+" must be left in place"))
		} else if i >= len(newS.Replicas) || newS.Replicas[i].Name != r.Name {
			// Settings belong to pods by position, so a new order would swap them between pods.
			errs = append(errs, field.Forbidden(field.NewPath("spec", "replicas"),
				"replica "+r.Name+" must keep its position; add new replicas at the end"))
		}
	}
	if len(errs) == 0 {
		return nil, nil
	}
	return nil, apierrors.NewInvalid(sqlAGGK, newObj.Name, errs)
}

// ValidateDelete is a no-op; controller finalizers handle cleanup.
func (v *SQLServerAvailabilityGroupCustomValidator) ValidateDelete(_ context.Context, _ *sqlv1alpha1.SQLServerAvailabilityGroup) (admission.Warnings, error) {
	return nil, nil
}

func validateAGSpec(obj *sqlv1alpha1.SQLServerAvailabilityGroup) field.ErrorList {
	var errs field.ErrorList
	if !agNameRegex.MatchString(obj.Spec.AGName) {
		errs = append(errs, field.Invalid(field.NewPath("spec", "agName"), obj.Spec.AGName,
			"agName must match ^[A-Za-z_][A-Za-z0-9_]*$"))
	}
	if len(obj.Spec.Replicas) < 1 {
		errs = append(errs, field.Required(field.NewPath("spec", "replicas"),
			"at least one replica is required"))
	}
	if obj.Spec.AutomaticFailover != nil && obj.Spec.AutomaticFailover.FailoverThresholdSeconds != 0 &&
		obj.Spec.AutomaticFailover.FailoverThresholdSeconds < 10 {
		errs = append(errs, field.Invalid(
			field.NewPath("spec", "automaticFailover", "failoverThresholdSeconds"),
			obj.Spec.AutomaticFailover.FailoverThresholdSeconds,
			"failoverThresholdSeconds must be >= 10 to avoid spurious failovers"))
	}
	for i, r := range obj.Spec.Replicas {
		if r.Name == "" {
			errs = append(errs, field.Required(
				field.NewPath("spec", "replicas").Index(i).Child("name"),
				"replica name is required"))
		}
	}
	if n := obj.Spec.RequiredSynchronizedSecondariesToCommit; n != nil {
		syncReplicas := 0
		for _, r := range obj.Spec.Replicas {
			if r.AvailabilityMode == "" || r.AvailabilityMode == sqlv1alpha1.SynchronousCommit {
				syncReplicas++
			}
		}
		// Any synchronous replica can be primary, so at most syncReplicas-1 can ack.
		maxN := max(int32(syncReplicas-1), 0)
		if *n < 0 || *n > maxN {
			errs = append(errs, field.Invalid(
				field.NewPath("spec", "requiredSynchronizedSecondariesToCommit"), *n,
				fmt.Sprintf("must be between 0 and %d (number of SynchronousCommit replicas - 1)", maxN)))
		}
	}
	if obj.Spec.Listener != nil && obj.Spec.Listener.Port != 0 &&
		(obj.Spec.Listener.Port < 1 || obj.Spec.Listener.Port > 65535) {
		errs = append(errs, field.Invalid(
			field.NewPath("spec", "listener", "port"), obj.Spec.Listener.Port,
			"port must be in range 1-65535"))
	}
	for i, e := range obj.Spec.AdditionalEnvVars {
		if slices.Contains(sqlv1alpha1.AGManagedEnvVars, e.Name) {
			errs = append(errs, field.Forbidden(
				field.NewPath("spec", "additionalEnvVars").Index(i).Child("name"),
				e.Name+" is managed by the operator"))
		}
	}
	if obj.Spec.SAPasswordSecretRef.Name == "" {
		errs = append(errs, field.Required(field.NewPath("spec", "saPasswordSecretRef", "name"),
			"saPasswordSecretRef.name is required"))
	}
	if obj.Spec.SAPasswordSecretRef.Key == "" {
		errs = append(errs, field.Required(field.NewPath("spec", "saPasswordSecretRef", "key"),
			"saPasswordSecretRef.key is required"))
	}
	return errs
}
