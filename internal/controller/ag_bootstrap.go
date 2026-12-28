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
	"strings"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
	"github.com/anocentino/sql-on-k8s-operator/internal/sqlutil"
)

const (
	conditionBootstrapFailed = "BootstrapFailed"
	bootstrapPollInterval    = 10 * time.Second
	bootstrapTimeout         = 10 * time.Minute
)

type bootstrapAction int

const (
	bootstrapWait bootstrapAction = iota
	bootstrapCreate
	bootstrapAdopt
	bootstrapPromote
	bootstrapReset
)

type bootstrapPlan struct {
	Action  bootstrapAction
	Primary string
	Blocked string // set when waiting cannot resolve the problem on its own
}

// planBootstrap adopts an AG that survived on existing volumes instead of assuming pod-0 is the primary.
func planBootstrap(ag *sqlv1alpha1.SQLServerAvailabilityGroup, observations []replicaObservation) bootstrapPlan {
	exists, databases := false, 0
	for _, o := range observations {
		if !o.Reachable {
			return bootstrapPlan{Action: bootstrapWait}
		}
		exists = exists || o.Role != ""
		databases = max(databases, o.Databases)
	}
	if !exists {
		return bootstrapPlan{Action: bootstrapCreate, Primary: podNameForReplica(ag, 0)}
	}
	primary, ambiguous := resolvePrimary(observations)
	if primary != "" {
		return bootstrapPlan{Action: bootstrapAdopt, Primary: primary}
	}
	if !ambiguous && effectiveClusterType(ag.Spec.ClusterType) != agClusterTypeNone {
		target := chooseHeadlessTarget(ag, observations, "")
		// The previous primary is unknown, so any synchronous replica could have been it.
		for i := 0; target == "" && i < len(observations); i++ {
			if effectiveReplica(ag, i).AvailabilityMode == sqlv1alpha1.SynchronousCommit {
				target = chooseHeadlessTarget(ag, observations, observations[i].Pod)
			}
		}
		if target != "" {
			return bootstrapPlan{Action: bootstrapPromote, Primary: target}
		}
	}
	if databases == 0 {
		return bootstrapPlan{Action: bootstrapReset}
	}
	return bootstrapPlan{Action: bootstrapWait,
		Blocked: "The availability group already exists and has databases, but no replica can be promoted without risking data loss"}
}

// applyBootstrapPlan returns the primary, or "" when bootstrap has to be retried later.
func (r *SQLServerAvailabilityGroupReconciler) applyBootstrapPlan(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, exec *sqlutil.Executor,
	saPassword string, plan bootstrapPlan, replicas []sqlutil.AGReplicaInput, endpointPort int32,
) (string, error) {
	log := logf.FromContext(ctx)
	switch plan.Action {
	case bootstrapCreate:
		clusterType := effectiveClusterType(ag.Spec.ClusterType)
		log.Info("Creating Availability Group", "ag", ag.Spec.AGName, "clusterType", clusterType)
		if _, err := exec.ExecSQL(ctx, ag.Namespace, plan.Primary, containerName, saPassword,
			sqlutil.CreateAGSQL(ag.Spec.AGName, clusterType, replicas, endpointPort)); err != nil {
			return "", fmt.Errorf("could not create AG on primary: %w", err)
		}
		return plan.Primary, nil
	case bootstrapAdopt:
		return plan.Primary, nil
	case bootstrapPromote:
		log.Info("Availability Group already exists without a primary; promoting a replica", "pod", plan.Primary)
		if _, err := exec.ExecSQL(ctx, ag.Namespace, plan.Primary, containerName, saPassword,
			sqlutil.FailoverSQL(ag.Spec.AGName)); err != nil {
			return "", fmt.Errorf("could not promote %s: %w", plan.Primary, err)
		}
		return plan.Primary, nil
	case bootstrapReset:
		log.Info("Removing an incomplete Availability Group that has no databases", "ag", ag.Spec.AGName)
		r.dropAGOnAllReplicas(ctx, exec, ag, podNameForReplica(ag, 0), saPassword, len(ag.Spec.Replicas))
		return "", nil
	default:
		if plan.Blocked != "" {
			r.patchBootstrapFailed(ctx, ag, "UnsafeToPromote", plan.Blocked)
		}
		return "", nil
	}
}

type secondariesState int

const (
	secondariesPending secondariesState = iota
	secondariesConnected
	secondariesTimedOut
)

type bootstrapWaitState struct {
	since       time.Time
	consecutive int
}

func bootstrapWaitKey(ag *sqlv1alpha1.SQLServerAvailabilityGroup) string {
	return ag.Namespace + "/" + ag.Name + "/bootstrapWait"
}

// recordSecondariesPoll needs several good polls for NONE, where connections can drop shortly after CREATE.
func (r *SQLServerAvailabilityGroupReconciler) recordSecondariesPoll(
	ag *sqlv1alpha1.SQLServerAvailabilityGroup, allConnected bool, now time.Time,
) secondariesState {
	key := bootstrapWaitKey(ag)
	raw, _ := r.reseatFirstFailureTime.LoadOrStore(key, bootstrapWaitState{since: now})
	state, _ := raw.(bootstrapWaitState)

	required := 1
	if effectiveClusterType(ag.Spec.ClusterType) == agClusterTypeNone {
		required = 3
	}
	if allConnected {
		state.consecutive++
	} else {
		state.consecutive = 0
	}
	switch {
	case state.consecutive >= required:
		r.reseatFirstFailureTime.Delete(key)
		return secondariesConnected
	case !allConnected && now.Sub(state.since) >= bootstrapTimeout:
		r.reseatFirstFailureTime.Delete(key)
		return secondariesTimedOut
	}
	r.reseatFirstFailureTime.Store(key, state)
	return secondariesPending
}

// pollSecondaries checks once and returns, so one bootstrapping AG cannot hold up failover for the others.
//
// Role alone is not enough: a replica reports SECONDARY after JOIN even while its transport is DISCONNECTED.
func (r *SQLServerAvailabilityGroupReconciler) pollSecondaries(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, exec *sqlutil.Executor, primaryPod, saPassword string,
) secondariesState {
	log := logf.FromContext(ctx)
	want, connected := len(ag.Spec.Replicas)-1, -1
	result, err := exec.ExecSQL(ctx, ag.Namespace, primaryPod, containerName, saPassword, sqlutil.SecondaryCountSQL(ag.Spec.AGName))
	if err != nil {
		log.Info("Could not query secondary state, will retry", "err", err)
	} else {
		for line := range strings.SplitSeq(result.Stdout, "\n") {
			if _, scanErr := fmt.Sscanf(strings.TrimSpace(line), "%d", &connected); scanErr == nil {
				break
			}
		}
	}
	state := r.recordSecondariesPoll(ag, connected >= want, time.Now())
	if state == secondariesPending {
		log.Info("Waiting for secondaries to connect", "ag", ag.Spec.AGName, "connected", max(connected, 0), "expected", want)
	}
	return state
}

// handleBootstrapTimeout recreates the AG on every replica, because leftover replica IDs would block a new one.
// It never drops an AG that has databases, and stops after maxBootstrapAttempts.
func (r *SQLServerAvailabilityGroupReconciler) handleBootstrapTimeout(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, exec *sqlutil.Executor, primaryPod, saPassword string,
) ctrl.Result {
	log := logf.FromContext(ctx)
	for _, o := range observeReplicas(ctx, ag, exec, saPassword) {
		if !o.Reachable || o.Databases > 0 {
			r.patchBootstrapFailed(ctx, ag, "SecondariesNotConnected",
				"Secondaries did not connect; the availability group is kept because it has, or may have, databases")
			return ctrl.Result{RequeueAfter: time.Minute}
		}
	}
	if ag.Status.BootstrapAttempts >= maxBootstrapAttempts {
		r.patchBootstrapFailed(ctx, ag, "BootstrapAttemptLimitReached",
			fmt.Sprintf("AG bootstrap failed %d times; manual intervention required", ag.Status.BootstrapAttempts))
		return ctrl.Result{RequeueAfter: time.Minute}
	}
	attempt := ag.Status.BootstrapAttempts + 1
	log.Info("Secondaries did not converge; dropping AG for clean retry", "ag", ag.Spec.AGName, "attempt", attempt)
	r.dropAGOnAllReplicas(ctx, exec, ag, primaryPod, saPassword, len(ag.Spec.Replicas))
	patch := client.MergeFrom(ag.DeepCopy())
	ag.Status.BootstrapAttempts = attempt
	if err := r.Status().Patch(ctx, ag, patch); err != nil {
		log.Info("Could not persist BootstrapAttempts", "err", err)
	}
	return ctrl.Result{RequeueAfter: 15 * time.Second << (attempt - 1)}
}

// patchBootstrapFailed makes a stuck bootstrap visible via kubectl.
func (r *SQLServerAvailabilityGroupReconciler) patchBootstrapFailed(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, reason, message string,
) {
	log := logf.FromContext(ctx)
	log.Info("AG bootstrap needs attention", "ag", ag.Spec.AGName, "reason", reason, "message", message)
	patch := client.MergeFrom(ag.DeepCopy())
	ag.Status.Phase = sqlv1alpha1.AGPhaseFailed
	apimeta.SetStatusCondition(&ag.Status.Conditions, metav1.Condition{
		Type:               conditionBootstrapFailed,
		Status:             metav1.ConditionTrue,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: ag.Generation,
	})
	if err := r.Status().Patch(ctx, ag, patch); err != nil {
		log.Info("Could not patch BootstrapFailed condition", "err", err)
	}
}

func (r *SQLServerAvailabilityGroupReconciler) completeBootstrap(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, primaryPod string,
) error {
	patch := client.MergeFrom(ag.DeepCopy())
	ag.Status.InitializationComplete = true
	ag.Status.Phase = sqlv1alpha1.AGPhaseRunning
	ag.Status.PrimaryReplica = primaryPod
	ag.Status.BootstrapAttempts = 0
	if apimeta.IsStatusConditionTrue(ag.Status.Conditions, conditionBootstrapFailed) {
		apimeta.SetStatusCondition(&ag.Status.Conditions, metav1.Condition{
			Type: conditionBootstrapFailed, Status: metav1.ConditionFalse, Reason: "BootstrapComplete", ObservedGeneration: ag.Generation,
		})
	}
	return r.Status().Patch(ctx, ag, patch)
}
