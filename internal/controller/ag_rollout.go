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
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
	"github.com/anocentino/sql-on-k8s-operator/internal/sqlutil"
)

const (
	conditionRollout = "RolloutInProgress"
	// fenceTimeout is short because the old primary may be the reason for the failover.
	fenceTimeout = 10 * time.Second
)

type rolloutPod struct {
	Name     string
	Settled  bool // exists and is not terminating
	Ready    bool
	Outdated bool
}

type rolloutAction int

const (
	rolloutDone rolloutAction = iota
	rolloutWait
	rolloutRestart
	rolloutSwitchover
)

type rolloutStep struct {
	Action rolloutAction
	Pod    string // pod to restart, or to promote for a switchover
	Reason string
}

func secondaryIsHealthy(spec sqlv1alpha1.AGReplicaSpec, o replicaObservation) bool {
	if !o.Reachable || o.Role != agRoleSecondary || !o.Connected {
		return false
	}
	// SQL Server reports NOT_HEALTHY for an AG that has no databases.
	if o.Health != agHealthy && o.Databases > 0 {
		return false
	}
	return spec.AvailabilityMode == sqlv1alpha1.AsynchronousCommit || o.FailoverReady
}

// switchoverTarget prefers replicas configured for automatic failover.
func switchoverTarget(ag *sqlv1alpha1.SQLServerAvailabilityGroup, observations []replicaObservation, primary string) string {
	fallback := ""
	for i, o := range observations {
		spec := effectiveReplica(ag, i)
		if o.Pod == primary || spec.AvailabilityMode != sqlv1alpha1.SynchronousCommit || !secondaryIsHealthy(spec, o) {
			continue
		}
		if spec.FailoverMode == sqlv1alpha1.FailoverModeAutomatic {
			return o.Pod
		}
		if fallback == "" {
			fallback = o.Pod
		}
	}
	return fallback
}

// nextRolloutStep restarts secondaries first and the primary last. pods and observations are in replica order.
func nextRolloutStep(
	ag *sqlv1alpha1.SQLServerAvailabilityGroup, pods []rolloutPod, observations []replicaObservation, primary string,
) rolloutStep {
	outdated := false
	for _, p := range pods {
		outdated = outdated || p.Outdated
	}
	if !outdated {
		return rolloutStep{Action: rolloutDone}
	}
	for _, p := range pods {
		if !p.Settled {
			return rolloutStep{rolloutWait, p.Name, "waiting for the pod to be recreated"}
		}
	}

	if primary == "" {
		for i, o := range observations {
			if o.Reachable && o.FailoverReady && effectiveReplica(ag, i).AvailabilityMode == sqlv1alpha1.SynchronousCommit {
				return rolloutStep{rolloutWait, "", "waiting for a primary"}
			}
		}
	}
	// A pod that is already down may only recover with the new template, so it does not wait for its peers.
	for i := len(pods) - 1; i >= 0; i-- {
		if p := pods[i]; p.Outdated && !p.Ready && p.Name != primary {
			return rolloutStep{rolloutRestart, p.Name, "replacing a pod that is not ready"}
		}
	}
	if primary == "" {
		return rolloutStep{rolloutWait, "", "waiting for a primary"}
	}

	candidate := ""
	for i := len(pods) - 1; i >= 0; i-- {
		p := pods[i]
		if p.Name == primary {
			continue
		}
		healthy := !isDegraded(ag, p.Name) && secondaryIsHealthy(ag.Spec.Replicas[i], observations[i])
		switch {
		case !p.Outdated && !healthy:
			return rolloutStep{rolloutWait, p.Name, "waiting for the secondary to synchronize"}
		case p.Outdated && !healthy:
			candidate = p.Name
		case p.Outdated && candidate == "":
			candidate = p.Name
		}
	}
	if candidate != "" {
		return rolloutStep{rolloutRestart, candidate, "restarting a secondary"}
	}

	if effectiveClusterType(ag.Spec.ClusterType) == agClusterTypeNone {
		return rolloutStep{rolloutRestart, primary, "restarting the primary"}
	}
	if target := switchoverTarget(ag, observations, primary); target != "" {
		return rolloutStep{rolloutSwitchover, target, "moving the primary role to an updated replica"}
	}
	if af := ag.Spec.AutomaticFailover; af != nil && af.Enabled {
		return rolloutStep{rolloutRestart, primary, "restarting the primary without a synchronous secondary"}
	}
	return rolloutStep{rolloutWait, primary,
		"no synchronous secondary can take over and automaticFailover is off; restart the primary manually"}
}

// switchover takes the old primary offline before promoting target, so two primaries never coexist.
func switchover(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, exec *sqlutil.Executor,
	saPassword, from, target string, requireFence bool,
) error {
	log := logf.FromContext(ctx)
	// An operator shutdown between the two steps would leave the AG without a primary.
	ctx = context.WithoutCancel(ctx)

	fenceCtx, cancel := context.WithTimeout(ctx, fenceTimeout)
	defer cancel()
	_, err := exec.ExecSQL(fenceCtx, ag.Namespace, from, containerName, saPassword, sqlutil.SetAGOfflineSQL(ag.Spec.AGName))
	if err != nil {
		log.Info("Could not take the old primary offline", "pod", from, "err", err)
	}
	if err == nil || !requireFence {
		if _, err = exec.ExecSQL(ctx, ag.Namespace, target, containerName, saPassword, sqlutil.FailoverSQL(ag.Spec.AGName)); err == nil {
			// The new primary can hold every commit until this replica is a secondary again.
			joinCtx, cancelJoin := context.WithTimeout(ctx, fenceTimeout)
			defer cancelJoin()
			if _, joinErr := exec.ExecSQL(joinCtx, ag.Namespace, from, containerName, saPassword, sqlutil.SetRoleToSecondarySQL(ag.Spec.AGName)); joinErr != nil {
				log.Info("Could not make the old primary a secondary yet; will retry", "pod", from, "err", joinErr)
			}
			return nil
		}
	}
	if _, restoreErr := exec.ExecSQL(ctx, ag.Namespace, from, containerName, saPassword, sqlutil.FailoverSQL(ag.Spec.AGName)); restoreErr != nil {
		log.Info("Could not return the old primary to service", "pod", from, "err", restoreErr)
	}
	return fmt.Errorf("could not promote %s: %w", target, err)
}

// fenceStalePrimaries takes older primaries offline; the real one cannot open its databases until they are.
func fenceStalePrimaries(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, exec *sqlutil.Executor,
	saPassword string, observations []replicaObservation,
) {
	log := logf.FromContext(ctx)
	primary, _ := resolvePrimary(observations)
	if primary == "" || effectiveClusterType(ag.Spec.ClusterType) == agClusterTypeNone {
		return
	}
	for _, o := range observations {
		if o.Role != agRolePrimary || o.Pod == primary {
			continue
		}
		log.Info("Taking a stale primary offline", "pod", o.Pod, "primary", primary)
		if _, err := exec.ExecSQL(ctx, ag.Namespace, o.Pod, containerName, saPassword, sqlutil.SetAGOfflineSQL(ag.Spec.AGName)); err != nil {
			log.Error(err, "Could not take the stale primary offline", "pod", o.Pod)
		}
	}
}

func (r *SQLServerAvailabilityGroupReconciler) rolloutPods(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup,
) (pods []rolloutPod, observed bool, err error) {
	sts := &appsv1.StatefulSet{}
	if err := r.Get(ctx, types.NamespacedName{Name: ag.Name, Namespace: ag.Namespace}, sts); err != nil {
		return nil, false, err
	}
	if sts.Status.ObservedGeneration < sts.Generation || sts.Status.UpdateRevision == "" {
		return nil, false, nil
	}
	pods = make([]rolloutPod, len(ag.Spec.Replicas))
	for i := range ag.Spec.Replicas {
		pods[i].Name = podNameForReplica(ag, i)
		pod := &corev1.Pod{}
		if err := r.Get(ctx, types.NamespacedName{Name: pods[i].Name, Namespace: ag.Namespace}, pod); err != nil {
			if errors.IsNotFound(err) {
				continue
			}
			return nil, false, err
		}
		pods[i].Settled = pod.DeletionTimestamp.IsZero()
		pods[i].Ready = isPodReady(pod)
		pods[i].Outdated = pod.Labels[appsv1.ControllerRevisionHashLabelKey] != sts.Status.UpdateRevision
	}
	return pods, true, nil
}

func (r *SQLServerAvailabilityGroupReconciler) restartPod(ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, name string) error {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ag.Namespace}}
	return client.IgnoreNotFound(r.Delete(ctx, pod))
}

// restartOutdatedBeforeBootstrap applies template fixes to an AG that has no primary to protect yet.
func (r *SQLServerAvailabilityGroupReconciler) restartOutdatedBeforeBootstrap(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup,
) error {
	pods, _, err := r.rolloutPods(ctx, ag)
	if err != nil {
		return err
	}
	for _, p := range pods {
		if p.Settled && p.Outdated {
			if err := r.restartPod(ctx, ag, p.Name); err != nil {
				return err
			}
		}
	}
	return nil
}

// reconcileRollout performs at most one step; acted means the topology changed and must be observed again.
func (r *SQLServerAvailabilityGroupReconciler) reconcileRollout(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, exec *sqlutil.Executor,
	saPassword string, observations []replicaObservation,
) (acted, pending bool, err error) {
	log := logf.FromContext(ctx)
	pods, observed, err := r.rolloutPods(ctx, ag)
	if err != nil {
		return false, false, err
	}
	if !observed {
		return false, true, nil
	}
	primary, _ := resolvePrimary(observations)
	step := nextRolloutStep(ag, pods, observations, primary)
	r.patchRolloutCondition(ctx, ag, step)

	switch step.Action {
	case rolloutDone:
		return false, false, nil
	case rolloutRestart:
		log.Info("Restarting pod to apply the new template", "pod", step.Pod, "reason", step.Reason)
		return true, true, r.restartPod(ctx, ag, step.Pod)
	case rolloutSwitchover:
		log.Info("Planned failover before restarting the primary", "from", primary, "to", step.Pod)
		if err := switchover(ctx, ag, exec, saPassword, primary, step.Pod, true); err != nil {
			log.Error(err, "Planned failover failed; will retry", "from", primary, "to", step.Pod)
		}
		return true, true, nil
	default:
		log.Info("AG rollout is waiting", "pod", step.Pod, "reason", step.Reason)
		return false, true, nil
	}
}

func (r *SQLServerAvailabilityGroupReconciler) patchRolloutCondition(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, step rolloutStep,
) {
	condition := metav1.Condition{Type: conditionRollout, Status: metav1.ConditionTrue, Reason: "Updating", ObservedGeneration: ag.Generation}
	if step.Action == rolloutDone {
		if apimeta.FindStatusCondition(ag.Status.Conditions, conditionRollout) == nil {
			return
		}
		condition.Status, condition.Reason = metav1.ConditionFalse, "Complete"
	} else {
		condition.Message = step.Reason
		if step.Pod != "" {
			condition.Message = step.Pod + ": " + step.Reason
		}
	}
	patch := client.MergeFrom(ag.DeepCopy())
	if !apimeta.SetStatusCondition(&ag.Status.Conditions, condition) {
		return
	}
	if err := r.Status().Patch(ctx, ag, patch); err != nil {
		logf.FromContext(ctx).Info("Could not patch rollout condition", "err", err)
	}
}
