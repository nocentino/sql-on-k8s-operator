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
	"slices"
	"strings"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
	"github.com/anocentino/sql-on-k8s-operator/internal/sqlutil"
)

const (
	conditionReplicaDegraded = "ReplicaDegraded"
	// secondaryLostAfter lets a secondary restart without losing its synchronous mode.
	secondaryLostAfter = 30 * time.Second
)

func isDegraded(ag *sqlv1alpha1.SQLServerAvailabilityGroup, podName string) bool {
	return slices.Contains(ag.Status.DegradedReplicas, podName)
}

// effectiveReplica returns the replica's spec, as asynchronous while it is degraded. A degraded replica can
// still believe that it is synchronized, so SQL Server would accept a failover to it and lose data.
func effectiveReplica(ag *sqlv1alpha1.SQLServerAvailabilityGroup, i int) sqlv1alpha1.AGReplicaSpec {
	spec := ag.Spec.Replicas[i]
	if isDegraded(ag, podNameForReplica(ag, i)) {
		spec.AvailabilityMode = sqlv1alpha1.AsynchronousCommit
	}
	return spec
}

// planDegraded returns the replicas that must be asynchronous for now. waiting asks for another look soon.
// lostFor reports how long a replica has been disconnected from the primary.
func planDegraded(
	ag *sqlv1alpha1.SQLServerAvailabilityGroup, current map[string]sqlutil.ReplicaConfig,
	observations []replicaObservation, primary string, lostFor func(podName string) time.Duration,
) (degraded []string, waiting bool) {
	var primarySequence int64
	var connected, required int32
	for i, o := range observations {
		if o.Pod == primary {
			primarySequence = o.Sequence
		} else if effectiveReplica(ag, i).AvailabilityMode == sqlv1alpha1.SynchronousCommit && current[o.Pod].Connected {
			connected++
		}
	}
	if n := ag.Spec.RequiredSynchronizedSecondariesToCommit; n != nil {
		required = *n
	}

	for i, o := range observations {
		if o.Pod == primary || ag.Spec.Replicas[i].AvailabilityMode != sqlv1alpha1.SynchronousCommit {
			continue
		}
		if isDegraded(ag, o.Pod) {
			// With the primary's sequence number it also knows that it is asynchronous.
			caughtUp := o.Reachable && o.Role == agRoleSecondary && o.Connected && o.Health == agHealthy && o.Sequence == primarySequence
			if !caughtUp {
				degraded, waiting = append(degraded, o.Pod), true
			}
			continue
		}
		have, joined := current[o.Pod]
		if ag.Spec.UnavailableSecondaryPolicy != sqlv1alpha1.AllowWrites || !joined || have.Connected {
			continue
		}
		waiting = true
		if lostFor(o.Pod) >= secondaryLostAfter && connected >= required {
			degraded = append(degraded, o.Pod)
		}
	}
	return degraded, waiting
}

// reconcileDegraded records degraded replicas before planReplicas changes their mode, so that an operator
// restart in between cannot make one of them a failover target.
func (r *SQLServerAvailabilityGroupReconciler) reconcileDegraded(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, current map[string]sqlutil.ReplicaConfig,
	observations []replicaObservation, primary string,
) (waiting bool, err error) {
	lostKey := func(podName string) string { return ag.Namespace + "/" + ag.Name + "/" + podName + "/secondaryLost" }
	for podName, config := range current {
		if config.Connected {
			r.reseatFirstFailureTime.Delete(lostKey(podName))
		}
	}
	degraded, waiting := planDegraded(ag, current, observations, primary, func(podName string) time.Duration {
		raw, _ := r.reseatFirstFailureTime.LoadOrStore(lostKey(podName), time.Now())
		since, _ := raw.(time.Time)
		return time.Since(since)
	})
	if slices.Equal(degraded, ag.Status.DegradedReplicas) {
		return waiting, nil
	}

	condition := metav1.Condition{
		Type: conditionReplicaDegraded, Status: metav1.ConditionFalse, Reason: "SecondaryCaughtUp", ObservedGeneration: ag.Generation,
	}
	if len(degraded) > 0 {
		condition.Status, condition.Reason = metav1.ConditionTrue, "SecondaryUnavailable"
		condition.Message = fmt.Sprintf("%s: asynchronous and not a failover target until it has caught up with the primary",
			strings.Join(degraded, ", "))
	}
	patch := client.MergeFrom(ag.DeepCopy())
	ag.Status.DegradedReplicas = degraded
	apimeta.SetStatusCondition(&ag.Status.Conditions, condition)
	if err := r.Status().Patch(ctx, ag, patch); err != nil {
		return true, fmt.Errorf("could not record degraded replicas: %w", err)
	}
	logf.FromContext(ctx).Info("Degraded replicas changed", "ag", ag.Spec.AGName, "degraded", degraded)
	return true, nil
}
