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

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
	"github.com/anocentino/sql-on-k8s-operator/internal/sqlutil"
)

// replicaObservation is one pod's own view of the AG; Reachable is false when it could not be queried.
type replicaObservation struct {
	Pod       string
	Reachable bool
	sqlutil.LocalReplicaState
}

func observeReplicas(
	ctx context.Context, ag *sqlv1alpha1.SQLServerAvailabilityGroup, exec *sqlutil.Executor, saPassword string,
) []replicaObservation {
	observations := make([]replicaObservation, len(ag.Spec.Replicas))
	for i := range ag.Spec.Replicas {
		pod := podNameForReplica(ag, i)
		state, err := exec.GetLocalReplicaState(ctx, ag.Namespace, pod, containerName, saPassword, ag.Spec.AGName)
		observations[i] = replicaObservation{Pod: pod, Reachable: err == nil, LocalReplicaState: state}
	}
	return observations
}

// resolvePrimary picks the PRIMARY with the highest sequence number, which every failover advances.
func resolvePrimary(observations []replicaObservation) (primary string, ambiguous bool) {
	var highest int64
	for _, o := range observations {
		if o.Role != agRolePrimary {
			continue
		}
		switch {
		case primary == "" || o.Sequence > highest:
			primary, highest, ambiguous = o.Pod, o.Sequence, false
		case o.Sequence == highest:
			ambiguous = true
		}
	}
	if ambiguous {
		return "", true
	}
	return primary, false
}

// hasHiddenPrimary reports a live primary the operator cannot see: secondaries are only CONNECTED to one.
func hasHiddenPrimary(observations []replicaObservation) bool {
	if primary, _ := resolvePrimary(observations); primary != "" {
		return false
	}
	for _, o := range observations {
		if o.Role == agRoleSecondary && o.Connected {
			return true
		}
	}
	return false
}

// chooseHeadlessTarget returns a replica known to hold all committed data, or "" if none is provably safe.
func chooseHeadlessTarget(
	ag *sqlv1alpha1.SQLServerAvailabilityGroup, observations []replicaObservation, formerPrimary string,
) string {
	var newest int64
	allReachable := true
	for _, o := range observations {
		newest = max(newest, o.Sequence)
		// A degraded replica is never promoted, so it cannot have replaced the former primary.
		allReachable = allReachable && (o.Reachable || isDegraded(ag, o.Pod))
	}
	formerIsSafe := false
	for i, o := range observations {
		if !o.Reachable || !o.FailoverReady || o.Sequence != newest {
			continue
		}
		if o.Pod == formerPrimary {
			formerIsSafe = true
			continue
		}
		spec := effectiveReplica(ag, i)
		if spec.AvailabilityMode == sqlv1alpha1.SynchronousCommit && spec.FailoverMode == sqlv1alpha1.FailoverModeAutomatic {
			return o.Pod
		}
	}
	// An unreachable peer may have been promoted since, which would make the former primary stale.
	if formerIsSafe && allReachable {
		return formerPrimary
	}
	return ""
}
