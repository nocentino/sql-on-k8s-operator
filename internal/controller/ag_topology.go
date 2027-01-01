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
	"cmp"
	"context"
	"slices"
	"sync"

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
	var wg sync.WaitGroup
	for i := range ag.Spec.Replicas {
		wg.Go(func() {
			pod := podNameForReplica(ag, i)
			state, err := exec.GetLocalReplicaState(ctx, ag.Namespace, pod, containerName, saPassword, ag.Spec.AGName)
			observations[i] = replicaObservation{Pod: pod, Reachable: err == nil, LocalReplicaState: state}
		})
	}
	wg.Wait()
	return observations
}

func isReachable(observations []replicaObservation, pod string) bool {
	return slices.ContainsFunc(observations, func(o replicaObservation) bool { return o.Pod == pod && o.Reachable })
}

func servesAsPrimary(observations []replicaObservation, pod string) bool {
	return slices.ContainsFunc(observations, func(o replicaObservation) bool {
		return o.Pod == pod && o.Reachable && o.Role == agRolePrimary
	})
}

// peersReachable reports that no other replica can have been promoted unnoticed: each one answers, or is
// degraded and therefore never promoted.
func peersReachable(ag *sqlv1alpha1.SQLServerAvailabilityGroup, observations []replicaObservation, primary string) bool {
	return !slices.ContainsFunc(observations, func(o replicaObservation) bool {
		return o.Pod != primary && !o.Reachable && !isDegraded(ag, o.Pod)
	})
}

// hungConnections returns the replicas that answer the operator if the primary is connected to none of them.
func hungConnections(observations []replicaObservation, replicas map[string]sqlutil.ReplicaConfig, primary string) []string {
	var pods []string
	for _, o := range observations {
		if o.Pod == primary || !o.Reachable {
			continue
		}
		if replicas[o.Pod].Connected {
			return nil
		}
		pods = append(pods, o.Pod)
	}
	return pods
}

// primaryLost reports that the primary answers neither the operator nor any secondary that can be asked.
func primaryLost(observations []replicaObservation, primary string) bool {
	if isReachable(observations, primary) {
		return false
	}
	disconnected := false
	for _, o := range observations {
		if o.Pod == primary || !o.Reachable || o.Role != agRoleSecondary {
			continue
		}
		if o.Connected {
			return false
		}
		disconnected = true
	}
	return disconnected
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
// They also stay CONNECTED for about 10 s after it died, so the sign counts only while a replica is unreachable.
func hasHiddenPrimary(observations []replicaObservation) bool {
	if primary, _ := resolvePrimary(observations); primary != "" {
		return false
	}
	connected, unreachable := false, false
	for _, o := range observations {
		connected = connected || (o.Role == agRoleSecondary && o.Connected)
		unreachable = unreachable || !o.Reachable
	}
	return connected && unreachable
}

func isFailoverCandidate(ag *sqlv1alpha1.SQLServerAvailabilityGroup, i int) bool {
	spec := effectiveReplica(ag, i)
	return spec.AvailabilityMode == sqlv1alpha1.SynchronousCommit && spec.FailoverMode == sqlv1alpha1.FailoverModeAutomatic
}

// selectFailoverTarget returns the best replica to promote, or "". SQL Server still refuses one that was not
// synchronized. The one with the most log comes first, because any replica with more log than the new primary
// has to undo it before it can follow, and writes wait for that. An unreachable replica is the last resort.
func selectFailoverTarget(
	ag *sqlv1alpha1.SQLServerAvailabilityGroup, observations []replicaObservation, formerPrimary string,
) string {
	var newest int64
	for _, o := range observations {
		newest = max(newest, o.Sequence)
	}
	rank := func(ok bool) int {
		if ok {
			return 1
		}
		return 0
	}
	var best replicaObservation
	for i, o := range observations {
		// A lower sequence number means that the replica missed a change of the AG, possibly its own removal from it.
		if o.Pod == formerPrimary || !isFailoverCandidate(ag, i) || (o.Reachable && o.Sequence < newest) {
			continue
		}
		if best.Pod == "" || cmp.Or(
			cmp.Compare(rank(o.Reachable), rank(best.Reachable)),
			cmp.Compare(rank(o.FailoverReady), rank(best.FailoverReady)),
			cmp.Compare(o.HardenedLSN, best.HardenedLSN),
		) > 0 {
			best = o
		}
	}
	return best.Pod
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
	var best replicaObservation
	for i, o := range observations {
		if !o.Reachable || !o.FailoverReady || o.Sequence != newest {
			continue
		}
		if o.Pod == formerPrimary {
			formerIsSafe = true
			continue
		}
		if isFailoverCandidate(ag, i) && (best.Pod == "" || o.HardenedLSN > best.HardenedLSN) {
			best = o
		}
	}
	if best.Pod != "" {
		return best.Pod
	}
	// An unreachable peer may have been promoted since, which would make the former primary stale.
	if formerIsSafe && allReachable {
		return formerPrimary
	}
	return ""
}
