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
	"slices"
	"testing"
	"time"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
	"github.com/anocentino/sql-on-k8s-operator/internal/sqlutil"
)

func degradedView(pod, role string, sequence int64) replicaObservation {
	return replicaObservation{Pod: pod, Reachable: true, LocalReplicaState: sqlutil.LocalReplicaState{
		Role: role, Health: agHealthy, Connected: true, Sequence: sequence, FailoverReady: true, Databases: 1}}
}

func TestPlanDegraded(t *testing.T) {
	const primary, lost = "ag-0", "ag-1"
	one := int32(1)
	lostView := replicaObservation{Pod: lost}
	for name, tc := range map[string]struct {
		policy      sqlv1alpha1.UnavailableSecondaryPolicy
		required    *int32
		degraded    []string
		view        replicaObservation
		connected   bool
		lostFor     time.Duration
		want        []string
		wantWaiting bool
	}{
		"off by default":              {view: lostView, lostFor: time.Hour},
		"a restart is waited for":     {policy: sqlv1alpha1.AllowWrites, view: lostView, lostFor: 10 * time.Second, wantWaiting: true},
		"lost":                        {policy: sqlv1alpha1.AllowWrites, view: lostView, lostFor: time.Minute, want: []string{lost}, wantWaiting: true},
		"required secondary is kept":  {policy: sqlv1alpha1.AllowWrites, required: &one, view: lostView, lostFor: time.Minute, wantWaiting: true},
		"connected":                   {policy: sqlv1alpha1.AllowWrites, view: degradedView(lost, agRoleSecondary, 7), connected: true},
		"back with an old view":       {degraded: []string{lost}, view: degradedView(lost, agRoleSecondary, 5), connected: true, want: []string{lost}, wantWaiting: true},
		"stays after policy is unset": {degraded: []string{lost}, view: lostView, want: []string{lost}, wantWaiting: true},
		"caught up":                   {degraded: []string{lost}, view: degradedView(lost, agRoleSecondary, 7), connected: true},
	} {
		ag := bootstrapAGFixture(sqlv1alpha1.AGClusterTypeExternal)
		ag.Spec.UnavailableSecondaryPolicy = tc.policy
		ag.Spec.RequiredSynchronizedSecondariesToCommit = tc.required
		ag.Status.DegradedReplicas = tc.degraded
		current := map[string]sqlutil.ReplicaConfig{primary: {Connected: true}, lost: {Connected: tc.connected}}
		observations := []replicaObservation{degradedView(primary, agRolePrimary, 7), tc.view}
		got, waiting := planDegraded(ag, current, observations, primary, func(string) time.Duration { return tc.lostFor })
		if !slices.Equal(got, tc.want) || waiting != tc.wantWaiting {
			t.Errorf("%s: planDegraded() = %v, %v, want %v, %v", name, got, waiting, tc.want, tc.wantWaiting)
		}
	}
}

// The replica missed writes but does not know it: locally it is synchronous and ready for failover.
func TestDegradedReplicaIsNeverPromoted(t *testing.T) {
	ag := bootstrapAGFixture(sqlv1alpha1.AGClusterTypeExternal)
	stale := degradedView("ag-1", agRoleSecondary, 5)
	stale.Connected = false
	unreachable := replicaObservation{Pod: "ag-0"}

	if got := chooseHeadlessTarget(ag, []replicaObservation{unreachable, stale}, "ag-0"); got != "ag-1" {
		t.Fatalf("chooseHeadlessTarget() = %q, want ag-1 while it is not degraded", got)
	}
	ag.Status.DegradedReplicas = []string{"ag-1"}
	if got := chooseHeadlessTarget(ag, []replicaObservation{unreachable, stale}, "ag-0"); got != "" {
		t.Errorf("chooseHeadlessTarget() = %q, want no target", got)
	}
	primary := degradedView("ag-0", agRolePrimary, 7)
	if got := switchoverTarget(ag, []replicaObservation{primary, degradedView("ag-1", agRoleSecondary, 7)}, "ag-0"); got != "" {
		t.Errorf("switchoverTarget() = %q, want no target", got)
	}

	// The former primary holds everything, and the lost replica cannot have replaced it.
	restarted := degradedView("ag-0", agRoleResolving, 7)
	if got := chooseHeadlessTarget(ag, []replicaObservation{restarted, {Pod: "ag-1"}}, "ag-0"); got != "ag-0" {
		t.Errorf("chooseHeadlessTarget() = %q, want the former primary", got)
	}
}

func TestPlanReplicasKeepsDegradedReplicaAsynchronous(t *testing.T) {
	ag := bootstrapAGFixture(sqlv1alpha1.AGClusterTypeExternal)
	ag.Spec.AGName = "AG1"
	ag.Status.DegradedReplicas = []string{"ag-1"}
	current := map[string]sqlutil.ReplicaConfig{
		"ag-0": {AvailabilityMode: "SYNCHRONOUS_COMMIT", AllowConnections: "NO"},
		"ag-1": {AvailabilityMode: "ASYNCHRONOUS_COMMIT", AllowConnections: "NO"},
	}
	if got := planReplicas(ag, current); len(got.Modify) != 0 {
		t.Errorf("planned %v, want no change while ag-1 is degraded", got.Modify)
	}
	ag.Status.DegradedReplicas = nil
	if got := planReplicas(ag, current); len(got.Modify) != 1 {
		t.Errorf("planned %v, want ag-1 synchronous again", got.Modify)
	}
}
