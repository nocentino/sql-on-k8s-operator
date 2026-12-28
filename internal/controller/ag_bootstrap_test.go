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
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
	"github.com/anocentino/sql-on-k8s-operator/internal/sqlutil"
)

func bootstrapAGFixture(clusterType sqlv1alpha1.AGClusterType) *sqlv1alpha1.SQLServerAvailabilityGroup {
	replica := sqlv1alpha1.AGReplicaSpec{
		AvailabilityMode: sqlv1alpha1.SynchronousCommit, FailoverMode: sqlv1alpha1.FailoverModeAutomatic}
	return &sqlv1alpha1.SQLServerAvailabilityGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "ag", Namespace: "ns"},
		Spec: sqlv1alpha1.SQLServerAvailabilityGroupSpec{
			AGName: "AG1", ClusterType: clusterType, Replicas: []sqlv1alpha1.AGReplicaSpec{replica, replica}},
	}
}

func TestPlanBootstrap(t *testing.T) {
	const external, none = sqlv1alpha1.AGClusterTypeExternal, sqlv1alpha1.AGClusterTypeNone
	joined := func(pod, role string, seq int64, ready bool, databases int) replicaObservation {
		return replicaObservation{Pod: pod, Reachable: true, LocalReplicaState: sqlutil.LocalReplicaState{
			Role: role, Sequence: seq, FailoverReady: ready, Databases: databases}}
	}
	empty := func(pod string) replicaObservation { return replicaObservation{Pod: pod, Reachable: true} }

	tests := []struct {
		name         string
		clusterType  sqlv1alpha1.AGClusterType
		observations []replicaObservation
		want         bootstrapAction
		wantPrimary  string
		wantBlocked  bool
	}{
		{"new AG", external, []replicaObservation{empty("ag-0"), empty("ag-1")}, bootstrapCreate, "ag-0", false},
		{"unreachable replica may hold an AG", external, []replicaObservation{empty("ag-0"), {Pod: "ag-1"}}, bootstrapWait, "", false},
		{"bootstrap in progress", external,
			[]replicaObservation{joined("ag-0", agRolePrimary, 1, true, 0), empty("ag-1")}, bootstrapAdopt, "ag-0", false},
		{"recreated CR: primary is not pod-0", external,
			[]replicaObservation{joined("ag-0", agRoleSecondary, 5, true, 1), joined("ag-1", agRolePrimary, 5, true, 1)}, bootstrapAdopt, "ag-1", false},
		{"recreated CR: only the old primary has the data", external,
			[]replicaObservation{joined("ag-0", agRoleResolving, 5, false, 1), joined("ag-1", agRoleResolving, 5, true, 1)}, bootstrapPromote, "ag-1", false},
		{"recreated CR: no safe replica keeps the AG", external,
			[]replicaObservation{joined("ag-0", agRoleResolving, 5, false, 1), joined("ag-1", agRoleResolving, 5, false, 1)}, bootstrapWait, "", true},
		{"cluster type NONE is never promoted", none,
			[]replicaObservation{joined("ag-0", agRoleResolving, 5, true, 1), joined("ag-1", agRoleResolving, 5, true, 1)}, bootstrapWait, "", true},
		{"leftovers without databases are removed", none,
			[]replicaObservation{empty("ag-0"), joined("ag-1", agRoleResolving, 1, true, 0)}, bootstrapReset, "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := planBootstrap(bootstrapAGFixture(tc.clusterType), tc.observations)
			if got.Action != tc.want || got.Primary != tc.wantPrimary || (got.Blocked != "") != tc.wantBlocked {
				t.Errorf("planBootstrap() = %+v, want action %d, primary %q, blocked %v", got, tc.want, tc.wantPrimary, tc.wantBlocked)
			}
		})
	}
}

func TestRecordSecondariesPoll(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	r, ag := &SQLServerAvailabilityGroupReconciler{}, bootstrapAGFixture(sqlv1alpha1.AGClusterTypeExternal)
	if got := r.recordSecondariesPoll(ag, false, start); got != secondariesPending {
		t.Errorf("first failed poll = %v, want pending", got)
	}
	if got := r.recordSecondariesPoll(ag, false, start.Add(bootstrapTimeout)); got != secondariesTimedOut {
		t.Errorf("poll at the timeout = %v, want timed out", got)
	}
	if got := r.recordSecondariesPoll(ag, false, start.Add(bootstrapTimeout+time.Second)); got != secondariesPending {
		t.Errorf("poll after a timeout = %v, want a new waiting period", got)
	}
	if got := r.recordSecondariesPoll(ag, true, start.Add(2*bootstrapTimeout)); got != secondariesConnected {
		t.Errorf("connected poll = %v, want connected", got)
	}

	r, ag = &SQLServerAvailabilityGroupReconciler{}, bootstrapAGFixture(sqlv1alpha1.AGClusterTypeNone)
	for i, connected := range []bool{true, true, false, true, true} {
		if got := r.recordSecondariesPoll(ag, connected, start); got != secondariesPending {
			t.Errorf("NONE poll %d = %v, want pending", i, got)
		}
	}
	if got := r.recordSecondariesPoll(ag, true, start); got != secondariesConnected {
		t.Errorf("third consecutive NONE poll = %v, want connected", got)
	}
}
