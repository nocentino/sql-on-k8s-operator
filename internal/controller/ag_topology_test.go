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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
	"github.com/anocentino/sql-on-k8s-operator/internal/sqlutil"
)

func observed(pod, role string, seq int64, ready, connected bool) replicaObservation {
	return replicaObservation{Pod: pod, Reachable: true, LocalReplicaState: sqlutil.LocalReplicaState{
		Role: role, Sequence: seq, FailoverReady: ready, Connected: connected,
	}}
}

func TestResolvePrimary(t *testing.T) {
	tests := []struct {
		name          string
		observations  []replicaObservation
		want          string
		wantAmbiguous bool
	}{
		{"none", []replicaObservation{observed("ag-0", agRoleSecondary, 1, true, false)}, "", false},
		{"single", []replicaObservation{observed("ag-0", agRolePrimary, 1, true, true)}, "ag-0", false},
		{"stale primary has the higher ordinal", []replicaObservation{
			observed("ag-0", agRolePrimary, 2, true, true), observed("ag-2", agRolePrimary, 1, true, true)}, "ag-0", false},
		{"stale primary has the lower ordinal", []replicaObservation{
			observed("ag-0", agRolePrimary, 1, true, true), observed("ag-2", agRolePrimary, 2, true, true)}, "ag-2", false},
		{"equal sequence numbers", []replicaObservation{
			observed("ag-0", agRolePrimary, 2, true, true), observed("ag-1", agRolePrimary, 2, true, true)}, "", true},
		{"tie below the newest primary", []replicaObservation{
			observed("ag-0", agRolePrimary, 1, true, true), observed("ag-1", agRolePrimary, 1, true, true),
			observed("ag-2", agRolePrimary, 2, true, true)}, "ag-2", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ambiguous := resolvePrimary(tc.observations)
			if got != tc.want || ambiguous != tc.wantAmbiguous {
				t.Errorf("resolvePrimary() = (%q, %v), want (%q, %v)", got, ambiguous, tc.want, tc.wantAmbiguous)
			}
		})
	}
}

func TestHasHiddenPrimary(t *testing.T) {
	unreachable := replicaObservation{Pod: "ag-1"}
	connected := observed("ag-2", agRoleSecondary, 1, true, true)
	if !hasHiddenPrimary([]replicaObservation{observed("ag-0", agRoleResolving, 1, true, false), unreachable, connected}) {
		t.Error("a CONNECTED secondary implies a live primary on the unreachable peer")
	}
	disconnected := observed("ag-2", agRoleSecondary, 1, true, false)
	if hasHiddenPrimary([]replicaObservation{unreachable, disconnected}) {
		t.Error("a disconnected secondary must not block failover")
	}
	if hasHiddenPrimary([]replicaObservation{observed("ag-0", agRoleResolving, 1, true, false), connected}) {
		t.Error("no primary can hide when every replica answered")
	}
	if hasHiddenPrimary([]replicaObservation{observed("ag-0", agRolePrimary, 1, true, true), connected}) {
		t.Error("a visible primary is not hidden")
	}
}

func TestServesAsPrimary(t *testing.T) {
	for name, tc := range map[string]struct {
		observation replicaObservation
		want        bool
	}{
		"primary":               {observed("ag-0", agRolePrimary, 1, true, true), true},
		"restarted":             {observed("ag-0", agRoleResolving, 1, true, false), false},
		"no answer":             {replicaObservation{Pod: "ag-0"}, false},
		"another pod took over": {observed("ag-1", agRolePrimary, 1, true, true), false},
	} {
		if got := servesAsPrimary([]replicaObservation{tc.observation}, "ag-0"); got != tc.want {
			t.Errorf("%s: servesAsPrimary() = %v, want %v", name, got, tc.want)
		}
	}
}

func TestHungConnections(t *testing.T) {
	primary := observed("ag-0", agRolePrimary, 2, true, true)
	one, two := observed("ag-1", agRoleResolving, 1, true, false), observed("ag-2", agRoleSecondary, 1, true, false)
	for name, tc := range map[string]struct {
		observations []replicaObservation
		connected    string
		want         []string
	}{
		"no replica is connected":      {[]replicaObservation{primary, one, two}, "", []string{"ag-1", "ag-2"}},
		"one replica is connected":     {[]replicaObservation{primary, one, two}, "ag-2", nil},
		"a lost replica is left alone": {[]replicaObservation{primary, {Pod: "ag-1"}, two}, "", []string{"ag-2"}},
		"nobody answers":               {[]replicaObservation{primary, {Pod: "ag-1"}, {Pod: "ag-2"}}, "", nil},
	} {
		replicas := map[string]sqlutil.ReplicaConfig{"ag-0": {Connected: true}, tc.connected: {Connected: true}}
		if got := hungConnections(tc.observations, replicas, "ag-0"); !slices.Equal(got, tc.want) {
			t.Errorf("%s: hungConnections() = %v, want %v", name, got, tc.want)
		}
	}
}

func TestPeersReachable(t *testing.T) {
	primary, answers, silent := replicaObservation{Pod: "ag-0"}, observed("ag-1", agRoleSecondary, 1, true, false), replicaObservation{Pod: "ag-2"}
	ag := &sqlv1alpha1.SQLServerAvailabilityGroup{}
	if !peersReachable(ag, []replicaObservation{primary, answers}, "ag-0") {
		t.Error("the lost primary itself must not count")
	}
	if peersReachable(ag, []replicaObservation{primary, answers, silent}, "ag-0") {
		t.Error("a silent replica may have been promoted")
	}
	ag.Status.DegradedReplicas = []string{"ag-2"}
	if !peersReachable(ag, []replicaObservation{primary, answers, silent}, "ag-0") {
		t.Error("a degraded replica is never promoted")
	}
}

func TestPrimaryLost(t *testing.T) {
	frozen := replicaObservation{Pod: "ag-0"}
	connected := observed("ag-1", agRoleSecondary, 1, true, true)
	disconnected := observed("ag-2", agRoleSecondary, 1, true, false)
	for name, tc := range map[string]struct {
		observations []replicaObservation
		want         bool
	}{
		"no answer and every secondary lost it": {[]replicaObservation{frozen, disconnected}, true},
		"a secondary is still connected":        {[]replicaObservation{frozen, connected, disconnected}, false},
		"primary answers":                       {[]replicaObservation{observed("ag-0", agRolePrimary, 1, true, true), disconnected}, false},
		"nobody answers":                        {[]replicaObservation{frozen, {Pod: "ag-1"}, {Pod: "ag-2"}}, false},
	} {
		if got := primaryLost(tc.observations, "ag-0"); got != tc.want {
			t.Errorf("%s: primaryLost() = %v, want %v", name, got, tc.want)
		}
	}
}

func TestFailoverTargetHasTheMostLog(t *testing.T) {
	ag := bootstrapAGFixture(sqlv1alpha1.AGClusterTypeExternal)
	ag.Spec.Replicas = append(ag.Spec.Replicas, ag.Spec.Replicas[0])
	with := func(o replicaObservation, lsn string) replicaObservation { o.HardenedLSN = lsn; return o }
	former := replicaObservation{Pod: "ag-0"}
	less := with(observed("ag-1", agRoleSecondary, 5, true, false), "0188320")
	more := with(observed("ag-2", agRoleSecondary, 5, true, false), "0188368")

	if got := chooseHeadlessTarget(ag, []replicaObservation{former, less, more}, "ag-0"); got != "ag-2" {
		t.Errorf("chooseHeadlessTarget() = %q, want ag-2", got)
	}
	notReady, behind := more, more
	notReady.FailoverReady = false
	behind.Sequence = 4
	for name, tc := range map[string]struct {
		observations []replicaObservation
		want         string
	}{
		"most log":                        {[]replicaObservation{former, less, more}, "ag-2"},
		"ready before most log":           {[]replicaObservation{former, less, notReady}, "ag-1"},
		"missed a change of the AG":       {[]replicaObservation{former, {Pod: "ag-1"}, behind, observed("ag-3", agRoleSecondary, 5, true, false)}, "ag-1"},
		"reachable before unreachable":    {[]replicaObservation{former, {Pod: "ag-1"}, notReady}, "ag-2"},
		"only an unreachable one is left": {[]replicaObservation{former, {Pod: "ag-1"}, {Pod: "ag-2"}}, "ag-1"},
	} {
		replicas := ag.DeepCopy()
		for len(replicas.Spec.Replicas) < len(tc.observations) {
			async := ag.Spec.Replicas[0]
			async.AvailabilityMode = sqlv1alpha1.AsynchronousCommit
			replicas.Spec.Replicas = append(replicas.Spec.Replicas, async)
		}
		if got := selectFailoverTarget(replicas, tc.observations, "ag-0"); got != tc.want {
			t.Errorf("%s: selectFailoverTarget() = %q, want %q", name, got, tc.want)
		}
	}
}

func TestChooseHeadlessTarget(t *testing.T) {
	syncAuto := sqlv1alpha1.AGReplicaSpec{
		AvailabilityMode: sqlv1alpha1.SynchronousCommit, FailoverMode: sqlv1alpha1.FailoverModeAutomatic}
	async := sqlv1alpha1.AGReplicaSpec{
		AvailabilityMode: sqlv1alpha1.AsynchronousCommit, FailoverMode: sqlv1alpha1.FailoverModeManual}
	tests := []struct {
		name         string
		replicas     []sqlv1alpha1.AGReplicaSpec
		observations []replicaObservation
		want         string
	}{
		{"issue 4: only the former primary has the data", []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto},
			[]replicaObservation{observed("ag-0", agRoleResolving, 9, true, false), observed("ag-1", agRoleSecondary, 9, false, false)}, "ag-0"},
		{"synchronized secondary is preferred", []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto},
			[]replicaObservation{observed("ag-0", agRoleResolving, 9, true, false), observed("ag-1", agRoleSecondary, 9, true, false)}, "ag-1"},
		{"former primary is stale", []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto},
			[]replicaObservation{observed("ag-0", agRoleResolving, 5, true, false), observed("ag-1", agRoleSecondary, 9, false, false)}, ""},
		{"unreachable peer may be newer", []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto},
			[]replicaObservation{observed("ag-0", agRoleResolving, 9, true, false), {Pod: "ag-1"}}, ""},
		{"async replica is never chosen", []sqlv1alpha1.AGReplicaSpec{syncAuto, async},
			[]replicaObservation{observed("ag-0", agRoleResolving, 9, false, false), observed("ag-1", agRoleSecondary, 9, true, false)}, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ag := &sqlv1alpha1.SQLServerAvailabilityGroup{
				ObjectMeta: metav1.ObjectMeta{Name: "ag"},
				Spec:       sqlv1alpha1.SQLServerAvailabilityGroupSpec{Replicas: tc.replicas},
			}
			if got := chooseHeadlessTarget(ag, tc.observations, "ag-0"); got != tc.want {
				t.Errorf("chooseHeadlessTarget() = %q, want %q", got, tc.want)
			}
		})
	}
}
