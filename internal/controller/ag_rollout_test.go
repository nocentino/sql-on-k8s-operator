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

	corev1 "k8s.io/api/core/v1"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
	"github.com/anocentino/sql-on-k8s-operator/internal/sqlutil"
)

func TestNextRolloutStep(t *testing.T) {
	syncAuto := sqlv1alpha1.AGReplicaSpec{
		AvailabilityMode: sqlv1alpha1.SynchronousCommit, FailoverMode: sqlv1alpha1.FailoverModeAutomatic}
	async := sqlv1alpha1.AGReplicaSpec{
		AvailabilityMode: sqlv1alpha1.AsynchronousCommit, FailoverMode: sqlv1alpha1.FailoverModeManual}
	view := func(pod, role, health string, ready bool) replicaObservation {
		return replicaObservation{Pod: pod, Reachable: true, LocalReplicaState: sqlutil.LocalReplicaState{
			Role: role, Health: health, Connected: health != "", FailoverReady: ready, Databases: 1}}
	}
	primary := func(pod string) replicaObservation { return view(pod, agRolePrimary, "HEALTHY", true) }
	synced := func(pod string) replicaObservation { return view(pod, agRoleSecondary, "HEALTHY", true) }
	behind := func(pod string) replicaObservation { return view(pod, agRoleSecondary, "NOT_HEALTHY", false) }
	down := func(pod string) replicaObservation { return replicaObservation{Pod: pod} }
	oldPod := func(pod string) rolloutPod { return rolloutPod{Name: pod, Settled: true, Ready: true, Outdated: true} }
	newPod := func(pod string) rolloutPod { return rolloutPod{Name: pod, Settled: true, Ready: true} }
	oldDown := func(pod string) rolloutPod { return rolloutPod{Name: pod, Settled: true, Outdated: true} }

	tests := []struct {
		name         string
		clusterType  sqlv1alpha1.AGClusterType
		noFailover   bool
		replicas     []sqlv1alpha1.AGReplicaSpec
		pods         []rolloutPod
		observations []replicaObservation
		want         rolloutAction
		wantPod      string
	}{
		{name: "nothing outdated", replicas: []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto},
			pods:         []rolloutPod{newPod("ag-0"), newPod("ag-1")},
			observations: []replicaObservation{primary("ag-0"), behind("ag-1")}, want: rolloutDone},
		{name: "secondary goes first", replicas: []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto},
			pods:         []rolloutPod{oldPod("ag-0"), oldPod("ag-1")},
			observations: []replicaObservation{primary("ag-0"), synced("ag-1")}, want: rolloutRestart, wantPod: "ag-1"},
		{name: "issue 4: primary waits for the secondary to synchronize", replicas: []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto},
			pods:         []rolloutPod{oldPod("ag-0"), newPod("ag-1")},
			observations: []replicaObservation{primary("ag-0"), behind("ag-1")}, want: rolloutWait, wantPod: "ag-1"},
		{name: "primary role moves once synchronized", replicas: []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto},
			pods:         []rolloutPod{oldPod("ag-0"), newPod("ag-1")},
			observations: []replicaObservation{primary("ag-0"), synced("ag-1")}, want: rolloutSwitchover, wantPod: "ag-1"},
		{name: "demoted primary is restarted", replicas: []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto},
			pods:         []rolloutPod{oldPod("ag-0"), newPod("ag-1")},
			observations: []replicaObservation{view("ag-0", agRoleResolving, "", true), primary("ag-1")}, want: rolloutRestart, wantPod: "ag-0"},
		{name: "terminating pod blocks progress", replicas: []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto},
			pods:         []rolloutPod{oldPod("ag-0"), {Name: "ag-1"}},
			observations: []replicaObservation{primary("ag-0"), down("ag-1")}, want: rolloutWait, wantPod: "ag-1"},
		{name: "broken new pod stops the rollout", replicas: []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto},
			pods:         []rolloutPod{oldPod("ag-0"), {Name: "ag-1", Settled: true}},
			observations: []replicaObservation{primary("ag-0"), down("ag-1")}, want: rolloutWait, wantPod: "ag-1"},
		{name: "corrected template replaces a broken pod", replicas: []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto},
			pods:         []rolloutPod{oldPod("ag-0"), oldDown("ag-1")},
			observations: []replicaObservation{primary("ag-0"), down("ag-1")}, want: rolloutRestart, wantPod: "ag-1"},
		{name: "unsynchronized secondary goes before a synchronized one", replicas: []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto, syncAuto},
			pods:         []rolloutPod{oldPod("ag-0"), oldPod("ag-1"), oldPod("ag-2")},
			observations: []replicaObservation{primary("ag-0"), behind("ag-1"), synced("ag-2")}, want: rolloutRestart, wantPod: "ag-1"},
		{name: "async replica is never promoted", replicas: []sqlv1alpha1.AGReplicaSpec{syncAuto, async, syncAuto},
			pods:         []rolloutPod{oldPod("ag-0"), newPod("ag-1"), newPod("ag-2")},
			observations: []replicaObservation{primary("ag-0"), view("ag-1", agRoleSecondary, "HEALTHY", false), synced("ag-2")}, want: rolloutSwitchover, wantPod: "ag-2"},
		{name: "no primary: failover goes first", replicas: []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto},
			pods:         []rolloutPod{oldDown("ag-0"), newPod("ag-1")},
			observations: []replicaObservation{down("ag-0"), synced("ag-1")}, want: rolloutWait},
		{name: "no primary and no safe target: restart what is down", replicas: []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto},
			pods:         []rolloutPod{oldDown("ag-0"), newPod("ag-1")},
			observations: []replicaObservation{down("ag-0"), behind("ag-1")}, want: rolloutRestart, wantPod: "ag-0"},
		{name: "single replica restarts in place", replicas: []sqlv1alpha1.AGReplicaSpec{syncAuto},
			pods: []rolloutPod{oldPod("ag-0")}, observations: []replicaObservation{primary("ag-0")}, want: rolloutRestart, wantPod: "ag-0"},
		{name: "no target and nothing to promote it again", noFailover: true, replicas: []sqlv1alpha1.AGReplicaSpec{syncAuto},
			pods: []rolloutPod{oldPod("ag-0")}, observations: []replicaObservation{primary("ag-0")}, want: rolloutWait, wantPod: "ag-0"},
		{name: "cluster type NONE restarts the primary last", clusterType: sqlv1alpha1.AGClusterTypeNone,
			replicas:     []sqlv1alpha1.AGReplicaSpec{syncAuto, syncAuto},
			pods:         []rolloutPod{oldPod("ag-0"), newPod("ag-1")},
			observations: []replicaObservation{primary("ag-0"), synced("ag-1")}, want: rolloutRestart, wantPod: "ag-0"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clusterType := tc.clusterType
			if clusterType == "" {
				clusterType = sqlv1alpha1.AGClusterTypeExternal
			}
			ag := &sqlv1alpha1.SQLServerAvailabilityGroup{Spec: sqlv1alpha1.SQLServerAvailabilityGroupSpec{
				ClusterType: clusterType, Replicas: tc.replicas,
				AutomaticFailover: &sqlv1alpha1.AutomaticFailoverSpec{Enabled: !tc.noFailover},
			}}
			current, _ := resolvePrimary(tc.observations)
			got := nextRolloutStep(ag, tc.pods, tc.observations, current)
			if got.Action != tc.want || got.Pod != tc.wantPod {
				t.Errorf("nextRolloutStep() = %+v, want action %d on %q", got, tc.want, tc.wantPod)
			}
		})
	}
}

func TestAGStatefulSetEnv(t *testing.T) {
	env := func(spec sqlv1alpha1.SQLServerAvailabilityGroupSpec) map[string][]string {
		ag := &sqlv1alpha1.SQLServerAvailabilityGroup{Spec: spec}
		values := map[string][]string{}
		r := &SQLServerAvailabilityGroupReconciler{}
		for _, e := range r.buildAGStatefulSet(ag).Spec.Template.Spec.Containers[0].Env {
			values[e.Name] = append(values[e.Name], e.Value)
		}
		return values
	}

	if got := env(sqlv1alpha1.SQLServerAvailabilityGroupSpec{AGName: "AG1"}); got["TZ"] != nil {
		t.Errorf("TZ = %v without spec.timezone, want it unset", got["TZ"])
	}
	got := env(sqlv1alpha1.SQLServerAvailabilityGroupSpec{
		AGName: "AG1", Timezone: "Europe/Berlin",
		AdditionalEnvVars: []corev1.EnvVar{{Name: "MSSQL_LCID", Value: "1031"}, {Name: "AG_NAME", Value: "other"}},
	})
	for name, want := range map[string]string{"TZ": "Europe/Berlin", "MSSQL_LCID": "1031", "AG_NAME": "AG1"} {
		if len(got[name]) != 1 || got[name][0] != want {
			t.Errorf("%s = %v, want exactly [%s]", name, got[name], want)
		}
	}
}

func TestSecondaryIsHealthyWithoutDatabases(t *testing.T) {
	o := replicaObservation{Pod: "ag-1", Reachable: true, LocalReplicaState: sqlutil.LocalReplicaState{
		Role: agRoleSecondary, Health: "NOT_HEALTHY", Connected: true, FailoverReady: true}}
	if !secondaryIsHealthy(sqlv1alpha1.AGReplicaSpec{AvailabilityMode: sqlv1alpha1.SynchronousCommit}, o) {
		t.Error("an AG without databases must not block a rollout")
	}
}
