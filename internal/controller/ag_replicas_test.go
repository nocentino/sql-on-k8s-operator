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
	"strings"
	"testing"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
	"github.com/anocentino/sql-on-k8s-operator/internal/sqlutil"
)

func TestPlanReplicas(t *testing.T) {
	ag := bootstrapAGFixture(sqlv1alpha1.AGClusterTypeExternal)
	ag.Spec.AGName = "AG1"
	sync := sqlutil.ReplicaConfig{AvailabilityMode: "SYNCHRONOUS_COMMIT", AllowConnections: "NO"}

	if got := planReplicas(ag, map[string]sqlutil.ReplicaConfig{"ag-0": sync, "ag-1": sync}); len(got.Add) != 0 || len(got.Modify) != 0 {
		t.Errorf("unchanged replicas planned %+v, want nothing", got)
	}
	if got := planReplicas(ag, map[string]sqlutil.ReplicaConfig{"ag-0": sync}); !slices.Equal(got.Add, []int{1}) || len(got.Modify) != 0 {
		t.Errorf("new replica planned %+v, want index 1 added", got)
	}

	ag.Spec.Replicas[1].AvailabilityMode = sqlv1alpha1.AsynchronousCommit
	ag.Spec.Replicas[1].ReadableSecondary = true
	got := planReplicas(ag, map[string]sqlutil.ReplicaConfig{"ag-0": sync, "ag-1": sync})
	statements := strings.Join(got.Modify, "\n")
	if len(got.Add) != 0 || len(got.Modify) != 2 ||
		!strings.Contains(statements, "AVAILABILITY_MODE = ASYNCHRONOUS_COMMIT") ||
		!strings.Contains(statements, "ALLOW_CONNECTIONS = ALL") || strings.Contains(statements, "ag-0") {
		t.Errorf("changed replica planned %+v, want both settings updated on ag-1 only", got)
	}
}

func TestConfigChangeRestartsPods(t *testing.T) {
	r, ag := &SQLServerAvailabilityGroupReconciler{}, bootstrapAGFixture(sqlv1alpha1.AGClusterTypeExternal)
	hash := func() string { return r.buildAGStatefulSet(ag).Spec.Template.Annotations[configHashAnnotation] }
	before := hash()
	if before == "" || before != hash() {
		t.Fatalf("config hash %q must be set and stable", before)
	}
	ag.Spec.MSSQLConf = map[string]string{"memory.memorylimitmb": "4096"}
	if hash() == before {
		t.Error("changing mssqlConf must change the pod template")
	}
}
