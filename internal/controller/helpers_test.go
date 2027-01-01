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
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
	"github.com/anocentino/sql-on-k8s-operator/internal/sqlutil"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TestReadinessProbeScript guards the storage-failure detection contract: the
// readiness probe must gate on the local PRIMARY role, must look for the
// database states that storage loss produces, and must keep the same
// pipefail/sentinel hardening as the liveness probe.
func TestReadinessProbeScript(t *testing.T) {
	for _, want := range []string{
		"set -o pipefail",
		"-b -l 5 -t 5",
		"rs.is_local = 1",
		"rs.role_desc = 'PRIMARY'",
		"'SUSPECT'", "'RECOVERY_PENDING'", "'OFFLINE'", "'EMERGENCY'",
		"grep -q '^PROBEOK$'",
	} {
		if !strings.Contains(readinessProbeScript, want) {
			t.Errorf("readinessProbeScript missing %q", want)
		}
	}
	if strings.Contains(probeScript, "sys.databases") {
		t.Error("liveness probeScript must not check database state (restart would not fix storage)")
	}
}

// TestShouldSetFailoverBlocked guards the timing contract shared by both 41142
// call sites (reconcileFailover's NotReady timer and failoverHeadlessAG): a
// single rejection must not trip FailoverBlocked, but a primary failure stuck
// well past threshold+grace must.
func TestShouldSetFailoverBlocked(t *testing.T) {
	since := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name string
		af   *sqlv1alpha1.AutomaticFailoverSpec
		now  time.Time
		want bool
	}{
		{
			name: "just past default threshold is not stuck",
			af:   nil,
			now:  since.Add(35 * time.Second),
			want: false,
		},
		{
			name: "default threshold + grace period exactly is not stuck",
			af:   nil,
			now:  since.Add(30*time.Second + failoverBlockedGracePeriod),
			want: false,
		},
		{
			name: "default threshold + grace period + 1s is stuck",
			af:   nil,
			now:  since.Add(30*time.Second + failoverBlockedGracePeriod + time.Second),
			want: true,
		},
		{
			name: "custom threshold is honored",
			af:   &sqlv1alpha1.AutomaticFailoverSpec{FailoverThresholdSeconds: 120},
			now:  since.Add(120*time.Second + failoverBlockedGracePeriod + time.Second),
			want: true,
		},
		{
			name: "custom threshold not yet exceeded",
			af:   &sqlv1alpha1.AutomaticFailoverSpec{FailoverThresholdSeconds: 120},
			now:  since.Add(60 * time.Second),
			want: false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldSetFailoverBlocked(tc.af, since, tc.now); got != tc.want {
				t.Errorf("shouldSetFailoverBlocked() = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestClearFailoverBlockedCondition ensures clearing always produces status=False
// regardless of prior condition state, and preserves the caller-supplied reason.
func TestClearFailoverBlockedCondition(t *testing.T) {
	ag := &sqlv1alpha1.SQLServerAvailabilityGroup{
		Status: sqlv1alpha1.SQLServerAvailabilityGroupStatus{
			Conditions: []metav1.Condition{{
				Type:   "FailoverBlocked",
				Status: metav1.ConditionTrue,
				Reason: "AllCandidatesUnsynchronized",
			}},
		},
	}
	clearFailoverBlockedCondition(ag, "FailoverSucceeded")
	cond := apimeta.FindStatusCondition(ag.Status.Conditions, "FailoverBlocked")
	if cond == nil {
		t.Fatal("FailoverBlocked condition not found after clear")
	}
	if cond.Status != metav1.ConditionFalse {
		t.Errorf("Status = %v, want False", cond.Status)
	}
	if cond.Reason != "FailoverSucceeded" {
		t.Errorf("Reason = %q, want %q", cond.Reason, "FailoverSucceeded")
	}
}

func TestInstanceProbeScript(t *testing.T) {
	const sqlcmdPath = "/opt/mssql-tools18/bin/sqlcmd"
	tests := []struct {
		name, stub, port string
		wantOK           bool
	}{
		{"healthy", `echo PROBEOK`, "", true},
		{"uses the default port", `[ "$2" = "localhost,1433" ] && echo PROBEOK`, "", true},
		{"uses a custom port", `[ "$2" = "localhost,1500" ] && echo PROBEOK`, "1500", true},
		{"login timeout on stderr", `echo "ODBC Driver 18: Timeout error [258]" >&2; exit 1`, "", false},
		{"error text on stdout", `echo "Msg 701, Level 17, State 123"; exit 1`, "", false},
		{"non-zero exit after the sentinel", `echo PROBEOK; exit 1`, "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stub := filepath.Join(t.TempDir(), "sqlcmd")
			if err := os.WriteFile(stub, []byte("#!/bin/bash\n"+tc.stub+"\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			script := strings.ReplaceAll(instanceProbeScript, sqlcmdPath, stub)
			cmd := exec.Command("/bin/bash", "-c", script)
			cmd.Env = append(os.Environ(), "MSSQL_SA_PASSWORD=x", "MSSQL_TCP_PORT="+tc.port)
			if err := cmd.Run(); (err == nil) != tc.wantOK {
				t.Errorf("probe error = %v, want success = %v", err, tc.wantOK)
			}
		})
	}
}

func TestPreStopScript(t *testing.T) {
	const stub = `#!/bin/bash
while [ $# -gt 0 ]; do case "$1" in -S) server=$2; shift;; -Q) query=$2; shift;; esac; shift; done
case "$query" in
  *"SELECT role"*) echo "$STUB_ROLE"; exit 0;;
  *"TOP 1"*) echo "$STUB_TARGET"; exit 0;;
  *"HADR SUSPEND"*) action=suspend;;
  "SELECT 1") action=check;;
  *OFFLINE*) action=offline;;
  *FAILOVER*) action=promote;;
  SHUTDOWN) action=shutdown;;
esac
echo "$action@${server%%.*}" >> "$STUB_LOG"
[ "$action@${server%%.*}" != "$STUB_FAIL" ]
`
	tests := []struct {
		name, role, target, fail, agName string
		want                             []string
	}{
		{name: "secondary is suspended before it shuts down", role: "2", want: []string{"suspend@localhost", "shutdown@localhost"}},
		{name: "primary without a target only shuts down", role: "1", want: []string{"shutdown@localhost"}},
		{name: "primary goes offline before the target is promoted", role: "1", target: "ag-1",
			want: []string{"check@ag-1", "offline@localhost", "promote@ag-1", "shutdown@localhost"}},
		{name: "unreachable target leaves the primary online", role: "1", target: "ag-1", fail: "check@ag-1",
			want: []string{"check@ag-1", "shutdown@localhost"}},
		{name: "rejected failover returns the primary to service", role: "1", target: "ag-1", fail: "promote@ag-1",
			want: []string{"check@ag-1", "offline@localhost", "promote@ag-1", "promote@localhost", "shutdown@localhost"}},
		{name: "invalid AG name never reaches T-SQL", role: "1", target: "ag-1", agName: "AG1] OFFLINE; --",
			want: []string{"shutdown@localhost"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			sqlcmd, logFile := filepath.Join(dir, "sqlcmd"), filepath.Join(dir, "log")
			if err := os.WriteFile(sqlcmd, []byte(stub), 0o700); err != nil {
				t.Fatal(err)
			}
			agName := tc.agName
			if agName == "" {
				agName = "AG1"
			}
			cmd := exec.Command("/bin/bash", "-c", strings.ReplaceAll(preStopScript, "/opt/mssql-tools18/bin/sqlcmd", sqlcmd))
			cmd.Env = append(os.Environ(), "MSSQL_SA_PASSWORD=x", "HOSTNAME=ag-0", "AG_NAME="+agName,
				"STUB_ROLE="+tc.role, "STUB_TARGET="+tc.target, "STUB_FAIL="+tc.fail, "STUB_LOG="+logFile)
			if err := cmd.Run(); err != nil {
				t.Fatalf("preStop must always succeed: %v", err)
			}
			out, err := os.ReadFile(logFile)
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Fields(string(out)); !slices.Equal(got, tc.want) {
				t.Errorf("actions = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestIsDataPVCFor(t *testing.T) {
	tests := []struct {
		pvc, cr string
		want    bool
	}{
		{"mssql-data-mssql-0", "mssql", true},
		{"mssql-data-mssql-ag-12", "mssql-ag", true},
		{"mssql-data-mssql-ag-0", "mssql", false},
		{"mssql-data-mssql-1-0", "mssql", false},
		{"mssql-data-mssql-", "mssql", false},
		{"other-mssql-0", "mssql", false},
	}
	for _, tc := range tests {
		if got := isDataPVCFor(tc.pvc, tc.cr); got != tc.want {
			t.Errorf("isDataPVCFor(%q, %q) = %v, want %v", tc.pvc, tc.cr, got, tc.want)
		}
	}
}

func TestClearRecoveredReplicas(t *testing.T) {
	ag := &sqlv1alpha1.SQLServerAvailabilityGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "ag", Namespace: "ns"},
		Status: sqlv1alpha1.SQLServerAvailabilityGroupStatus{
			ReplicaStatuses: []sqlv1alpha1.AGReplicaStatus{
				{Name: "ag-0", SynchronizationState: agHealthy},
				{Name: "ag-1", SynchronizationState: agHealthy},
				{Name: "ag-2", SynchronizationState: ""},
			},
		},
	}
	r := &SQLServerAvailabilityGroupReconciler{}
	for _, pod := range []string{"ag-1", "ag-2"} {
		r.reseatFirstFailureTime.Store("ns/ag/"+pod+"/notSyncStuck", time.Now())
		r.recordBilateralRestart(ag, pod)
	}

	if r.clearRecoveredReplicas(ag, nil) {
		t.Error("allHealthy = true while ag-2 is unreachable")
	}
	if _, ok := r.reseatFirstFailureTime.Load("ns/ag/ag-1/notSyncStuck"); ok {
		t.Error("stuck timer survived recovery of ag-1")
	}
	if _, ok := r.reseatFirstFailureTime.Load(bilateralAttemptsKey(ag, "ag-1")); ok {
		t.Error("bilateral attempts survived recovery of ag-1")
	}
	if _, ok := r.reseatFirstFailureTime.Load(bilateralAttemptsKey(ag, "ag-2")); !ok {
		t.Error("bilateral attempts were reset for unreachable ag-2")
	}

	ag.Status.ReplicaStatuses[2].SynchronizationState = agHealthy
	if !r.clearRecoveredReplicas(ag, nil) {
		t.Error("allHealthy = false when every replica is HEALTHY")
	}
}

func TestRestartedAsPrimary(t *testing.T) {
	seen := time.Now().Truncate(time.Second)
	running := func(started time.Time) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "ag-0"}, Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{Name: containerName, State: corev1.ContainerState{
				Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(started)}}}}}}
	}
	notStarted := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "ag-0"}}
	for name, tc := range map[string]struct {
		clusterType sqlv1alpha1.AGClusterType
		seen        *metav1.Time
		pod         *corev1.Pod
		want        bool
	}{
		"restarted":               {sqlv1alpha1.AGClusterTypeExternal, &metav1.Time{Time: seen}, running(seen.Add(5 * time.Second)), true},
		"same process":            {sqlv1alpha1.AGClusterTypeExternal, &metav1.Time{Time: seen}, running(seen.Add(-time.Hour)), false},
		"replacement not started": {sqlv1alpha1.AGClusterTypeExternal, &metav1.Time{Time: seen}, notStarted, false},
		"never seen as primary":   {sqlv1alpha1.AGClusterTypeExternal, nil, running(seen), false},
		"no cluster manager":      {sqlv1alpha1.AGClusterTypeNone, &metav1.Time{Time: seen}, running(seen.Add(5 * time.Second)), false},
	} {
		ag := &sqlv1alpha1.SQLServerAvailabilityGroup{
			Spec:   sqlv1alpha1.SQLServerAvailabilityGroupSpec{ClusterType: tc.clusterType},
			Status: sqlv1alpha1.SQLServerAvailabilityGroupStatus{ReplicaStatuses: []sqlv1alpha1.AGReplicaStatus{{Name: "ag-0", LastSeenPrimary: tc.seen}}}}
		if got := restartedAsPrimary(ag, tc.pod); got != tc.want {
			t.Errorf("%s: restartedAsPrimary() = %v, want %v", name, got, tc.want)
		}
	}
}

func TestStartingUp(t *testing.T) {
	now := time.Now()
	pod := func(started, readyChanged time.Duration, ready corev1.ConditionStatus) *corev1.Pod {
		return &corev1.Pod{Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{Name: containerName, State: corev1.ContainerState{
				Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now.Add(-started))}}}},
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: ready,
				LastTransitionTime: metav1.NewTime(now.Add(-readyChanged))}},
		}}
	}
	for name, tc := range map[string]struct {
		pod  *corev1.Pod
		want bool
	}{
		"never Ready since it started":       {pod(40*time.Second, 50*time.Second, corev1.ConditionFalse), true},
		"never Ready, but for too long":      {pod(startupGrace, 2*startupGrace, corev1.ConditionFalse), false},
		"was Ready and failed":               {pod(80*time.Second, 5*time.Second, corev1.ConditionFalse), false},
		"Ready":                              {pod(80*time.Second, 5*time.Second, corev1.ConditionTrue), false},
		"container not running, no statuses": {&corev1.Pod{}, false},
	} {
		if got := startingUp(tc.pod, now); got != tc.want {
			t.Errorf("%s: startingUp() = %v, want %v", name, got, tc.want)
		}
	}
}

func TestResolvingPods(t *testing.T) {
	ag := &sqlv1alpha1.SQLServerAvailabilityGroup{ObjectMeta: metav1.ObjectMeta{Name: "ag"}}
	observations := []replicaObservation{
		{Pod: "ag-0", Reachable: true, LocalReplicaState: sqlutil.LocalReplicaState{Role: agRoleResolving}},
		{Pod: "ag-1", Reachable: true, LocalReplicaState: sqlutil.LocalReplicaState{Role: agRolePrimary}},
		{Pod: "ag-2", Reachable: true, LocalReplicaState: sqlutil.LocalReplicaState{Role: agRoleResolving}},
	}
	if got := resolvingPods(ag, "\n---\nag-2\n", observations); !slices.Equal(got, []string{"ag-2", "ag-0"}) {
		t.Errorf("resolvingPods() = %v, want each resolving replica once", got)
	}
}

func TestCopyCameFromSeed(t *testing.T) {
	copyAge := 10 * time.Minute
	for name, tc := range map[string]struct {
		seeds []time.Duration
		want  bool
	}{
		"seed started just before the copy":            {[]time.Duration{copyAge + 2*time.Second}, true},
		"an older seed started it, a newer one failed": {[]time.Duration{time.Minute, copyAge + time.Second}, true},
		"seeds only after the copy existed":            {[]time.Duration{time.Minute, 9 * time.Minute}, false},
		"seed long before the copy":                    {[]time.Duration{copyAge + time.Hour}, false},
		"primary has no history":                       {nil, false},
	} {
		if got := copyCameFromSeed(copyAge, tc.seeds); got != tc.want {
			t.Errorf("%s: copyCameFromSeed() = %v, want %v", name, got, tc.want)
		}
	}
}

func TestFollowsPrimary(t *testing.T) {
	healthy := observed("ag-1", agRoleSecondary, 1, true, true)
	healthy.Health, healthy.Databases = agHealthy, 1
	behind, disconnected := healthy, healthy
	behind.Health = "NOT_HEALTHY"
	disconnected.Connected = false
	for name, tc := range map[string]struct {
		o    replicaObservation
		want bool
	}{
		"synchronized":                    {healthy, true},
		"connected but behind":            {behind, false},
		"disconnected":                    {disconnected, false},
		"former primary after a restart":  {observed("ag-0", agRoleResolving, 1, true, false), false},
		"new primary":                     {observed("ag-2", agRolePrimary, 2, true, true), false},
		"unreachable":                     {replicaObservation{Pod: "ag-1"}, false},
		"connected, AG without databases": {observed("ag-1", agRoleSecondary, 1, true, true), true},
	} {
		if got := followsPrimary(tc.o); got != tc.want {
			t.Errorf("%s: followsPrimary() = %v, want %v", name, got, tc.want)
		}
	}
}

func TestHasHealthyPeer(t *testing.T) {
	ag := &sqlv1alpha1.SQLServerAvailabilityGroup{}
	ag.Status.ReplicaStatuses = []sqlv1alpha1.AGReplicaStatus{
		{Name: "ag-0", Role: agRolePrimary, SynchronizationState: agHealthy},
		{Name: "ag-1", Role: agRoleSecondary, SynchronizationState: agHealthy},
		{Name: "ag-2", Role: agRoleSecondary, SynchronizationState: "NOT_HEALTHY"},
	}
	if !hasHealthyPeer(ag, "ag-2") {
		t.Error("ag-1 is a healthy peer of ag-2")
	}
	if hasHealthyPeer(ag, "ag-1") {
		t.Error("neither the primary nor an unhealthy secondary counts as a healthy peer")
	}
}

func TestReseatDue(t *testing.T) {
	ag := &sqlv1alpha1.SQLServerAvailabilityGroup{ObjectMeta: metav1.ObjectMeta{Name: "ag", Namespace: "ns"}}
	r, now := &SQLServerAvailabilityGroupReconciler{}, time.Now()
	if !r.reseatDue(ag, "ag-1", now) {
		t.Error("the first re-seat must not wait")
	}
	r.reseatFirstFailureTime.Store(lastReseatKey(ag, "ag-1"), now)
	if r.reseatDue(ag, "ag-1", now.Add(reseatCooldown-time.Second)) {
		t.Error("a re-seat during the cooldown would restart the resynchronization")
	}
	if !r.reseatDue(ag, "ag-1", now.Add(reseatCooldown)) {
		t.Error("a replica that is still stuck after the cooldown must be re-seated")
	}
}

func TestPodNameForReplica(t *testing.T) {
	ag := &sqlv1alpha1.SQLServerAvailabilityGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "mssql-ag"},
	}
	for i, want := range []string{"mssql-ag-0", "mssql-ag-1", "mssql-ag-2"} {
		if got := podNameForReplica(ag, i); got != want {
			t.Errorf("podNameForReplica(%d) = %q, want %q", i, got, want)
		}
	}
}

func TestBuildMSSQLConfDeterministic(t *testing.T) {
	conf := map[string]string{
		"memory.memorylimitmb": "4096",
		"network.tcpport":      "1433",
		"memory.memorymodel":   "conventional",
		"hadr.hadrenabled":     "1",
		"toplevel":             "value",
	}
	first := buildMSSQLConf(conf)
	for range 20 {
		got := buildMSSQLConf(conf)
		if got != first {
			t.Fatalf("buildMSSQLConf output changed between invocations\nfirst:\n%s\ngot:\n%s", first, got)
		}
	}
}

func TestBuildMSSQLConfGroupsSections(t *testing.T) {
	conf := map[string]string{
		"memory.memorylimitmb": "4096",
		"network.tcpport":      "1433",
		"memory.memorymodel":   "conventional",
	}
	got := buildMSSQLConf(conf)
	// Basic sanity: both [memory] and [network] headers must appear.
	for _, header := range []string{"[memory]", "[network]"} {
		if !containsLine(got, header) {
			t.Errorf("expected header %q in:\n%s", header, got)
		}
	}
}

func containsLine(s, needle string) bool {
	return slices.Contains(split(s, '\n'), needle)
}

func split(s string, sep byte) []string {
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == sep {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	out = append(out, s[start:])
	return out
}
