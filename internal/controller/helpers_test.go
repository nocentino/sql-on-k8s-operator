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
	"time"

	sqlv1alpha1 "github.com/anocentino/sql-on-k8s-operator/api/v1alpha1"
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
