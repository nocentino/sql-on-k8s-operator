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

package sqlutil

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func TestSanitizeIdentifier(t *testing.T) {
	cases := []struct {
		in        string
		want      string
		wantPanic bool
	}{
		{"ag0", "[ag0]", false},
		{"MyAG", "[MyAG]", false},
		{"_under", "[_under]", false},
		{"a_b_1", "[a_b_1]", false},
		{"", "", true},
		{"1bad", "", true},
		{"has-dash", "", true},
		{"has space", "", true},
		{"has]bracket", "", true},
		{"has;semicolon", "", true},
		{"'quote", "", true},
	}
	for _, tc := range cases {
		t.Run(tc.in, func(t *testing.T) {
			defer func() {
				r := recover()
				if tc.wantPanic && r == nil {
					t.Fatalf("expected panic for %q, got none", tc.in)
				}
				if !tc.wantPanic && r != nil {
					t.Fatalf("unexpected panic for %q: %v", tc.in, r)
				}
			}()
			got := sanitizeIdentifier(tc.in)
			if !tc.wantPanic && got != tc.want {
				t.Fatalf("sanitizeIdentifier(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestQuoteBracketIdentifier(t *testing.T) {
	cases := []struct{ in, want string }{
		{"TPCC-5G", "[TPCC-5G]"},
		{"has]bracket", "[has]]bracket]"},
		{"multi]]brackets]", "[multi]]]]brackets]]]"},
		{"", "[]"},
	}
	for _, tc := range cases {
		if got := quoteBracketIdentifier(tc.in); got != tc.want {
			t.Errorf("quoteBracketIdentifier(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestEscapeSQLString(t *testing.T) {
	cases := []struct{ in, want string }{
		{"simple", "simple"},
		{"it's", "it''s"},
		{"a''b", "a''''b"},
		{"", ""},
	}
	for _, tc := range cases {
		if got := escapeSQLString(tc.in); got != tc.want {
			t.Errorf("escapeSQLString(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestFailoverSQLIsSafe(t *testing.T) {
	got := FailoverSQL("MyAG")
	if !strings.Contains(got, "[MyAG]") {
		t.Errorf("expected bracket-quoted AG name in output, got: %s", got)
	}
	if !strings.Contains(got, "external_cluster") {
		t.Errorf("expected session context in output, got: %s", got)
	}
}

func TestRequiredSyncSecondariesSQL(t *testing.T) {
	get := RequiredSyncSecondariesSQL("My'AG")
	if !strings.Contains(get, "name = 'My''AG'") {
		t.Errorf("expected escaped AG name in query, got: %s", get)
	}
	set := SetRequiredSyncSecondariesSQL("MyAG", 1)
	for _, want := range []string{"[MyAG]", "external_cluster", "REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1"} {
		if !strings.Contains(set, want) {
			t.Errorf("expected %q in output, got: %s", want, set)
		}
	}
}

func TestCreateEndpointSQLInterpolation(t *testing.T) {
	got := CreateEndpointSQL("AGEP", "cert_mssql_ag_0", 5022)
	if !strings.Contains(got, "[AGEP]") {
		t.Errorf("missing endpoint bracket-quote: %s", got)
	}
	if !strings.Contains(got, "[cert_mssql_ag_0]") {
		t.Errorf("missing cert bracket-quote: %s", got)
	}
	if !strings.Contains(got, "LISTENER_PORT = 5022") {
		t.Errorf("missing port: %s", got)
	}
}

func TestJoinDatabaseToAGAllowsHyphenatedDB(t *testing.T) {
	// Must not panic — hyphens are legal inside bracket-quoted SQL identifiers.
	got := JoinDatabaseToAGSQL("TPCC-5G", "ag0")
	if !strings.Contains(got, "[TPCC-5G]") {
		t.Errorf("expected bracket-quoted DB name, got: %s", got)
	}
	if !strings.Contains(got, "[ag0]") {
		t.Errorf("expected bracket-quoted AG name, got: %s", got)
	}
}

func TestActiveAutomaticSeedingSQL(t *testing.T) {
	sql := ActiveAutomaticSeedingSQL("AG1", "mssql-ag-1")
	for _, want := range []string{"'SEED|'", "s.ag_remote_replica_id", "N'CHECK_IF_SEEDING_NEEDED'", "N'CATCHUP'"} {
		if !strings.Contains(sql, want) {
			t.Errorf("ActiveAutomaticSeedingSQL missing %q", want)
		}
	}
	for _, invalid := range []string{"internal_state_desc", "s.replica_id", "s.database_id"} {
		if strings.Contains(sql, invalid) {
			t.Errorf("ActiveAutomaticSeedingSQL uses %q, which the view does not have", invalid)
		}
	}
}

func TestParseServerDiagnostics(t *testing.T) {
	got := parseServerDiagnostics("\nsystem|1\nresource|2\nquery_processing|3\nio_subsystem|2\n")
	if want := (ServerDiagnostics{System: true, Resource: true}); got != want {
		t.Errorf("parseServerDiagnostics() = %+v, want %+v", got, want)
	}
	if got := parseServerDiagnostics("io_subsystem|0\n"); !got.IOSubsystem {
		t.Error("an unknown I/O state must not count as a warning")
	}
}

func TestParseInterruptedSeed(t *testing.T) {
	if db, age, err := parseInterruptedSeed("\n---\nINTERRUPTED|my|db|90\n"); db != "my|db" || age != 90*time.Second || err != nil {
		t.Errorf("interrupted seed = %q, %v, %v", db, age, err)
	}
	if db, _, err := parseInterruptedSeed("\n---\nINTERRUPTED||0\n"); db != "" || err != nil {
		t.Errorf("no interrupted seed = %q, %v", db, err)
	}
	if _, _, err := parseInterruptedSeed(""); err == nil {
		t.Error("missing output must be an error")
	}
}

func TestDropInterruptedSeedSQLIsGuarded(t *testing.T) {
	got := DropInterruptedSeedSQL("it's]db")
	for _, want := range []string{"N'it''s]db'", "'RESTORING' AND replica_id IS NULL", "DROP DATABASE [it's]]db]"} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
}

func TestParseRevertProgress(t *testing.T) {
	if kb, reverting, err := parseRevertProgress("\n---\nREVERTING|1|208912\n"); kb != 208912 || !reverting || err != nil {
		t.Errorf("reverting replica = %d, %v, %v", kb, reverting, err)
	}
	if _, reverting, err := parseRevertProgress("\n---\nREVERTING|0|0\n"); reverting || err != nil {
		t.Errorf("idle replica = %v, %v", reverting, err)
	}
	if _, _, err := parseRevertProgress(""); err == nil {
		t.Error("missing output must be an error")
	}
}

func TestParseReplicaConfig(t *testing.T) {
	got, err := parseReplicaConfig("\n------\nCONFIG|ag-0|SYNCHRONOUS_COMMIT|ALL|CONNECTED\nCONFIG|ag-1|ASYNCHRONOUS_COMMIT|NO|DISCONNECTED\n")
	if err != nil || len(got) != 2 || !got["ag-0"].Connected || got["ag-1"] != (ReplicaConfig{"ASYNCHRONOUS_COMMIT", "NO", false}) {
		t.Errorf("parseReplicaConfig() = %+v, %v", got, err)
	}
	if _, err := parseReplicaConfig("\n------\n"); err == nil {
		t.Error("an empty result must be an error, not a request to add every replica")
	}
}

func TestParseResumedCount(t *testing.T) {
	if got, err := parseResumedCount("\n------\nRESUMED|2\n"); err != nil || got != 2 {
		t.Errorf("parseResumedCount() = %d, %v; want 2", got, err)
	}
	if _, err := parseResumedCount("------"); err == nil {
		t.Error("expected an error when the count is missing")
	}
	if !strings.Contains(ResumeAfterRestartSQL(), "'SUSPEND_FROM_RESTART'") {
		t.Error("databases suspended by an administrator must not be resumed")
	}
}

func TestParseLocalReplicaState(t *testing.T) {
	header := "\n----------\n"
	got, err := parseLocalReplicaState(header + "REPLICA|SECONDARY|HEALTHY|CONNECTED|8589934596|1|2|0042\n")
	want := LocalReplicaState{Role: "SECONDARY", Health: "HEALTHY", Connected: true, Sequence: 8589934596, FailoverReady: true, Databases: 2, HardenedLSN: "0042"}
	if err != nil || got != want {
		t.Errorf("parseLocalReplicaState() = %+v, %v; want %+v", got, err, want)
	}
	got, err = parseLocalReplicaState(header + "REPLICA|RESOLVING|NOT_HEALTHY|DISCONNECTED|1|0|1|0")
	if err != nil || got.Connected || got.FailoverReady {
		t.Errorf("DISCONNECTED replica parsed as %+v, %v", got, err)
	}
	if got, err = parseLocalReplicaState(header); err != nil || got != (LocalReplicaState{}) {
		t.Errorf("no rows parsed as %+v, %v; want the zero value", got, err)
	}
	if _, err = parseLocalReplicaState("REPLICA|PRIMARY|HEALTHY|CONNECTED|x|1|1|0"); err == nil {
		t.Error("expected an error for a malformed sequence number")
	}
}

func TestExecSQLReturnsWhenTheNodeIsGone(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer server.Close()
	defer close(release)
	config := &rest.Config{Host: server.URL}
	client, err := kubernetes.NewForConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := (&Executor{Client: client, RestConfig: config}).ExecSQL(ctx, "ns", "ag-0", "mssql", "", "SELECT 1"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("ExecSQL() error = %v, want a timeout", err)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("ExecSQL() returned after %v, want about 200ms", took)
	}
}

func TestIsDialError(t *testing.T) {
	if !isDialError(errors.New(`error dialing backend: proxy error from localhost:9443 while dialing 10.224.0.5:10250`)) {
		t.Error("a failed tunnel connection is a dial error")
	}
	if isDialError(nil) || isDialError(errors.New("command terminated with exit code 1")) {
		t.Error("a command that ran must not be repeated")
	}
}

func TestHasSQLError(t *testing.T) {
	t.Run("nil-err-stdout-match", func(t *testing.T) {
		res := ExecResult{Stdout: "Msg 41142, Level 16"}
		if !HasSQLError(res, nil, ErrCodeNotSynchronized) {
			t.Fatal("expected true when stdout contains the error code")
		}
	})
	t.Run("err-message-match", func(t *testing.T) {
		err := errors.New("exec failed: 41104 something")
		if !HasSQLError(ExecResult{}, err, ErrCodePreviousError) {
			t.Fatal("expected true when err message contains the code")
		}
	})
	t.Run("no-match", func(t *testing.T) {
		err := errors.New("connection timeout")
		if HasSQLError(ExecResult{Stdout: "boom"}, err, ErrCodeNotSynchronized) {
			t.Fatal("expected false when neither source contains the code")
		}
	})
	t.Run("nil-err-no-stdout", func(t *testing.T) {
		if HasSQLError(ExecResult{}, nil, ErrCodePreviousError) {
			t.Fatal("expected false when neither err nor stdout set")
		}
	})
}
