package checkgo_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

// Each row runs through `check_go.sh job-timeout` (job_go_test_timeout and its shardplan call) and through shardplan.JobTimeout:
// the exit code, the stdout and the refusal line of both are the row's.
func TestJobTimeoutEqualsTheShellFunction(t *testing.T) {
	t.Parallel()
	t0 := strconv.Itoa(jobDeadlineT0)
	const (
		noMinutes = "check_go.sh: job_go_test_timeout needs a whole number of minutes"
		noCapInCI = "check_go.sh: CHECK_GO_JOB_CAP_MIN is not set for a guarded step; the job must carry its own timeout-minutes as that env value, so the go test is not started"
		badCap    = "check_go.sh: CHECK_GO_JOB_CAP_MIN must be a whole number of minutes, got '2x'"
		exhausted = "check_go.sh: job time budget exhausted before this go test call (its limit is 22m): cap 25m, elapsed "
		kept      = "s, 3 min kept back; the call is not started"
	)
	for _, r := range []struct {
		name    string
		min     string
		cap     string
		start   string
		at      int64
		ci      bool
		wantOut string
		wantErr string
	}{
		{"no minutes", "", "", "", 0, false, "", noMinutes},
		{"minutes that are no number", "x", "", "", 0, false, "", noMinutes},
		{"minutes that are no number in CI with a bad cap", "x", "2x", "", 0, true, "", noMinutes},
		{"0 minutes without a cap", "0", "", "", 0, false, "0s", ""},
		{"1 minute without a cap", "1", "", "", 0, false, "60s", ""},
		{"no cap outside CI keeps the constant", "22", "", "", 0, false, "1320s", ""},
		{"no cap in CI refuses", "22", "", "", 0, true, "", noCapInCI},
		{"a cap that is no number", "22", "2x", t0, 0, false, "", badCap},
		{"a cap that is no number in CI", "22", "2x", t0, 0, true, "", badCap},
		{"a cap that is no number before a bad start", "22", "2x", "1x", 0, false, "", badCap},
		{"an empty start", "22", "25", "", 0, false, "", "check_go.sh: CHECK_GO_JOB_START is not a whole number of seconds (''); the go test is not started"},
		{"a start that is no number", "22", "25", "1x", 0, false, "", "check_go.sh: CHECK_GO_JOB_START is not a whole number of seconds ('1x'); the go test is not started"},
		{"remaining above the constant keeps the constant", "22", "60", t0, 60, false, "1320s", ""},
		{"remaining equal to the constant keeps it", "22", "25", t0, 0, false, "1320s", ""},
		{"remaining below the constant wins", "22", "25", t0, 600, false, "720s", ""},
		{"one second remaining", "22", "25", t0, 1319, false, "1s", ""},
		{"no second remaining refuses", "22", "25", t0, 1320, false, "", exhausted + "1320" + kept},
		{"a negative remaining refuses", "22", "25", t0, 1500, false, "", exhausted + "1500" + kept},
		{"0 minutes under a cap", "0", "25", t0, 0, false, "0s", ""},
		{"a 0 min cap refuses at once", "1", "0", t0, 0, false, "", "check_go.sh: job time budget exhausted before this go test call (its limit is 1m): cap 0m, elapsed 0" + kept},
		{"minutes with a leading zero", "010", "", "", 0, false, "", noMinutes},
		{"minutes 08", "08", "", "", 0, false, "", noMinutes},
		{"minutes over int64", "9223372036854775808", "", "", 0, false, "", noMinutes},
		{"a cap with a leading zero", "22", "025", t0, 0, false, "", "check_go.sh: CHECK_GO_JOB_CAP_MIN must be a whole number of minutes, got '025'"},
		{"a cap over int64", "22", "9223372036854775808", t0, 0, false, "", "check_go.sh: CHECK_GO_JOB_CAP_MIN must be a whole number of minutes, got '9223372036854775808'"},
	} {
		t.Run(r.name, func(t *testing.T) {
			t.Parallel()
			now := int64(jobDeadlineT0) + r.at
			// An empty clock leaves the start empty after job_budget_init: the one way the shell reaches an empty start.
			// A row with no cap reads the clock as the -now of the call only.
			clock := strconv.FormatInt(now, 10)
			if r.start == "" && r.cap != "" {
				clock = ""
			}
			clockFile := filepath.Join(t.TempDir(), "clock")
			if err := os.WriteFile(clockFile, []byte(clock), 0o644); err != nil {
				t.Fatal(err)
			}
			env := []string{"CHECK_GO_NOW_EPOCH_FILE=" + clockFile}
			if r.cap != "" {
				env = append(env, "CHECK_GO_JOB_CAP_MIN="+r.cap)
			}
			if r.start != "" {
				env = append(env, "CHECK_GO_JOB_START="+r.start)
			}
			if r.ci {
				env = append(env, "GITHUB_ACTIONS=true")
			}
			wantCode, wantErr := 0, ""
			if r.wantErr != "" {
				wantCode, wantErr = 2, r.wantErr+"\n"
			}
			code, out, errText := runJobTimeoutScript(t, env, r.min)
			if code != wantCode || out != r.wantOut || errText != wantErr {
				t.Errorf("job_go_test_timeout: rc %d stdout %q stderr %q; want rc %d stdout %q stderr %q", code, out, errText, wantCode, r.wantOut, wantErr)
			}
			goOut, err := shardplan.JobTimeout(r.min, r.cap, r.start, strconv.FormatInt(now, 10), r.ci)
			goCode, goErr := 0, ""
			if err != nil {
				goCode, goErr = 2, err.Error()+"\n"
			}
			if goCode != wantCode || goOut != r.wantOut || goErr != wantErr {
				t.Errorf("shardplan.JobTimeout: rc %d stdout %q refusal %q; want rc %d stdout %q refusal %q", goCode, goOut, goErr, wantCode, r.wantOut, wantErr)
			}
		})
	}
}

// scriptPart is the text of ci/check_go.sh from the first line that starts with start through the next end.
func scriptPart(t *testing.T, s, start, end string) string {
	t.Helper()
	i := strings.Index(s, "\n"+start)
	if i < 0 {
		t.Fatalf("%q not found in ci/check_go.sh", start)
	}
	j := strings.Index(s[i+1:], end)
	if j < 0 {
		t.Fatalf("no %q after %q in ci/check_go.sh", end, start)
	}
	return s[i+1 : i+1+j+len(end)]
}

// Each row runs through auth_race_timeout_min of ci/check_go.sh (its die and shardplan_bin, a race_weights_rows printing the
// row's rows, and AUTH_PACKAGES as the script sets it, or the row's own entries) and through shardplan.AuthRaceTimeoutMin: the
// exit code, the stdout and the refusal line of both are the row's.
func TestAuthRaceTimeoutMinEqualsTheShellFunction(t *testing.T) {
	t.Parallel()
	s := readText(t, scriptPath(t, "ci/check_go.sh"))
	die := scriptPart(t, s, "die() {", "\n}\n")
	planner := scriptPart(t, s, "SHARDPLAN_BIN=\"\"", "\n}\n") + "SHARDPLAN_BIN=" + strconv.Quote(cellShardplan(t)) + "\n"
	fn := scriptPart(t, s, "auth_race_timeout_min() {", "\n}\n")
	array := scriptPart(t, s, "AUTH_PACKAGES=(", "\n)\n")
	authPackages := strings.Fields(strings.TrimSuffix(strings.TrimPrefix(array, "AUTH_PACKAGES=("), ")\n"))
	if len(authPackages) < 5 || authPackages[2] != "./internal/auth/..." {
		t.Fatalf("AUTH_PACKAGES of ci/check_go.sh reads as %q", authPackages)
	}
	const noRow = "auth race: no race weight row under AUTH_PACKAGES in ci/go_race_weights.d; the go test -timeout has no source"
	exact := []string{"./internal/auth/authapi", "./internal/token/..."}
	for _, r := range []struct {
		name     string
		packages []string
		rows     []string
		wantOut  string
		wantErr  string
	}{
		{"the heaviest row sets it", nil, []string{"internal/auth/authapi\t800", "internal/auth/session\t100"}, "20", ""},
		{"a light row keeps the 10 min floor", nil, []string{"internal/auth/authapi\t100"}, "10", ""},
		{"the last weight on the floor", nil, []string{"internal/auth/authapi\t400"}, "10", ""},
		{"the first weight over the floor", nil, []string{"internal/auth/authapi\t401"}, "11", ""},
		{"a whole minute stays", nil, []string{"internal/auth/authapi\t440"}, "11", ""},
		{"one second over a minute rounds up", nil, []string{"internal/auth/authapi\t441"}, "12", ""},
		{"a dir entry covers the dir's own package", nil, []string{"internal/auth\t700"}, "18", ""},
		{"a dir entry covers every package below it", nil, []string{"internal/token/a/b\t1000"}, "25", ""},
		{"a dir entry stops at a path boundary", nil, []string{"internal/authx\t3000", "internal/auth/authapi\t480"}, "12", ""},
		{"an exact entry is its one package", exact, []string{"internal/auth/authapi\t600", "internal/auth/authapix\t3000", "internal/auth/authapi/sub\t2000"}, "15", ""},
		{"internal/auth/authapix is not under the exact internal/auth/authapi", []string{"./internal/auth/authapi"}, []string{"internal/auth/authapix\t3000"}, "", noRow},
		{"weights that are no whole seconds are skipped", nil, []string{"internal/auth/a\t2000.5", "internal/auth/a\tabc", "internal/auth/a\t 2000", "internal/auth/a\t2000\r", "internal/auth/b\t500"}, "13", ""},
		{"a third column is not the weight", nil, []string{"internal/auth/authapi\t800\t9999"}, "20", ""},
		{"rows under other packages only refuse", nil, []string{"internal/unrelated\t3000", "cmd/other\t900"}, "", noRow},
		{"a zero weight refuses", nil, []string{"internal/auth/authapi\t0"}, "", noRow},
		{"no row refuses", nil, nil, "", noRow},
	} {
		t.Run(r.name, func(t *testing.T) {
			t.Parallel()
			packages, arrayText := authPackages, array
			if r.packages != nil {
				packages, arrayText = r.packages, "AUTH_PACKAGES=("+strings.Join(r.packages, " ")+")\n"
			}
			rows := ""
			if len(r.rows) > 0 {
				rows = strings.Join(r.rows, "\n") + "\n"
			}
			script := "set -uo pipefail\n" + die + planner + "race_weights_rows() { printf '%s' \"${AUTH_ROWS}\"; }\n" + arrayText + fn + "auth_race_timeout_min\n"
			cmd := exec.Command("bash", "-c", script)
			cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "AUTH_ROWS=" + rows}
			var so, se strings.Builder
			cmd.Stdout, cmd.Stderr = &so, &se
			code := 0
			if err := cmd.Run(); err != nil {
				ee, ok := err.(*exec.ExitError)
				if !ok {
					t.Fatal(err)
				}
				code = ee.ExitCode()
			}
			wantCode, wantOut, wantErr := 0, r.wantOut+"\n", ""
			if r.wantErr != "" {
				wantCode, wantOut, wantErr = 2, "", "ERROR: "+r.wantErr+"\n"
			}
			if code != wantCode || so.String() != wantOut || se.String() != wantErr {
				t.Errorf("auth_race_timeout_min: rc %d stdout %q stderr %q; want rc %d stdout %q stderr %q", code, so.String(), se.String(), wantCode, wantOut, wantErr)
			}
			got, err := shardplan.AuthRaceTimeoutMin(strings.NewReader(rows), packages)
			goOut, goErr := strconv.Itoa(got)+"\n", ""
			if err != nil {
				goOut, goErr = "", "ERROR: "+err.Error()+"\n"
			}
			if goOut != wantOut || goErr != wantErr {
				t.Errorf("shardplan.AuthRaceTimeoutMin: stdout %q refusal %q; want stdout %q refusal %q", goOut, goErr, wantOut, wantErr)
			}
		})
	}
}
