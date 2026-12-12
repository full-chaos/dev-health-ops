package main

import (
	"path/filepath"
	"testing"
)

func TestTheJobTimeoutVerbPrintsTheTimeoutOrTheRefusalLine(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		args      []string
		out, errs string
		code      int
	}{
		{[]string{"-min", "22", "-now", "1700000000", "-ci", "0"}, "1320s\n", "", 0},
		{[]string{"-min", "22", "-now", "1700000000", "-ci", "1"}, "", "check_go.sh: CHECK_GO_JOB_CAP_MIN is not set for a guarded step; the job must carry its own timeout-minutes as that env value, so the go test is not started\n", 2},
		{[]string{"-min", "22", "-cap", "25", "-start", "1700000000", "-now", "1700000600", "-ci", "1"}, "720s\n", "", 0},
		{[]string{"-min", "22", "-cap", "25", "-start", "1700000000", "-now", "1700001320", "-ci", "0"}, "", "check_go.sh: job time budget exhausted before this go test call (its limit is 22m): cap 25m, elapsed 1320s, 3 min kept back; the call is not started\n", 2},
		{[]string{"-min", "x", "-now", "1700000000", "-ci", "0"}, "", "check_go.sh: job_go_test_timeout needs a whole number of minutes\n", 2},
	} {
		out, errs, code := runVerb(t, "", append([]string{"job-timeout"}, tc.args...)...)
		if out != tc.out || errs != tc.errs || code != tc.code {
			t.Errorf("%q: stdout %q, stderr %q, exit %d; want %q, %q, %d", tc.args, out, errs, code, tc.out, tc.errs, tc.code)
		}
	}
}

func TestJobTimeoutWithNoNowRefuses(t *testing.T) {
	t.Parallel()
	out, errs, code := runVerb(t, "", "job-timeout", "-min", "22", "-cap", "25", "-start", "1700000000", "-ci", "0")
	if want := "shardplan job-timeout: -now is required\n"; out != "" || errs != want || code != 2 {
		t.Errorf("stdout %q, stderr %q, exit %d; want the usage line %q and exit 2", out, errs, code, want)
	}
}

func TestTheAuthRaceTimeoutVerbPrintsMinutesOrTheDieLine(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	rows := writeFile(t, dir, "rows.tsv", "internal/auth/authapi\t800\ninternal/auth/authapix\t3000\ninternal/token/x\t100\n")
	out, errs, code := runVerb(t, "", "auth-race-timeout", "-weights", rows, "-packages", "./internal/auth/authapi ./internal/token/...")
	if out != "20\n" || errs != "" || code != 0 {
		t.Errorf("stdout %q, stderr %q, exit %d; want 20 from the authapi row", out, errs, code)
	}
	out, errs, code = runVerb(t, "", "auth-race-timeout", "-weights", rows, "-packages", "./internal/other/...")
	if want := "ERROR: auth race: no race weight row under AUTH_PACKAGES in ci/go_race_weights.d; the go test -timeout has no source\n"; out != "" || errs != want || code != 2 {
		t.Errorf("no row: stdout %q, stderr %q, exit %d; want the die line %q and exit 2", out, errs, code, want)
	}
}

func TestAWrongTimeoutCallExitsTwo(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{
		{"job-timeout", "-min", "22"},
		{"job-timeout", "-min", "22", "-ci", "2"},
		{"job-timeout", "-min", "22", "-ci", "0", "-now", "soon"},
		{"job-timeout", "-min", "22", "-ci", "0", "extra"},
		{"auth-race-timeout", "-packages", "./internal/auth/..."},
		{"auth-race-timeout", "-weights", filepath.Join(t.TempDir(), "none.tsv"), "-packages", "./internal/auth/..."},
	} {
		if out, errs, code := runVerb(t, "", args...); code != 2 || out != "" || errs == "" {
			t.Errorf("%q: stdout %q, stderr %q, exit %d; want exit 2 and a message", args, out, errs, code)
		}
	}
}
