package shardplan_test

import (
	"errors"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/full-chaos/dev-health-ops/internal/cigates/shardplan"
)

func TestJobTimeoutKeepsTheConstantUnderTheBudgetAndRefusesWithTheShellLines(t *testing.T) {
	t.Parallel()
	const t0 = 1700000000
	for _, tc := range []struct {
		name, min, cap, start string
		now                   int64
		ci                    bool
		want, wantErr         string
	}{
		{"no cap outside CI keeps the constant", "22", "", "", t0, false, "1320s", ""},
		{"no cap in CI refuses", "22", "", "", t0, true, "", "check_go.sh: CHECK_GO_JOB_CAP_MIN is not set for a guarded step; the job must carry its own timeout-minutes as that env value, so the go test is not started"},
		{"the constant is read first", "2m", "x", "x", t0, true, "", "check_go.sh: job_go_test_timeout needs a whole number of minutes"},
		{"then the cap", "22", "25m", "x", t0, false, "", "check_go.sh: CHECK_GO_JOB_CAP_MIN must be a whole number of minutes, got '25m'"},
		{"then the start", "22", "25", "", t0, false, "", "check_go.sh: CHECK_GO_JOB_START is not a whole number of seconds (''); the go test is not started"},
		{"a budget above the constant keeps the constant", "22", "60", "1700000000", t0 + 60, false, "1320s", ""},
		{"a budget below the constant wins", "22", "25", "1700000000", t0 + 600, false, "720s", ""},
		{"one second left is one second", "22", "25", "1700000000", t0 + 1319, false, "1s", ""},
		{"no second left refuses", "22", "25", "1700000000", t0 + 1320, false, "", "check_go.sh: job time budget exhausted before this go test call (its limit is 22m): cap 25m, elapsed 1320s, 3 min kept back; the call is not started"},
		{"a negative budget names the elapsed seconds", "5", "25", "1700000000", t0 + 2000, false, "", "check_go.sh: job time budget exhausted before this go test call (its limit is 5m): cap 25m, elapsed 2000s, 3 min kept back; the call is not started"},
		{"minutes 010 refuses", "010", "", "", t0, false, "", "check_go.sh: job_go_test_timeout needs a whole number of minutes"},
		{"minutes 08 refuses", "08", "", "", t0, false, "", "check_go.sh: job_go_test_timeout needs a whole number of minutes"},
		{"minutes over int64 refuses", "9223372036854775808", "", "", t0, false, "", "check_go.sh: job_go_test_timeout needs a whole number of minutes"},
		{"cap 025 refuses", "22", "025", "1700000000", t0, false, "", "check_go.sh: CHECK_GO_JOB_CAP_MIN must be a whole number of minutes, got '025'"},
		{"cap over int64 refuses", "22", "9223372036854775808", "1700000000", t0, false, "", "check_go.sh: CHECK_GO_JOB_CAP_MIN must be a whole number of minutes, got '9223372036854775808'"},
		{"0 minutes alone is a whole number", "0", "", "", t0, false, "0s", ""},
		{"a 0 min cap alone is a whole number", "1", "0", "1700000000", t0, false, "", "check_go.sh: job time budget exhausted before this go test call (its limit is 1m): cap 0m, elapsed 0s, 3 min kept back; the call is not started"},
	} {
		got, err := shardplan.JobTimeout(tc.min, tc.cap, tc.start, strconv.FormatInt(tc.now, 10), tc.ci)
		gotErr := ""
		if err != nil {
			gotErr = err.Error()
		}
		if got != tc.want || gotErr != tc.wantErr {
			t.Errorf("%s: %q, error %q; want %q, error %q", tc.name, got, gotErr, tc.want, tc.wantErr)
		}
	}
}

func TestJobTimeoutChecksTheClockAfterTheOtherInputs(t *testing.T) {
	t.Parallel()
	const badClock = "check_go.sh: the clock now is not a whole number of seconds ('x'); the go test is not started"
	for _, tc := range []struct {
		name, min, cap, start, now string
		ci                         bool
		wantErr                    string
	}{
		{"a bad clock without a cap", "22", "", "", "x", false, badClock},
		{"a bad clock under a cap", "22", "25", "1700000000", "x", false, badClock},
		{"the minutes first", "x", "25", "1700000000", "x", false, "check_go.sh: job_go_test_timeout needs a whole number of minutes"},
		{"no cap in CI first", "22", "", "", "x", true, "check_go.sh: CHECK_GO_JOB_CAP_MIN is not set for a guarded step; the job must carry its own timeout-minutes as that env value, so the go test is not started"},
		{"the start first", "22", "25", "", "", false, "check_go.sh: CHECK_GO_JOB_START is not a whole number of seconds (''); the go test is not started"},
		{"a clock over int64", "22", "", "", "9223372036854775808", false, "check_go.sh: the clock now is not a whole number of seconds ('9223372036854775808'); the go test is not started"},
	} {
		if got, err := shardplan.JobTimeout(tc.min, tc.cap, tc.start, tc.now, tc.ci); err == nil || err.Error() != tc.wantErr {
			t.Errorf("%s: %q (%v), want the refusal %q", tc.name, got, err, tc.wantErr)
		}
	}
}

func TestAuthRaceTimeoutMinTakesTheHeaviestRowUnderTheAuthPackages(t *testing.T) {
	t.Parallel()
	dirs := []string{"./internal/auth/...", "./internal/token/..."}
	for _, tc := range []struct {
		name     string
		rows     string
		packages []string
		want     int
	}{
		{"the heaviest row times 1.5", "internal/auth/authapi\t800\ninternal/auth/session\t100\n", dirs, 20},
		{"the 10 min floor", "internal/auth/authapi\t100\n", dirs, 10},
		{"rounded up", "internal/auth/authapi\t441\n", dirs, 12},
		{"a whole minute stays", "internal/auth/authapi\t440\n", dirs, 11},
		{"a dir entry covers the dir itself", "internal/token\t800", dirs, 20},
		{"a dir entry stops at a path boundary", "internal/authx\t3000\ninternal/auth/a\t480\n", dirs, 12},
		{"a plain entry is its one package", "internal/auth/authapi\t600\ninternal/auth/authapix\t3000\ninternal/auth/authapi/sub\t2000\n", []string{"./internal/auth/authapi"}, 15},
		{"only whole seconds count", "internal/auth/a\t2000.5\ninternal/auth/a\t 2000\ninternal/auth/a\t2000\r\ninternal/auth/b\t500\textra\n", dirs, 13},
	} {
		got, err := shardplan.AuthRaceTimeoutMin(strings.NewReader(tc.rows), tc.packages)
		if err != nil || got != tc.want {
			t.Errorf("%s: %d (%v), want %d", tc.name, got, err, tc.want)
		}
	}
}

func TestAuthRaceTimeoutMinRefusesWithoutARowUnderTheAuthPackages(t *testing.T) {
	t.Parallel()
	const want = "auth race: no race weight row under AUTH_PACKAGES in ci/go_race_weights.d; the go test -timeout has no source"
	for _, rows := range []string{"", "internal/unrelated\t3000\n", "internal/auth/authapi\t0\n", "internal/auth/authapix\t3000\n"} {
		if got, err := shardplan.AuthRaceTimeoutMin(strings.NewReader(rows), []string{"./internal/auth/authapi"}); err == nil || err.Error() != want {
			t.Errorf("rows %q: %d (%v), want the refusal %q", rows, got, err, want)
		}
	}
	read := errors.New("read failed")
	if _, err := shardplan.AuthRaceTimeoutMin(iotest.ErrReader(read), []string{"./internal/auth/..."}); !errors.Is(err, read) {
		t.Errorf("a failed read: %v, want %v", err, read)
	}
}
