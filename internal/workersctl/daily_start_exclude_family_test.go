package workersctl

import (
	"bytes"
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/daily"
)

const backendUnavailableJSON = "{\"error\":{\"code\":\"operator_backend_unavailable\"}}\n"

// --exclude-family testops_test is a valid request (CHAOS-13902): it reaches the backend check, with or without a rerun tag.
func TestDispatchMetricsDailyStartWithExcludeFamilyTestopsTestReachesTheBackend(t *testing.T) {
	for name, extra := range map[string][]string{
		"exclude only":             {"--exclude-family", "testops_test"},
		"exclude with a rerun tag": {"--exclude-family", "testops_test", "--rerun-tag", "fix-1"},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			args := append([]string{"daily-start", "--org", "00000000-0000-4000-8000-000000000001", "--day", "2026-08-01",
				"--reason", "operator_test", "--correlation-id", "corr-1"}, extra...)
			code := dispatchMetrics(context.Background(), &operatorRuntime{}, args, &stdout, &stderr)
			if code != 1 || stderr.String() != backendUnavailableJSON {
				t.Fatalf("code=%d stdout=%q stderr=%q, want the backend check", code, stdout.String(), stderr.String())
			}
		})
	}
}

// The set of excludable families is closed: only testops_test, once.
func TestDispatchMetricsDailyStartRefusesAnyOtherExcludeFamily(t *testing.T) {
	for name, extra := range map[string][]string{
		"empty":            {"--exclude-family", ""},
		"testops_risk":     {"--exclude-family", "testops_risk"},
		"cicd":             {"--exclude-family", "cicd"},
		"a list":           {"--exclude-family", "testops_test,cicd"},
		"testops_test x 2": {"--exclude-family", "testops_test", "--exclude-family", "testops_test"},
	} {
		t.Run(name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			args := append([]string{"daily-start", "--org", "00000000-0000-4000-8000-000000000001", "--day", "2026-08-01",
				"--reason", "operator_test", "--correlation-id", "corr-1"}, extra...)
			code := dispatchMetrics(context.Background(), &operatorRuntime{}, args, &stdout, &stderr)
			if code != 2 || stderr.String() != invalidRequestJSON {
				t.Fatalf("code=%d stdout=%q stderr=%q, want invalid_request", code, stdout.String(), stderr.String())
			}
		})
	}
}

// The exclusion is part of every day's generation of the window, with or without a rerun tag.
func TestStartDailyDaysPutsTheExclusionIntoEveryGeneration(t *testing.T) {
	const org = "00000000-0000-4000-8000-000000000001"
	repos := []daily.RepositoryID{"00000000-0000-4000-8000-000000000002"}
	from, to := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 8, 3, 0, 0, 0, 0, time.UTC)
	for _, tag := range []string{"", "fix-1"} {
		starter := &recordingDailyStarter{}
		if _, err := startDailyDaysExcluding(context.Background(), starter, nil, org, from, to, repos, tag, tag != "", true); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(starter.days, []string{"2026-08-01", "2026-08-02", "2026-08-03"}) {
			t.Fatalf("tag %q: days = %v", tag, starter.days)
		}
		for i, day := range starter.days {
			if want := daily.ManualDailyExcludeTestopsTestGeneration(org, day, repos, tag); starter.generations[i] != want {
				t.Errorf("tag %q: generation of %s = %q, want %q", tag, day, starter.generations[i], want)
			}
			if starter.generations[i] == daily.ManualDailyRerunGeneration(org, day, repos, tag) {
				t.Errorf("tag %q: the exclusion did not change the generation of %s", tag, day)
			}
		}
	}
}
