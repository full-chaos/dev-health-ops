package workersctl

import (
	"bytes"
	"context"
	"testing"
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
