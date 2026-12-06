package devhealth_test

import (
	"reflect"
	"strings"
	"testing"
)

// ackJobs returns the args of every rendered Job that passes the grant-narrowing
// acknowledgement, by Job name.
func ackJobs(t *testing.T, docs []map[string]any) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	for _, doc := range docs {
		if doc["kind"] != "Job" {
			continue
		}
		args := jobArgs(t, doc)
		for _, a := range args {
			if strings.HasPrefix(a, "-ack-grant-narrowing=") {
				name, _ := at(doc, "metadata", "name").(string)
				out[name] = args
				break
			}
		}
	}
	return out
}

// The grants pass has no deferral: with the acknowledgement set, both auth-migrate Jobs pass it as their one flag at
// every phase and users stage, and a values file that still sets the retired narrowAfterFlipBack changes nothing.
func TestNoAuthJobDefersTheGrantNarrowing(t *testing.T) {
	t.Parallel()

	flag := "-ack-grant-narrowing=" + ackDigest
	want := map[string][]string{
		"a-dev-health-auth-migrate": {flag},
		"a-dev-health-auth-grants":  {"grants", flag},
	}
	for name, docs := range map[string][]map[string]any{
		"phase 3": renderPhase(t, 3, "--set", "authService.migrate.acknowledgeGrantNarrowing="+ackDigest),
		"phase 4 stage goApi": renderPhase(t, 4, "--set", "authService.usersOwnedStage=goApi",
			"--set", "authService.migrate.acknowledgeGrantNarrowing="+ackDigest),
		"phase 4 stage owned": renderPhase(t, 4, "--set", "authService.usersOwnedStage=owned",
			"--set", "authService.migrate.acknowledgeGrantNarrowing="+ackDigest),
		"phase 4 stage owned, narrowAfterFlipBack set": renderPhase(t, 4, "--set", "authService.usersOwnedStage=owned",
			"--set", "authService.migrate.acknowledgeGrantNarrowing="+ackDigest, "--set", "authService.migrate.narrowAfterFlipBack=true"),
	} {
		if got := ackJobs(t, docs); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: Jobs with the acknowledgement = %v, want %v", name, got, want)
		}
	}
}
