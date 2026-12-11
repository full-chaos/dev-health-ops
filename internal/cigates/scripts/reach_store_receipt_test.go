package scripts_test

import (
	"strings"
	"testing"
)

// CHAOS-15338: ci/reach_store_receipt.sh is the one parser of the ci/reach_store_fetch.sh receipt. It prints the store
// commit only for exactly one line "reach-store <40 lowercase hex> <decimal run id>"; any other input prints nothing and
// exits 3, which every caller treats as a miss.
func TestReachStoreReceiptParser(t *testing.T) {
	script := scriptPath(t, "ci/reach_store_receipt.sh")
	sha := strings.Repeat("0123456789", 4)
	for _, c := range []struct {
		name, receipt, want string
	}{
		{"a_valid_receipt", "reach-store " + sha + " 48714020197", sha},
		{"no_run_id", "reach-store " + sha, ""},
		{"a_second_line", "reach-store " + sha + " 1\nreach-store " + sha + " 2", ""},
		{"a_second_empty_line", "reach-store " + sha + " 1\n", ""},
		{"an_extra_field", "reach-store " + sha + " 1 x", ""},
		{"a_trailing_space", "reach-store " + sha + " 1 ", ""},
		{"a_short_sha", "reach-store " + sha[:39] + " 1", ""},
		{"an_upper_case_sha", "reach-store " + strings.Repeat("ABCDEF0123", 4) + " 1", ""},
		{"another_tag", "reach-stores " + sha + " 1", ""},
		{"a_run_id_that_is_no_number", "reach-store " + sha + " 12a", ""},
		{"empty", "", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			res := cmdSpec{dir: t.TempDir(), env: []string{shimBasePath()}}.run("bash", script, c.receipt)
			if c.want != "" {
				if res.code != 0 || res.stdout != c.want+"\n" {
					t.Fatalf("exit %d, stdout %q, want 0 and %q: %s", res.code, res.stdout, c.want, res.stderr)
				}
				return
			}
			if res.code != 3 || res.stdout != "" {
				t.Fatalf("exit %d, stdout %q, want 3 and nothing (the miss): %s", res.code, res.stdout, res.stderr)
			}
		})
	}
	if res := (cmdSpec{dir: t.TempDir(), env: []string{shimBasePath()}}).run("bash", script); res.code != 2 {
		t.Errorf("no argument: exit %d, want 2 (usage)", res.code)
	}
}
