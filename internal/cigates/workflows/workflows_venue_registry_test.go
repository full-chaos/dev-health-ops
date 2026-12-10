package workflows_test

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// CHAOS-10177 (B2): Go port of test_the_verb_source_consumes_the_registry_not_discovery from
// tests/tooling/test_venue_oracle_registry.py: the body of check_venue_oracles in ci/check_go.sh validates the registry
// against the tree first (venue_registry registry, internal/cigates/venueplan) and then runs the registry rows
// (venue_registry rows). Discovery lives only inside that registry check, which no bash code can read.

const checkGoFile = "ci/check_go.sh"

func venueVerbSourceViolations(t *testing.T, root string) []string {
	t.Helper()
	script := readFile(t, filepath.Join(root, checkGoFile))
	start := strings.Index(script, "check_venue_oracles() {")
	if start < 0 {
		return []string{"check_venue_oracles() { not found in ci/check_go.sh: renamed or removed; a guard that finds nothing must fail"}
	}
	end := strings.Index(script[start:], "\n}\n")
	if end < 0 {
		return []string{"the body of check_venue_oracles in ci/check_go.sh has no closing brace line"}
	}
	code := venueShellCode(script[start : start+end])
	var out []string
	call, loop := -1, -1
	for i, l := range code {
		switch {
		case call < 0 && l.indent == 2 && registryCall.MatchString(l.text):
			call = i
		case loop < 0 && l.indent == 2 && registryLoop.MatchString(l.text):
			loop = i
		}
	}
	if call < 0 {
		out = append(out, "check_venue_oracles never calls the registry check as a top-level `venue_registry registry >&2 || die` statement: the registry is not validated against the tree before it runs (a comment, an echo or a call nested in a branch is not that call)")
	}
	if loop < 0 {
		out = append(out, "check_venue_oracles has no top-level `done < <(venue_registry rows ...)` loop: it must run the registry rows")
	}
	for i := 0; call >= 0 && i < call; i++ {
		if code[i].indent == 2 && earlyExit.MatchString(code[i].text) {
			out = append(out, fmt.Sprintf("check_venue_oracles leaves unconditionally before the registry cross-check: %q", code[i].text))
		}
	}
	return out
}

var (
	registryCall = regexp.MustCompile(`^venue_registry registry >&2 \|\| die\b`)
	registryLoop = regexp.MustCompile(`^done < <\(venue_registry rows\b`)
	earlyExit    = regexp.MustCompile(`^(return|exit|false|:)(\s|$)`)
)

func TestVenueVerbConsumesTheRegistryNotDiscovery(t *testing.T) {
	expectNoViolations(t, venueVerbSourceViolations(t, repoRoot(t)))
}

func TestVenueVerbSourcePlantedDefects(t *testing.T) {
	root := repoRoot(t)
	const f = checkGoFile
	cases := []struct {
		name string
		muts []mutation
		want []string
	}{
		{"the verb stops calling the cross-check", []mutation{{f, `venue_registry registry >&2 || die "venue-oracles:`, `true >&2 || die "venue-oracles:`}}, []string{"never calls the registry check"}},
		{"the verb stops reading registry rows", []mutation{{f, "venue_registry rows", allMarker + "venue_registry rowz"}}, []string{"no top-level `done < <(venue_registry rows"}},
		{"the cross-check is echoed, not called", []mutation{{f, `venue_registry registry >&2 || die "venue-oracles:`, `echo venue_registry registry >&2 || die "venue-oracles:`}}, []string{"never calls the registry check"}},
		{"the cross-check sits in a dead branch", []mutation{{f, `venue_registry registry >&2 || die "venue-oracles: ci/venue_oracle_registry.d/ disagrees with the tree (see above)"`, "if false; then\n    venue_registry registry >&2 || die \"venue-oracles: ci/venue_oracle_registry.d/ disagrees with the tree (see above)\"\n  fi"}}, []string{"never calls the registry check"}},
		{"the verb returns before the cross-check", []mutation{{f, "  venue_registry registry >&2 || die", "  return 0\n  venue_registry registry >&2 || die"}}, []string{"leaves unconditionally before the registry cross-check"}},
		{"the registry loop is fed something else", []mutation{{f, "  done < <(venue_registry rows", "  done < <(true; venue_registry rows"}}, []string{"no top-level `done < <(venue_registry rows"}},
		{"the verb is renamed", []mutation{{f, "check_venue_oracles() {", "check_venue_oraclez() {"}}, []string{"not found"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tree := plantTree(t, root, []string{f}, c.muts...)
			expectViolation(t, venueVerbSourceViolations(t, tree), c.want...)
		})
	}

	t.Run("a function that only comments the names does not pass", func(t *testing.T) {
		tree := t.TempDir()
		script := "check_venue_oracles() {\n  # venue_registry registry\n  # venue_registry rows\n  return 0\n}\n"
		if err := os.MkdirAll(filepath.Join(tree, "ci"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(tree, f), []byte(script), 0o644); err != nil {
			t.Fatal(err)
		}
		expectViolation(t, venueVerbSourceViolations(t, tree), "never calls the registry check", "no top-level `done < <(venue_registry rows")
	})
	t.Run("a trailing comment does not count as the call", func(t *testing.T) {
		tree := plantTree(t, root, []string{f}, mutation{f, `venue_registry registry >&2 || die "venue-oracles:`, `true # venue_registry registry >&2 || die "venue-oracles:`})
		expectViolation(t, venueVerbSourceViolations(t, tree), "never calls the registry check")
	})
}
