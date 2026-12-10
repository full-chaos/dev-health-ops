package workflows_test

import (
	"strings"
	"testing"
)

// A value-yielding expression returns the first falsy && term when no || follows it, and an || that can fail keeps
// its order; terms only tested for truth still compare in any order.
func TestIfValueKeepsTheOrderThatDecidesTheValue(t *testing.T) {
	if ifValueSame("${{ false && '' && 'ok' }}", "${{ '' && false && 'ok' }}") {
		t.Error("ifValueSame accepts a reordered && chain whose first falsy term is its value")
	}
	if !ifValueSame("${{ (b && a && 'v') || 'w' }}", "${{ a && b && 'v' || 'w' }}") {
		t.Error("ifValueSame must accept reordered && terms an || only tests for truth")
	}
	if ifSame("true || fromJSON('')", "fromJSON('') || true") {
		t.Error("ifSame accepts a reordered || whose short-circuit decides whether fromJSON runs")
	}
	if !ifSame("a || b", "b || a") {
		t.Error("ifSame must accept reordered || terms that cannot fail")
	}
}

// A heredoc body and an inline comment are text, not commands.
func TestShellLinesSkipHeredocBodiesAndInlineComments(t *testing.T) {
	if runHasLine("cat <<'COMMAND'\n  bash x.sh\nCOMMAND\n", "bash x.sh") {
		t.Error("runHasLine accepts a command inside a heredoc body")
	}
	if !runHasLine("cat <<-EOF\n\tbash y.sh\n\tEOF\nbash x.sh", "bash x.sh") {
		t.Error("runHasLine must read the command after the heredoc ends")
	}
	j := yamlMap{"steps": []any{yamlMap{"run": "echo 'Checking' # bash v.sh\nbash v.sh"}}}
	replaceInRun("bash v.sh", "true")(j)
	if got := asString(stepsOf(j)[0]["run"]); got != "echo 'Checking' # bash v.sh\ntrue" {
		t.Errorf("replaceInRun edited the inline comment: %q", got)
	}
}

// Bash ends a case arm at its own ;;, so a deeper-indented sibling arm is not part of it, and a fall-through arm is
// refused rather than read short.
func TestCiArmEndsAtItsOwnTerminator(t *testing.T) {
	root := repoRoot(t)
	const cg = "ci/check_go.sh"
	files := []string{cg, ".github/workflows/go-quality.yml", "ci/go_quality_legs.json"}
	const tail = "    check_plan_reads\n    check_multi_replica_workers\n    ;;\n  all)\n"
	sibling := "    check_multi_replica_workers\n    ;;\n    plan-only)\n      check_plan_reads\n      ;;\n  all)\n"
	tree := plantTree(t, root, files, mutation{cg, tail, sibling})
	expectViolation(t, qualityLegViolations(t, tree), "differ from `check_go.sh ci`", "check_plan_reads")
	fall := plantTree(t, root, files, mutation{cg, "    check_multi_replica_workers\n    ;;\n  all)\n", "    check_multi_replica_workers\n    ;&\n  all)\n"})
	expectViolation(t, qualityLegViolations(t, fall), "could not read the `ci` case")
}

// A build-push step gated on a failure outcome is a retry in either operand order; it must follow the first try its
// id names.
func TestBuildPushRetryReadsTheFailureComparisonEitherWay(t *testing.T) {
	root := rootOf(t)
	const wf = ".github/workflows/docker-images.yml"
	setIf := func(id, cond string) string {
		doc := loadWf(t, root, "docker-images.yml")
		for _, jn := range sortedKeys(jobsOf(doc)) {
			for _, s := range stepsOf(jobsOf(doc)[jn]) {
				if asString(s["id"]) == id {
					doc = editJob(t, doc, jn, func(j yamlMap) {
						for _, st := range stepsOf(j) {
							if asString(st["id"]) == id {
								st["if"] = cond
							}
						}
					})
					return plantDoc(t, wf, doc)
				}
			}
		}
		t.Fatalf("no step %s", id)
		return ""
	}
	cond := "matrix.platform == 'linux/amd64' && 'failure' == steps.build.outcome"
	expectViolation(t, buildPushRetryDefects(t, setIf("ca_check", cond)), "ca_check")
	expectNoViolations(t, buildPushRetryDefects(t, setIf("build_retry", "'failure' == steps.build.outcome")))
}

// A blank inside a hyphenated name, an empty operand in a spaced negation, or an empty call argument is malformed.
func TestIfWellFormedReadsTokensAndNestedOperands(t *testing.T) {
	for _, bad := range []string{
		"needs.go- quality-plan.result == 'success'",
		"matrix.name == 'static' && ! (true || )",
		"matrix.name == 'static' && contains(a, )",
		"matrix.name == 'static' && x[]",
	} {
		if ifWellFormed(bad) {
			t.Errorf("ifWellFormed(%q) = true", bad)
		}
	}
	for _, good := range []string{
		"matrix.name == 'static' && always() && contains(a, 'b, c') && x[0] && ! (a || b) && x == -1",
		"needs.go-quality-plan.result == 'success'",
	} {
		if !ifWellFormed(good) {
			t.Errorf("ifWellFormed(%q) = false", good)
		}
	}
	if !strings.HasPrefix(ifCanon("a && b"), "a") {
		t.Error("ifCanon must keep sorting plain terms")
	}
}
