package workflows_test

import (
	"fmt"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// CHAOS-10177: Go port of the YAML/text-shape tests of tests/tooling/test_go_quality_legs.py (CHAOS-6690, 8135):
// go-quality runs as parallel legs whose union is exactly `check_go.sh ci` (race in its sharded form), the matrix
// carries exactly the legs the script knows, the fan-in keeps the required context `go-quality` and judges the legs
// `unconditional`, and the static-only steps run only on the static leg. The tests that EXECUTE check_go.sh against a
// stand-in go, the weights table versus `go list`, the race-excluded test census and the -trimpath derivation live in
// internal/cigates/testshard.

// the command must start a line of a step's run: an echo of the same words runs nothing
var legRunRe = regexp.MustCompile(`(?m)^\s*bash ci/check_go\.sh ci-leg \$\{\{ matrix\.args \}\}\s*$`)

var (
	ciCaseStep  = regexp.MustCompile(`(?m)^[ \t]+((?:check|plan)_\w+)[ \t]*$`)
	ciArm       = regexp.MustCompile(`(?m)^[ \t]*ci\)[ \t]*$`)
	ciLegHead   = regexp.MustCompile(`(?m)^check_ci_leg[ \t]*\(\)[ \t]*\{[ \t]*$`)
	shardHead   = regexp.MustCompile(`(?m)^check_test_shard[ \t]*\(\)[ \t]*\{[ \t]*$`)
	ciLegStage  = regexp.MustCompile(`ci_leg_stage (?:"[^"]*"|\S+) (\w+)`)
	staticSteps = []string{
		"Prove the migration matrix contract",
		"Install pinned shellcheck",
		"Check the shellcheck pin",
		"Validate River compatibility harness",
		"Prepare base job contracts",
		"Check the migration matrix has not gone stale",
	}
	// CHAOS-13520: these run on the plan-reads leg, so the static leg stays under five minutes.
	planReadsSteps = []string{
		"Check the gqlgen output",
		"Point the plan-reads call graph at its store",
		"Restore the plan-reads call-graph result",
		"Save the plan-reads call-graph result",
	}
)

// caseArm returns a case arm from the line start matches through its own ;; (case, esac and the arm terminators are
// read as unquoted tokens outside heredocs, so a nested case ... esac is skipped even on one line); an arm that falls
// through (;& or ;;&) is refused, since the next arm's commands run with it.
func caseArm(script string, start *regexp.Regexp) (string, bool) {
	a := start.FindStringIndex(script)
	if a == nil {
		return "", false
	}
	rest := script[a[1]:]
	lines := strings.Split(rest, "\n")
	depth, off := 0, a[1]
	for k, code := range execLines(rest) {
		off += len(lines[k]) + 1
		for _, tok := range armToken.FindAllString(shellBlank(code), -1) {
			switch {
			case tok == "esac":
				depth--
			case strings.HasPrefix(tok, "case"):
				depth++
			case depth > 0:
			case tok == ";;":
				return script[a[0] : off-1], true
			default:
				return "", false
			}
		}
	}
	return "", false
}

// funcBody returns a function from the line start matches up to its closing brace at the start of a code line (a
// heredoc body line is not code).
func funcBody(script string, start *regexp.Regexp) (string, bool) {
	a := start.FindStringIndex(script)
	if a == nil {
		return "", false
	}
	rest := script[a[1]:]
	lines := strings.Split(rest, "\n")
	off := a[1]
	for k, code := range execLines(rest) {
		if k > 0 && funcEnd.MatchString(code) {
			return script[a[0]:off], true
		}
		off += len(lines[k]) + 1
	}
	return "", false
}

var (
	armToken = regexp.MustCompile(`\bcase\s+\S+\s+in\b|\besac\b|;;&|;;|;&`)
	funcEnd  = regexp.MustCompile(`^\}[ \t]*$`)
)

func qualityLegViolations(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	add := func(f string, a ...any) { out = append(out, fmt.Sprintf(f, a...)) }
	script := shellCode(readFile(t, filepath.Join(root, "ci/check_go.sh")))

	ciBlock, ok1 := caseArm(script, ciArm)
	legBlock, ok2 := funcBody(script, ciLegHead)
	if !ok1 || !ok2 {
		add("could not read the `ci` case or check_ci_leg of ci/check_go.sh")
	} else {
		var ciSteps, legSteps []string
		for _, m := range ciCaseStep.FindAllStringSubmatch(ciBlock, -1) {
			ciSteps = append(ciSteps, m[1])
		}
		for _, m := range ciLegStage.FindAllStringSubmatch(legBlock, -1) {
			s := m[1]
			if s == "check_race_shard" {
				s = "check_race"
			}
			if s == "check_test_shard" {
				s = "check_test"
			}
			legSteps = append(legSteps, s)
		}
		if len(ciSteps) == 0 {
			add("could not read the stages of the `ci` case")
		}
		sort.Strings(ciSteps)
		sorted := append([]string{}, legSteps...)
		sort.Strings(sorted)
		if !reflect.DeepEqual(sorted, ciSteps) {
			add("the legs' stages %v differ from `check_go.sh ci` %v", sorted, ciSteps)
		}
		seen := map[string]bool{}
		for _, s := range legSteps {
			if seen[s] {
				add("stage %s runs in two legs", s)
			}
			seen[s] = true
		}
	}

	doc := loadWf(t, root, "go-quality.yml")
	jobs := jobsOf(doc)
	leg := asMap(jobs["go-quality-leg"])
	var args, names []string
	for _, e := range goQualityLegList(t, root) {
		args = append(args, asString(e["args"]))
		names = append(names, asString(e["name"]))
	}
	uniq := map[string]bool{}
	for _, n := range names {
		uniq[n] = true
	}
	if len(uniq) != len(names) {
		add("duplicate leg names in the go-quality matrix: %v", names)
	}
	var nonRace, races []string
	for _, a := range args {
		if strings.HasPrefix(a, "race ") {
			races = append(races, a)
		} else if strings.HasPrefix(a, "test ") {
			// the test shards are pinned by internal/cigates/testshard
		} else {
			nonRace = append(nonRace, a)
		}
	}
	sort.Strings(nonRace)
	sort.Strings(races)
	if !reflect.DeepEqual(nonRace, []string{"plan-reads", "static"}) {
		add("the legs that are neither race nor test shards must be exactly static and plan-reads, got %v", nonRace)
	}
	want := make([]string, len(races))
	for k := range races {
		want[k] = fmt.Sprintf("race %d %d", k+1, len(races))
	}
	sort.Strings(want)
	if len(races) < 1 || !reflect.DeepEqual(races, want) {
		add("the race entries %v are not 1..N of N: a gap or a stale COUNT leaves packages unrun or run twice", races)
	}
	if b, ok := asMap(leg["strategy"])["fail-fast"].(bool); !ok || b {
		add("go-quality-leg strategy.fail-fast must be false")
	}
	if got, has := leg["if"]; has && !legGateIf(got) {
		add("a job-level `if` on the go-quality legs would let GitHub report them skipped; relevance is decided by a STEP inside each leg (the one exception, an unlabelled draft, is pinned in go_quality_leg_selection_test.go)")
	}
	ran := false
	for _, s := range stepsOf(leg) {
		if legRunRe.MatchString(str(s["run"])) {
			ran = true
		}
	}
	if !ran {
		add("no go-quality-leg step runs `ci-leg ${{ matrix.args }}`")
	}
	// CHAOS-13036: 30m per package under the race detector, 45 job minutes; never more.
	if tm, ok := leg["timeout-minutes"].(int); !ok || tm > 45 {
		add("go-quality-leg timeout-minutes must be an integer <= 45, got %v", leg["timeout-minutes"])
	}

	fan := asMap(jobs["go-quality"])
	if str(fan["name"]) != "go-quality" {
		add("the fan-in's required context name changed: %q", str(fan["name"]))
	}
	if !ifSame(str(fan["if"]), "always()") {
		add("the fan-in must be always(): under any condition that lets it skip, a cancelled run leaves the REQUIRED check skipped (got %q)", str(fan["if"]))
	}
	if !reflect.DeepEqual(needsList(fan), []string{"go-quality-plan", "go-quality-leg"}) {
		add("the fan-in must need exactly go-quality-plan and go-quality-leg, got %v", needsList(fan))
	}
	var env yamlMap
	for _, s := range stepsOf(fan) {
		if strings.Contains(str(s["run"]), "aggregate_gate_results") {
			env = asMap(s["env"])
			break
		}
	}
	if env == nil {
		add("the fan-in has no aggregate_gate_results step with an env block")
	} else {
		if str(env["GATE_NAME"]) != "go-quality" {
			add("fan-in GATE_NAME must be go-quality, got %q", str(env["GATE_NAME"]))
		}
		if str(env["GATE_HAS_SELECTOR"]) != "false" {
			add("fan-in GATE_HAS_SELECTOR must be false, got %q", str(env["GATE_HAS_SELECTOR"]))
		}
		if got := str(env["GATED_JOB_1"]); !gatedJobSame(got, "go-quality-leg", "unconditional", legsGatedExpr) {
			add("the fan-in must judge the legs `unconditional` (only an unlabelled draft counts them passed) so a skipped, cancelled or missing leg fails the gate on a ready run; got %q", got)
		}
		if got := str(env["GATED_JOB_2"]); !gatedJobSame(got, "go-quality-plan", "unconditional", "${{ needs.go-quality-plan.result }}") {
			add("the fan-in must judge the plan job `unconditional`: a skipped or failed plan skips every leg; got %q", got)
		}
		if _, has := env["GATED_JOB_3"]; has {
			add("the fan-in must not carry a GATED_JOB_3")
		}
	}

	for _, s := range stepsOf(leg) {
		name := str(s["name"])
		for _, prefix := range planReadsSteps {
			if strings.HasPrefix(name, prefix) && !ifHoldsGate(str(s["if"]), "matrix.name == 'plan-reads'") {
				add("plan-reads-only step %q must run only on the plan-reads leg (matrix.name == 'plan-reads'), if: %q", name, str(s["if"]))
			}
		}
		for _, prefix := range staticSteps {
			if strings.HasPrefix(name, prefix) && !ifHoldsGate(str(s["if"]), "matrix.name == 'static'") {
				add("static-only step %q must run only on the static leg (matrix.name == 'static'), if: %q", name, str(s["if"]))
			}
		}
	}

	if !strings.Contains(func() string { b, _ := funcBody(script, shardHead); return b }(), "check_race_excluded_receipts") {
		add("check_test_shard no longer runs check_race_excluded_receipts: tests compiled out of the race leg would run nowhere")
	}
	var goEnvOff string
	for _, line := range strings.Split(script, "\n") {
		if strings.HasPrefix(line, "GO_ENV_OFF=(") {
			goEnvOff = line
			break
		}
	}
	if !strings.Contains(goEnvOff, "-u GOFLAGS") {
		add("the GOFLAGS scrub (-u GOFLAGS in GO_ENV_OFF) must stay: a caller's GOFLAGS must not reach a go call (the legs set their one value, LEG_TEST_GOFLAGS, after it)")
	}
	return out
}

func TestGoQualityLegs(t *testing.T) {
	expectNoViolations(t, qualityLegViolations(t, repoRoot(t)))
}

func TestGoQualityLegsPlantedDefects(t *testing.T) {
	root := repoRoot(t)
	const cg, wf, legs = "ci/check_go.sh", ".github/workflows/go-quality.yml", "ci/go_quality_legs.json"
	files := []string{cg, wf, legs}
	cases := []struct {
		name string
		muts []mutation
		want []string
	}{
		{"a leg drops the ratchets stage", []mutation{{cg, "      ci_leg_stage ratchets check_ratchets\n", ""}}, []string{"differ from `check_go.sh ci`", "check_ratchets"}},
		{"a stage runs in two legs", []mutation{{cg, "      ci_leg_stage \"test ${2:-}/${3:-}\" check_test_shard \"${2:-}\" \"${3:-}\"\n", "      ci_leg_stage \"test ${2:-}/${3:-}\" check_test_shard \"${2:-}\" \"${3:-}\"\n      ci_leg_stage vet2 check_vet\n"}}, []string{"runs in two legs", "check_vet"}},
		{"a race entry goes missing from the matrix", []mutation{{legs, `"args": "race 2 16"`, `"args": "race 17 16"`}}, []string{"not 1..N of N"}},
		{"fail-fast comes back on", []mutation{{wf, "fail-fast: false", "fail-fast: true"}}, []string{"fail-fast must be false"}},
		{"the fan-in can skip", []mutation{{wf, "\n    if: always()\n", "\n    if: success()\n"}}, []string{"fan-in must be always()"}},
		{"the timeout grows past 45", []mutation{{wf, "    timeout-minutes: 45\n", "    timeout-minutes: 90\n"}}, []string{"timeout-minutes must be an integer <= 45"}},
		{"the fan-in stops judging the legs unconditional", []mutation{{wf, "go-quality-leg|unconditional|", "go-quality-leg|path-filtered|"}}, []string{"unconditional"}},
		{"the fan-in stops judging the plan job unconditional", []mutation{{wf, "go-quality-plan|unconditional|", "go-quality-plan|path-filtered|"}}, []string{"judge the plan job"}},
		{"the fan-in stops needing the plan job", []mutation{{wf, "needs: [go-quality-plan, go-quality-leg]", "needs: [go-quality-leg]"}}, []string{"must need exactly go-quality-plan and go-quality-leg"}},
		{"the leg step echoes the command instead of running it", []mutation{{wf, "run: bash ci/check_go.sh ci-leg ${{ matrix.args }}", `run: echo "ci-leg ${{ matrix.args }}"`}}, []string{"no go-quality-leg step runs"}},
		{"a leg stage survives only in a comment", []mutation{{cg, "      ci_leg_stage ratchets check_ratchets\n", "      # ci_leg_stage ratchets check_ratchets\n"}}, []string{"differ from `check_go.sh ci`", "check_ratchets"}},
		{"check_test_shard keeps the race-excluded receipts only in a comment", []mutation{{cg, "\n  check_race_excluded_receipts \"${listing}\" \"${json}\" || { rm -f -- \"${log}\" \"${json}\"", "\n  # check_race_excluded_receipts \"${listing}\" \"${json}\" || { rm -f -- \"${log}\" \"${json}\""}}, []string{"no longer runs check_race_excluded_receipts"}},
		{"the GOFLAGS scrub is dropped", []mutation{{cg, "-u GOFLAGS ", ""}}, []string{"GOFLAGS scrub"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tree := plantTree(t, root, files, c.muts...)
			expectViolation(t, qualityLegViolations(t, tree), c.want...)
		})
	}
}

// A nested case inside the ci arm ends at its own ;; and leaves the outer arm's later stages in the arm.
func TestCiArmReadsPastANestedCase(t *testing.T) {
	root := repoRoot(t)
	const cg = "ci/check_go.sh"
	const tail = "    check_multi_replica_workers\n    ;;\n  all)\n"
	nested := "    check_multi_replica_workers\n    case \"${2:-}\" in\n      --verbose) set -x\n        ;;\n    esac\n    check_integration\n    ;;\n  all)\n"
	tree := plantTree(t, root, []string{cg, ".github/workflows/go-quality.yml", "ci/go_quality_legs.json"}, mutation{cg, tail, nested})
	expectViolation(t, qualityLegViolations(t, tree), "differ from `check_go.sh ci`", "check_integration")
}
