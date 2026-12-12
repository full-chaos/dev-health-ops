package workflows_test

import (
	"fmt"
	"strings"
	"testing"
)

// CHAOS-15424: each test leg of go-quality writes its G2 decision to a receipt file (DEV_HEALTH_SHARD_WEIGHTS_G2_RECEIPT), the leg's
// JUnit part step copies the file into the go-junit-part-<leg> artifact, and the go-quality fan-in compares the receipts of the
// test legs of the plan output (shardplan g2-compare) after it downloaded the parts: a leg that planned from other rows, or a
// leg that left no receipt, turns the gate red instead of running some tests twice or not at all.

const (
	g2CompareStepName = "Compare the shard-weights G2 receipts of the test legs"
	g2LegReceiptEnv   = "${{ startsWith(matrix.name, 'test-') && format('{0}/g2-receipt/{1}.g2', runner.temp, matrix.name) || '' }}"
	g2PartDownload    = "Download the leg JUnit parts"
	g2PartStepName    = "Write JUnit XML parts of the leg's go test -json"
)

func g2ReceiptViolations(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	add := func(f string, a ...any) { out = append(out, "go-quality.yml: "+fmt.Sprintf(f, a...)) }
	jobs := jobsOf(loadWf(t, root, "go-quality.yml"))
	leg, fanIn := asMap(jobs["go-quality-leg"]), asMap(jobs["go-quality"])
	for _, s := range stepsOf(leg) {
		_, has := asMap(s["env"])["DEV_HEALTH_SHARD_WEIGHTS_G2_RECEIPT"]
		switch {
		case asString(s["id"]) == "leg":
			if got := asString(asMap(s["env"])["DEV_HEALTH_SHARD_WEIGHTS_G2_RECEIPT"]); got != g2LegReceiptEnv {
				add("go-quality-leg: the leg step sets DEV_HEALTH_SHARD_WEIGHTS_G2_RECEIPT to %q, want %q (a test leg only: a race leg prints no G2 line)", got, g2LegReceiptEnv)
			}
		case has:
			add("go-quality-leg: step %q sets DEV_HEALTH_SHARD_WEIGHTS_G2_RECEIPT: only the Run Go quality leg step writes the receipt", asString(s["name"]))
		}
		if asString(s["name"]) == g2PartStepName {
			if got := asString(asMap(s["env"])["G2_RECEIPT_DIR"]); got != "${{ runner.temp }}/g2-receipt" {
				add("go-quality-leg: the JUnit part step sets G2_RECEIPT_DIR to %q, want ${{ runner.temp }}/g2-receipt", got)
			}
			if !strings.Contains(runLines(s), `cp -- "${G2_RECEIPT_DIR}"/*.g2 go-junit-part/`) {
				add("go-quality-leg: the JUnit part step does not copy the receipt into go-junit-part/: the fan-in reads it from the part artifact")
			}
		}
	}
	downloadAt, compareAt, compares := -1, -1, 0
	var compare yamlMap
	for i, s := range stepsOf(fanIn) {
		switch asString(s["name"]) {
		case g2PartDownload:
			downloadAt = i
		case g2CompareStepName:
			compareAt, compare = i, s
			compares++
		}
	}
	switch {
	case compares == 0:
		return append(out, "go-quality.yml:go-quality: no step \""+g2CompareStepName+"\" compares the G2 receipts of the test legs")
	case compares > 1:
		return append(out, fmt.Sprintf("go-quality.yml:go-quality: %d steps named %q, want one", compares, g2CompareStepName))
	}
	if downloadAt < 0 || compareAt < downloadAt {
		add("go-quality: the compare step (%d) must come after the step %q (%d): it reads the receipts from the downloaded parts", compareAt, g2PartDownload, downloadAt)
	}
	if compare["continue-on-error"] != nil {
		add("go-quality: the compare step has continue-on-error: a leg with another G2 decision must turn the gate red")
	}
	if asString(compare["uses"]) != "" {
		add("go-quality: the compare step is a uses step: it runs shardplan g2-compare")
	}
	cond := asString(compare["if"])
	for _, need := range []string{
		"needs.go-quality-plan.result == 'success'", "needs.go-quality-leg.result == 'success'", "needs.go-quality-plan.outputs.draft_skip != 'true'",
		"needs.go-quality-plan.outputs.verdict != 'NONE'", "needs.go-quality-plan.outputs.queue_run == ''",
	} {
		if !strings.Contains(cond, need) {
			add("go-quality: the compare step if %q lacks %q: it runs exactly where the test legs ran and passed (a skipped or failed leg is reported by the verdict)", cond, need)
		}
	}
	if !strings.Contains(cond, "!cancelled()") {
		add("go-quality: the compare step if %q lacks !cancelled(): a failed JUnit audit must not hide a receipt that differs", cond)
	}
	env := asMap(compare["env"])
	if got := asString(env["LEGS"]); got != "${{ needs.go-quality-plan.outputs.legs }}" {
		add("go-quality: the compare step LEGS is %q, want ${{ needs.go-quality-plan.outputs.legs }}: the expected legs come from the plan output, never a list in the step", got)
	}
	if got := asString(env["PARTS_DIR"]); got != "junit-parts" {
		add("go-quality: the compare step PARTS_DIR is %q, want junit-parts, the directory the parts download to (a literal junit-parts in the run block reads as the merge step to the JUnit guards)", got)
	}
	if asString(env["GOWORK"]) != "off" {
		add("go-quality: the compare step builds with GOWORK %q, want off", asString(env["GOWORK"]))
	}
	run := runLines(compare)
	if strings.Contains(asString(compare["run"]), "${{") {
		add("go-quality: the compare step run block holds a ${{ }} expression: pass values through env")
	}
	for _, need := range []string{
		`select(test("^test-[0-9]+-of-[0-9]+$"))`, `<<<"${LEGS}"`, "./internal/cigates/shardplan/cmd/shardplan", `g2-compare -want "${want}"`, `find "${PARTS_DIR}"`, "-name '*.g2'",
	} {
		if !strings.Contains(run, need) {
			add("go-quality: the compare step run block lacks %q", need)
		}
	}
	if strings.Contains(run, "race") || strings.Contains(run, "-of-13") {
		add("go-quality: the compare step run block names a race leg or a leg count: the expected set is the test legs of the plan output")
	}
	return out
}

func TestTheFanInComparesTheG2ReceiptsOfEveryTestLeg(t *testing.T) {
	expectNoViolations(t, g2ReceiptViolations(t, rootOf(t)))
}

func TestTheG2ReceiptComparePlantedDefectsAreCaught(t *testing.T) {
	root := rootOf(t)
	const gq = ".github/workflows/go-quality.yml"
	const head = "      - name: " + g2CompareStepName + "\n"
	const stepIf = "        if: >-\n          !cancelled() && "
	for _, c := range []struct {
		name string
		muts []mutation
		want string
	}{
		{"no compare step", []mutation{{gq, head, "      - name: Compare something else\n"}}, "compares the G2 receipts"},
		{"a compare step that cannot fail the gate", []mutation{{gq, head, head + "        continue-on-error: true\n"}}, "must turn the gate red"},
		{"a compare step before the download", []mutation{
			{gq, head, "      - name: " + g2CompareStepName + " (again)\n"},
			{gq, "      - name: " + g2PartDownload + "\n", "      - name: " + g2CompareStepName + "\n        run: 'true'\n\n      - name: " + g2PartDownload + "\n"},
		}, "must come after the step"},
		{"the compare step hidden behind success()", []mutation{{gq, stepIf, "        if: >-\n          success() && "}}, "lacks !cancelled()"},
		{"the compare step on a skipped leg", []mutation{{gq, stepIf + "needs.go-quality-plan.result == 'success' && needs.go-quality-leg.result == 'success' &&\n", stepIf + "needs.go-quality-plan.result == 'success' &&\n"}}, "needs.go-quality-leg.result == 'success'"},
		{"a leg list in the step", []mutation{{gq, "          LEGS: ${{ needs.go-quality-plan.outputs.legs }}\n", "          LEGS: '[]'\n"}}, "expected legs come from the plan output"},
		{"the expected set holds the race legs", []mutation{{gq, `select(test("^test-[0-9]+-of-[0-9]+$"))`, `select(test("^(test|race)-[0-9]+-of-[0-9]+$"))`}}, "lacks"},
		{"a hard-coded leg count", []mutation{{gq, `g2-compare -want "${want}"`, `g2-compare -want "${want}" # test-13-of-13 -of-13`}}, "a leg count"},
		{"another parts directory", []mutation{{gq, "          PARTS_DIR: junit-parts\n", "          PARTS_DIR: junit-merged\n"}}, "PARTS_DIR is"},
		{"the receipt dropped from the test legs", []mutation{{gq, "          DEV_HEALTH_SHARD_WEIGHTS_G2_RECEIPT: " + g2LegReceiptEnv + "\n", ""}}, "sets DEV_HEALTH_SHARD_WEIGHTS_G2_RECEIPT to"},
		{"the receipt given to every leg", []mutation{{gq, "${{ startsWith(matrix.name, 'test-') && format('{0}/g2-receipt/{1}.g2'", "${{ format('{0}/g2-receipt/{1}.g2'"}}, "a race leg prints no G2 line"},
		{"the receipt given to another step", []mutation{{gq, "          LEG_OUTCOME: ${{ steps.leg.outcome }}\n", "          LEG_OUTCOME: ${{ steps.leg.outcome }}\n          DEV_HEALTH_SHARD_WEIGHTS_G2_RECEIPT: x\n"}}, "only the Run Go quality leg step writes"},
		{"the receipt not copied into the part", []mutation{{gq, `cp -- "${G2_RECEIPT_DIR}"/*.g2 go-junit-part/`, "true"}}, "does not copy the receipt"},
	} {
		t.Run(c.name, func(t *testing.T) {
			expectViolation(t, g2ReceiptViolations(t, plantTree(t, root, []string{gq}, c.muts...)), c.want)
		})
	}
}
