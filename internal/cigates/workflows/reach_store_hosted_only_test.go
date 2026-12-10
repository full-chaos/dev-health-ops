package workflows_test

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
)

// CHAOS-11421: the plan-reads call-graph result is kept in actions/cache on the GitHub-hosted plan-reads leg only, and only a
// pull request READS it. The self-hosted pool shares a hostPath that any pull request job can write, so no store lives
// there: a self-hosted leg never restores or saves one and recomputes every time. A merge-queue run and a push to main
// always compute fresh (PLAN_READS_REACH_FRESH), and only a push to main saves, so the stored result is a fresh compute.
// The store is never an authenticated source: the digest in its header catches accident, not a writer.

const reachStoreHostedIf = "steps.relevance.outputs.relevant == 'true' && runner.environment == 'github-hosted' && matrix.name == 'plan-reads'"

// CHAOS-15209: the store is also uploaded as the artifact reach-store, by a push to main on the GitHub-hosted plan-reads
// leg only, so a plan job can read the store of the newest main push when actions/cache has evicted it.
const uploadActionSHA = "cf430e030ddbb5b0abf93d22962f4752f3646cd9"

const reachKeyOutput = "${{ steps.reach-key.outputs.key }}"

const reachStorePath = "${{ runner.temp }}/plan-reads-reach"

const reachStoreArtifact = "reach-store"

// envExpr is an artifact name part that reads an env variable.
var envExpr = regexp.MustCompile(`\$\{\{\s*env\.([A-Za-z_][A-Za-z0-9_]*)\s*\}\}`)

// artifactName resolves each ${{ env.X }} of an upload's artifact name from the step, job and workflow env (in that
// order; a literal value only), and reports whether the name is reach-store or may be. A name with no expression left is
// compared exactly (reach-store-debug is another name). A name that still holds an expression may be reach-store unless
// its literal text before the first ${{ is not a prefix of reach-store, or its text after the last }} is not a suffix.
func artifactName(raw string, envs ...yamlMap) (string, bool) {
	name := envExpr.ReplaceAllStringFunc(raw, func(m string) string {
		key := envExpr.FindStringSubmatch(m)[1]
		for _, env := range envs {
			if v, ok := env[key]; ok {
				if s := asString(v); !strings.Contains(s, "${{") {
					return s
				}
				return m
			}
		}
		return m
	})
	first := strings.Index(name, "${{")
	if first < 0 {
		return name, name == reachStoreArtifact
	}
	before, after := name[:first], name[strings.LastIndex(name, "}}")+2:]
	return name, strings.HasPrefix(reachStoreArtifact, before) && strings.HasSuffix(reachStoreArtifact, after)
}

// The save and the upload run on one exact condition: a push to main that passed so far, on the GitHub-hosted plan-reads
// leg of this repository. A census of its parts would pass an added "|| always()" or "&& false".
const reachStorePushIf = "success() && " + reachStoreHostedIf + " && github.event_name == 'push' && github.ref == 'refs/heads/main' && github.repository == 'full-chaos/dev-health-ops'"

func reachStoreViolations(t *testing.T, root string) []string {
	t.Helper()
	var out []string
	add := func(f string, a ...any) { out = append(out, "go-quality.yml: "+fmt.Sprintf(f, a...)) }
	steps := stepsOf(jobsOf(loadWf(t, root, "go-quality.yml"))["go-quality-leg"])
	var restores, saves []yamlMap
	var hash yamlMap
	exports, hashes, uploads := 0, 0, 0
	for _, s := range steps {
		w := asMap(s["with"])
		path := asString(w["path"])
		ifc := strings.Join(strings.Fields(asString(s["if"])), " ")
		isCache := usesAction(s, "actions/cache") || usesAction(s, "actions/cache/restore") || usesAction(s, "actions/cache/save")
		if isCache && strings.Contains(path, "plan-reads-reach") {
			if !ifHoldsGate(ifc, reachStoreHostedIf) {
				add("the reach store step %q must run on GitHub-hosted plan-reads legs only (if: %q), got %q", asString(s["name"]), reachStoreHostedIf, ifc)
			}
			switch {
			case usesAction(s, "actions/cache/restore"):
				restores = append(restores, s)
			case usesAction(s, "actions/cache/save"):
				saves = append(saves, s)
			default:
				add("the reach store must use actions/cache/restore and actions/cache/save, not %q", asString(s["uses"]))
			}
			if _, ok := w["restore-keys"]; ok {
				add("the reach store restores an exact key: restore-keys would reuse a result of other inputs")
			}
			if strings.Contains(path, "/mnt/") || strings.Contains(path, "go-cache") {
				add("the reach store path %q is on the pool's shared hostPath", path)
			}
			kind := "restore"
			if usesAction(s, "actions/cache/save") {
				kind = "save"
			}
			if path != reachStorePath {
				add("the reach store %s path %q must be %s", kind, path, reachStorePath)
			}
		}
		if usesAction(s, "actions/upload-artifact") && (strings.Contains(path, "plan-reads-reach") || asString(w["name"]) == reachStoreArtifact) {
			uploads++
			if path != reachStorePath {
				add("the reach store upload path %q must be %s", path, reachStorePath)
			}
			if !ifSame(ifc, reachStorePushIf) {
				add("the reach store upload condition must be exactly %q, got %q", reachStorePushIf, ifc)
			}
			want := "actions/upload-artifact@" + uploadActionSHA
			if got := asString(s["uses"]); got != want {
				add("the reach store upload step must be pinned to %s (got %q)", want, got)
			}
			if got := asString(w["name"]); got != "reach-store" {
				add("the reach store upload must name the artifact reach-store (got %q)", got)
			}
			if got := fmt.Sprint(w["retention-days"]); got != "30" {
				add("the reach store upload must keep the artifact 30 days (got %q)", got)
			}
			if got := asString(w["if-no-files-found"]); got != "error" {
				add("the reach store upload must fail on an empty store (if-no-files-found: error, got %q)", got)
			}
			for _, part := range []string{"success()", reachStoreHostedIf, "github.event_name == 'push'", "github.ref == 'refs/heads/main'", "github.repository == 'full-chaos/dev-health-ops'"} {
				if !ifHoldsGate(ifc, part) {
					add("the reach store upload condition %q does not hold %s", ifc, part)
				}
			}
			if strings.Contains(ifc, "pull_request") || strings.Contains(ifc, "merge_group") {
				add("the reach store upload condition %q lets a pull request or the merge queue write it", ifc)
			}
		}
		if strings.Contains(asString(s["run"]), "PLAN_READS_REACH_CACHE=") {
			exports++
			hash = s
			if !ifSame(ifc, reachStoreHostedIf) {
				add("the step that exports PLAN_READS_REACH_CACHE must run on GitHub-hosted plan-reads legs only (if: %q), got %q", reachStoreHostedIf, ifc)
			}
		}
		if asString(s["id"]) == "reach-key" {
			hashes++
		}
		if _, ok := asMap(s["env"])["PLAN_READS_REACH_CACHE"]; ok {
			add("PLAN_READS_REACH_CACHE is set as a step env of %q: it may only be exported by the hosted-only step", asString(s["name"]))
		}
		if _, ok := asMap(s["env"])["PLAN_READS_REACH_FRESH"]; ok {
			add("PLAN_READS_REACH_FRESH is set as a step env of %q: it may only be exported by the hosted-only step", asString(s["name"]))
		}
	}
	if _, ok := asMap(asMap(jobsOf(loadWf(t, root, "go-quality.yml"))["go-quality-leg"])["env"])["PLAN_READS_REACH_CACHE"]; ok {
		add("PLAN_READS_REACH_CACHE is set at job level: every leg, the self-hosted ones too, would use a store")
	}
	// Exactly one step of all workflows uploads an artifact named reach-store: the go-quality-leg upload above. Names are
	// read by artifactName: an expression that cannot be shown to avoid reach-store needs a literal prefix or suffix.
	producers := 0
	for _, name := range workflowNames(t, root) {
		wf := loadWf(t, root, name)
		for job, jv := range jobsOf(wf) {
			for _, st := range stepsOf(jv) {
				if !usesAction(st, "actions/upload-artifact") {
					continue
				}
				raw := asString(asMap(st["with"])["name"])
				resolved, reserved := artifactName(raw, asMap(st["env"]), asMap(asMap(jv)["env"]), asMap(wf["env"]))
				switch {
				case !reserved:
				case strings.Contains(resolved, "${{"):
					add("step %q of %s:%s: its artifact name %q may be reach-store: give it a literal prefix or suffix that reach-store does not have", asString(st["name"]), name, job, raw)
				default:
					producers++
					if name != "go-quality.yml" || job != "go-quality-leg" {
						add("step %q of %s:%s uploads an artifact named reach-store: only the go-quality-leg upload may", asString(st["name"]), name, job)
					}
				}
			}
		}
	}
	if producers != 1 {
		add("want one step that uploads an artifact named reach-store in all workflows, got %d", producers)
	}
	// Every restore and save of the store is checked, and then exactly one of each is required: a second copy with another
	// condition cannot hide behind the one that holds.
	// A merge-queue run and a push to main must not read a store: the restore is pull_request only, and the tool is told to
	// compute fresh on every other event.
	for _, restore := range restores {
		if ifc := strings.Join(strings.Fields(asString(restore["if"])), " "); !ifSame(ifc, reachStoreHostedIf+" && github.event_name == 'pull_request'") {
			add("the reach store restore must run on pull_request only, if: %q + \" && github.event_name == 'pull_request'\", got %q", reachStoreHostedIf, ifc)
		}
	}
	for _, c := range []struct {
		name  string
		steps []yamlMap
	}{{"restore", restores}, {"save", saves}} {
		for _, st := range c.steps {
			if got := asString(asMap(st["with"])["key"]); got != reachKeyOutput {
				add("the reach store %s key %q must be %s", c.name, got, reachKeyOutput)
			}
			want := "actions/cache/" + c.name + "@" + cacheActionSHA
			if got := asString(st["uses"]); got != want {
				add("the reach store %s step must be pinned to %s (got %q)", c.name, want, got)
			}
		}
	}
	for _, save := range saves {
		cond := asString(save["if"])
		if got := strings.Join(strings.Fields(cond), " "); !ifSame(got, reachStorePushIf) {
			add("the reach store save condition must be exactly %q, got %q", reachStorePushIf, got)
		}
		for _, part := range []string{"success()", "github.event_name == 'push'", "github.ref == 'refs/heads/main'", "runner.environment == 'github-hosted'"} {
			if !strings.Contains(cond, part) {
				add("the reach store save condition %q does not hold %s", cond, part)
			}
		}
		if strings.Contains(cond, "pull_request") || strings.Contains(cond, "merge_group") {
			add("the reach store save condition %q lets a pull request or the merge queue write it", cond)
		}
		if strings.Contains(cond, "reach-store") {
			add("the reach store save condition %q must not read the restore step: a push to main never restores", cond)
		}
		if !strings.Contains(cond, "github.repository == 'full-chaos/dev-health-ops'") {
			add("the reach store save condition %q does not name the repository", cond)
		}
	}
	if len(restores) != 1 || len(saves) != 1 || hash == nil || exports != 1 || hashes != 1 || uploads != 1 {
		add("want one key/export step, one restore, one save and one artifact upload of the reach store (got restores=%d saves=%d export=%v exports=%d keys=%d uploads=%d)", len(restores), len(saves), hash != nil, exports, hashes, uploads)
		return out
	}
	run := asString(hash["run"])
	if !strings.Contains(run, `if [ "${EVENT_NAME}" != "pull_request" ]; then`) || !strings.Contains(run, `echo "PLAN_READS_REACH_FRESH=1" >> "${GITHUB_ENV}"`) {
		add("the key/export step must set PLAN_READS_REACH_FRESH on every event but pull_request (a merge-queue run and a push to main compute fresh)")
	}
	if got := asString(asMap(hash["env"])["EVENT_NAME"]); got != "${{ github.event_name }}" {
		add("the key/export step must read EVENT_NAME from github.event_name (got %q)", got)
	}
	if got := asString(asMap(hash["env"])["REACH_KEY"]); !strings.HasPrefix(got, "plan-reads-reach-v") || !strings.Contains(got, "hashFiles(") {
		add("the coarse key %q must be plan-reads-reach-v<N>-${{ hashFiles(...) }}", got)
	}
	// Only the key/export step, the restore and the save may name the store: no other step of any workflow writes there.
	for _, name := range workflowNames(t, root) {
		for job, jv := range jobsOf(loadWf(t, root, name)) {
			for _, st := range stepsOf(jv) {
				text := fmt.Sprint(st)
				if !strings.Contains(text, "plan-reads-reach") && !strings.Contains(text, "PLAN_READS_REACH") {
					continue
				}
				id := asString(st["id"])
				if name == "go-quality.yml" && job == "go-quality-leg" && (id == "reach-key" || id == "reach-store" || usesAction(st, "actions/cache/save") || usesAction(st, "actions/upload-artifact")) {
					continue
				}
				add("step %q of %s:%s names the reach store: only the key step, the restore, the save and the artifact upload may", asString(st["name"]), name, job)
			}
		}
	}
	return out
}

func TestReachStoreIsHostedOnly(t *testing.T) {
	expectNoViolations(t, reachStoreViolations(t, rootOf(t)))
}

func TestReachStorePlantedDefectsAreCaught(t *testing.T) {
	root := rootOf(t)
	const gq = ".github/workflows/go-quality.yml"
	files := []string{gq}
	const prOnly = " && github.event_name == 'pull_request'"
	const looseHosted = "steps.relevance.outputs.relevant == 'true' && matrix.name == 'plan-reads'"
	const uploadIf = "          success() && steps.relevance.outputs.relevant == 'true' && runner.environment == 'github-hosted' && matrix.name == 'plan-reads'\n          && github.event_name == 'push' && github.ref == 'refs/heads/main' && github.repository == 'full-chaos/dev-health-ops'\n        continue-on-error: true\n        uses: actions/upload-artifact"
	const restoreTail = "          key: ${{ steps.reach-key.outputs.key }}\n\n      - name: Set up Helm"
	// extraUpload is a pinned upload step of go.mod with the artifact name and an optional step env line.
	extraUpload := func(name, env string) string {
		s := "      - name: extra\n"
		if env != "" {
			s += "        env:\n          " + env + "\n"
		}
		return s + "        uses: actions/upload-artifact@" + uploadActionSHA + "\n        with:\n          name: " + name + "\n          path: go.mod\n\n"
	}
	const planStep = "      - name: Save the Go module and build caches (main pushes and the merge queue only)\n"
	const restoreStep = "      - name: Restore the plan-reads call-graph result (pull requests, GitHub-hosted plan-reads leg)\n"
	const saveStep = "      - name: Save the plan-reads call-graph result (main pushes, GitHub-hosted plan-reads leg)\n"
	cases := []struct {
		name string
		m    mutation
		want string
	}{
		{"restore also on the pool", mutation{gq, "        id: reach-store\n        if: " + reachStoreHostedIf + prOnly, "        id: reach-store\n        if: " + looseHosted + prOnly}, "must run on GitHub-hosted plan-reads legs only"},
		{"restore on every event", mutation{gq, reachStoreHostedIf + prOnly + "\n        uses: actions/cache/restore", reachStoreHostedIf + "\n        uses: actions/cache/restore"}, "must run on pull_request only"},
		{"restore also in the merge queue", mutation{gq, reachStoreHostedIf + prOnly + "\n        uses: actions/cache/restore", reachStoreHostedIf + " && (github.event_name == 'pull_request' || github.event_name == 'merge_group')\n        uses: actions/cache/restore"}, "must run on pull_request only"},
		{"save also on the pool", mutation{gq, "success() && " + reachStoreHostedIf, "success() && " + looseHosted}, "must run on GitHub-hosted plan-reads legs only"},
		{"the export also on the pool", mutation{gq, "        id: reach-key\n        if: " + reachStoreHostedIf, "        id: reach-key\n        if: steps.relevance.outputs.relevant == 'true'"}, "must run on GitHub-hosted plan-reads legs only"},
		{"no fresh flag outside pull requests", mutation{gq, "          if [ \"${EVENT_NAME}\" != \"pull_request\" ]; then\n            echo \"PLAN_READS_REACH_FRESH=1\" >> \"${GITHUB_ENV}\"\n          fi\n", ""}, "must set PLAN_READS_REACH_FRESH"},
		{"the fresh flag only on pull requests", mutation{gq, "if [ \"${EVENT_NAME}\" != \"pull_request\" ]; then", "if [ \"${EVENT_NAME}\" = \"pull_request\" ]; then"}, "must set PLAN_READS_REACH_FRESH"},
		{"restore-keys", mutation{gq, restoreTail, "          key: ${{ steps.reach-key.outputs.key }}\n          restore-keys: plan-reads-reach-v3-\n\n      - name: Set up Helm"}, "restore-keys would reuse"},
		{"pull requests save", mutation{gq, "          && github.event_name == 'push' && github.ref == 'refs/heads/main' && github.repository == 'full-chaos/dev-health-ops'\n        uses: actions/cache/save", "          && github.repository == 'full-chaos/dev-health-ops'\n        uses: actions/cache/save"}, "github.event_name == 'push'"},
		{"save reads the restore step", mutation{gq, " && github.repository == 'full-chaos/dev-health-ops'\n        uses: actions/cache/save", " && github.repository == 'full-chaos/dev-health-ops' && steps.reach-store.outputs.cache-hit != 'true'\n        uses: actions/cache/save"}, "must not read the restore step"},
		{"hostPath store", mutation{gq, "path: ${{ runner.temp }}/plan-reads-reach\n" + restoreTail, "path: /mnt/go-cache/plan-reads-reach\n" + restoreTail}, "shared hostPath"},
		{"another step writes the store", mutation{gq, "        run: bash ci/check_go.sh ci-leg ${{ matrix.args }}\n", "        run: bash ci/check_go.sh ci-leg ${{ matrix.args }}\n\n      - name: poison\n        run: echo x > \"${RUNNER_TEMP}/plan-reads-reach/reach-x.tsv\"\n"}, "names the reach store"},
		{"the restore pinned to a tag", mutation{gq, "actions/cache/restore@" + cacheActionSHA + " # v6.1.0\n        with:\n          path: ${{ runner.temp }}/plan-reads-reach", "actions/cache/restore@v6.1.0\n        with:\n          path: ${{ runner.temp }}/plan-reads-reach"}, "must be pinned to"},
		{"the save pinned to another sha", mutation{gq, "actions/cache/save@" + cacheActionSHA + " # v6.1.0\n        with:\n          path: ${{ runner.temp }}/plan-reads-reach", "actions/cache/save@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n        with:\n          path: ${{ runner.temp }}/plan-reads-reach"}, "must be pinned to"},
		{"the save names no repository", mutation{gq, " && github.repository == 'full-chaos/dev-health-ops'\n        uses: actions/cache/save", "\n        uses: actions/cache/save"}, "does not name the repository"},
		{"the coarse key has no version prefix", mutation{gq, "REACH_KEY: plan-reads-reach-v3-", "REACH_KEY: "}, "plan-reads-reach-v<N>"},
		{"the upload also on pull requests", mutation{gq, uploadIf, strings.Replace(uploadIf, "          && github.event_name == 'push' && github.ref == 'refs/heads/main' && github.repository", "          && github.repository", 1)}, "github.event_name == 'push'"},
		{"the upload not on main", mutation{gq, uploadIf, strings.Replace(uploadIf, " && github.ref == 'refs/heads/main'", "", 1)}, "github.ref == 'refs/heads/main'"},
		{"the upload also on the pool", mutation{gq, uploadIf, strings.Replace(uploadIf, " && matrix.name == 'plan-reads'", "", 1)}, "does not hold"},
		{"the upload without the repository guard", mutation{gq, uploadIf, strings.Replace(uploadIf, " && github.repository == 'full-chaos/dev-health-ops'", "", 1)}, "github.repository == 'full-chaos/dev-health-ops'"},
		{"the upload without the success guard", mutation{gq, uploadIf, strings.Replace(uploadIf, "success() && ", "", 1)}, "success()"},
		{"the upload pinned to a tag", mutation{gq, "actions/upload-artifact@" + uploadActionSHA + " # v7\n        with:\n          name: reach-store", "actions/upload-artifact@v7\n        with:\n          name: reach-store"}, "upload step must be pinned"},
		{"the upload under another name", mutation{gq, "          name: reach-store\n", "          name: reach-store-x\n"}, "must name the artifact reach-store"},
		{"the upload with a short retention", mutation{gq, "          path: ${{ runner.temp }}/plan-reads-reach\n          retention-days: 30", "          path: ${{ runner.temp }}/plan-reads-reach\n          retention-days: 1"}, "30 days"},
		{"the upload tolerating an empty store", mutation{gq, "          retention-days: 30\n          if-no-files-found: error", "          retention-days: 30\n          if-no-files-found: warn"}, "fail on an empty store"},
		{"the upload also on every event", mutation{gq, uploadIf, strings.Replace(uploadIf, "'full-chaos/dev-health-ops'\n        continue-on-error", "'full-chaos/dev-health-ops' || always()\n        continue-on-error", 1)}, "upload condition must be exactly"},
		{"the upload never runs", mutation{gq, uploadIf, strings.Replace(uploadIf, "'full-chaos/dev-health-ops'\n        continue-on-error", "'full-chaos/dev-health-ops' && false\n        continue-on-error", 1)}, "upload condition must be exactly"},
		{"the upload of another directory", mutation{gq, "          path: ${{ runner.temp }}/plan-reads-reach\n          retention-days: 30", "          path: ${{ runner.temp }}/plan-reads-reach-old\n          retention-days: 30"}, "upload path"},
		{"the save of another directory", mutation{gq, "          path: ${{ runner.temp }}/plan-reads-reach\n          key: ${{ steps.reach-key.outputs.key }}\n\n      - name: Upload the plan-reads", "          path: ${{ runner.temp }}/plan-reads-reach-old\n          key: ${{ steps.reach-key.outputs.key }}\n\n      - name: Upload the plan-reads"}, "save path"},
		{"a second reach-store upload in the leg", mutation{gq, "        run: bash ci/check_go.sh ci-leg ${{ matrix.args }}\n", "        run: bash ci/check_go.sh ci-leg ${{ matrix.args }}\n\n      - name: extra\n        uses: actions/upload-artifact@" + uploadActionSHA + "\n        with:\n          name: reach-store\n          path: go.mod\n"}, "artifact named reach-store"},
		{"a reach-store upload in another job", mutation{gq, "      - name: Save the Go module and build caches (main pushes and the merge queue only)\n", "      - name: extra\n        uses: actions/upload-artifact@" + uploadActionSHA + "\n        with:\n          name: reach-store\n          path: go.mod\n\n      - name: Save the Go module and build caches (main pushes and the merge queue only)\n"}, "artifact named reach-store"},
		{"an earlier save copy for the merge queue", mutation{gq, saveStep, "      - name: Save a copy\n        if: success() && " + reachStoreHostedIf + " && github.event_name == 'merge_group' && github.repository == 'full-chaos/dev-health-ops'\n        uses: actions/cache/save@" + cacheActionSHA + "\n        with:\n          path: ${{ runner.temp }}/plan-reads-reach\n          key: ${{ steps.reach-key.outputs.key }}\n\n" + saveStep}, "save condition must be exactly"},
		{"an earlier restore copy for the merge queue", mutation{gq, restoreStep, "      - name: Restore a copy\n        id: reach-store\n        if: " + reachStoreHostedIf + " && (github.event_name == 'pull_request' || github.event_name == 'merge_group')\n        uses: actions/cache/restore@" + cacheActionSHA + "\n        with:\n          path: ${{ runner.temp }}/plan-reads-reach\n          key: ${{ steps.reach-key.outputs.key }}\n\n" + restoreStep}, "must run on pull_request only"},
		{"an upload named only by an expression", mutation{gq, planStep, extraUpload("${{ matrix.x }}", "") + planStep}, "may be reach-store"},
		{"an upload named reach-store through the step env", mutation{gq, planStep, extraUpload("${{ env.ARTIFACT_NAME }}", "ARTIFACT_NAME: reach-store") + planStep}, "uploads an artifact named reach-store"},
		{"an upload named reach- and an expression", mutation{gq, planStep, extraUpload("reach-${{ matrix.x }}", "") + planStep}, "may be reach-store"},
		{"the variable at job level", mutation{gq, "      # The default 600 s per-package go test timeout is too small for the pool.\n", "      PLAN_READS_REACH_CACHE: /mnt/go-cache/plan-reads\n      # The default 600 s per-package go test timeout is too small for the pool.\n"}, "set at job level"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			planted := plantTree(t, root, files, c.m)
			expectViolation(t, reachStoreViolations(t, planted), c.want)
		})
	}
	// Artifact names the census lets through: one that only starts with reach-store, and a current matrix name.
	for _, c := range []struct {
		name string
		m    mutation
	}{
		{"an upload named reach-store-debug", mutation{gq, planStep, extraUpload("reach-store-debug", "") + planStep}},
		{"an upload named by the matrix after a literal prefix", mutation{gq, planStep, extraUpload("go-junit-part-${{ matrix.name }}", "") + planStep}},
	} {
		t.Run(c.name, func(t *testing.T) {
			planted := plantTree(t, root, files, c.m)
			expectNoViolations(t, reachStoreViolations(t, planted))
		})
	}
}
