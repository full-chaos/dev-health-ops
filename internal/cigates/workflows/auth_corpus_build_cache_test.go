package workflows_test

import (
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
)

// CHAOS-13520: the auth-corpus-queue legs build their six images with docker/bake-action (compose.yml, the corpus override and
// ci/auth_corpus.bake.hcl, group authcorpus) from a gha cache. Only auth-corpus-image-cache (a push to main of this repository,
// contents: read, no secret) sets AUTH_CORPUS_CACHE_WRITE=1, the one switch that turns on the cache-to lines of the bake file; a
// pull request leg reads the cache and never writes it. The cache token stays inside the bake action (no shell step reads it),
// and the corpus script starts the loaded images with --no-build (AUTH_CORPUS_PREBUILT_TAG = the tag the bake step loads).

const bakeAction = "docker/bake-action@59cb1203cd42bcefd40a1b6d73b589e48c86040e"

var (
	bakeGroupRe   = regexp.MustCompile(`(?s)group "authcorpus" \{\s*targets = \[([^\]]*)\]`)
	bakeTargetRe  = regexp.MustCompile(`(?s)target "([a-z0-9-]+)" \{(.*?)\n\}`)
	bakeFromRe    = regexp.MustCompile(`cache-from = \["type=gha,scope=authcorpus-([a-z0-9-]+)"\]`)
	bakeToGatedRe = regexp.MustCompile(`cache-to\s+= AUTH_CORPUS_CACHE_WRITE == "1" \? \["type=gha,scope=authcorpus-([a-z0-9-]+),mode=max"\] : \[\]`)
)

const seedIf = "github.event_name == 'push' && github.ref == 'refs/heads/main' && github.repository == 'full-chaos/dev-health-ops'"

// seedIfPlant is seedIf with only the event term widened: the repository term stays, so the guard must catch the event.
var seedIfPlant = "github.event_name != 'merge_group' && github.ref == 'refs/heads/main' && github.repository == 'full-chaos/dev-health-ops'"

func TestAuthCorpusSeedIfPlantWidensOnlyTheEventTerm(t *testing.T) {
	want := strings.Replace(seedIf, "github.event_name == 'push'", "github.event_name != 'merge_group'", 1)
	if seedIfPlant != want {
		t.Errorf("the seed-if plant is %q, want %q: it must keep the repository term", seedIfPlant, want)
	}
}

// corpusBakeSteps returns every docker/bake-action step of a job: the guard and the plants select the bake step through it.
func corpusBakeSteps(steps []yamlMap) []yamlMap {
	var out []yamlMap
	for _, s := range steps {
		if strings.HasPrefix(asString(s["uses"]), "docker/bake-action@") {
			out = append(out, s)
		}
	}
	return out
}

func authCorpusCacheViolations(doc yamlMap, hcl string) []string {
	var out []string
	add := func(f string, a ...any) { out = append(out, fmt.Sprintf(f, a...)) }

	var group []string
	if m := bakeGroupRe.FindStringSubmatch(hcl); m != nil {
		for _, f := range strings.Split(m[1], ",") {
			if f = strings.Trim(strings.TrimSpace(f), `"`); f != "" {
				group = append(group, f)
			}
		}
	}
	sort.Strings(group)
	if len(group) != 6 {
		add("ci/auth_corpus.bake.hcl: group authcorpus must hold the six images the corpus runs, got %v", group)
	}
	defined := map[string]bool{}
	for _, m := range bakeTargetRe.FindAllStringSubmatch(hcl, -1) {
		name, body := m[1], m[2]
		defined[name] = true
		from := bakeFromRe.FindStringSubmatch(body)
		if from == nil || from[1] != name {
			add("ci/auth_corpus.bake.hcl: target %s must read only its own scope authcorpus-%s", name, name)
		}
		to := bakeToGatedRe.FindStringSubmatch(body)
		if to == nil || to[1] != name || strings.Count(body, "cache-to") != 1 {
			add("ci/auth_corpus.bake.hcl: target %s must write cache-to only when AUTH_CORPUS_CACHE_WRITE is 1, to its own scope", name)
		}
	}
	for _, g := range group {
		if !defined[g] {
			add("ci/auth_corpus.bake.hcl: group target %s has no cache settings", g)
		}
	}
	if len(defined) != len(group) {
		add("ci/auth_corpus.bake.hcl: %d targets for a group of %d", len(defined), len(group))
	}

	jobs := jobsOf(doc)
	for _, jobName := range []string{"auth-corpus-queue", "auth-corpus-image-cache"} {
		for _, s := range stepsOf(jobs[jobName]) {
			if r := asString(s["run"]); strings.Contains(r, "ACTIONS_RUNTIME_TOKEN") || strings.Contains(r, "ACTIONS_CACHE_URL") || strings.Contains(r, "ACTIONS_RESULTS_URL") {
				add("%s: a shell step reads the actions cache token or URL", jobName)
			}
		}
		bakes := corpusBakeSteps(stepsOf(jobs[jobName]))
		if len(bakes) == 0 {
			add("%s has no docker/bake-action step", jobName)
			continue
		}
		if len(bakes) > 1 {
			add("%s has more than one docker/bake-action step (%d): the guard cannot tell which one builds the corpus images", jobName, len(bakes))
			continue
		}
		b := bakes[0]
		if !strings.HasPrefix(asString(b["uses"]), bakeAction) {
			add("%s: the bake step must use %s, got %q", jobName, bakeAction, asString(b["uses"]))
		}
		if withString(b, "load") != "true" || withString(b, "source") != "." || withString(b, "targets") != "authcorpus" {
			add("%s: the bake step must build group authcorpus of the checkout (source: .) and load the images", jobName)
		}
		if files := strings.Fields(withString(b, "files")); strings.Join(files, " ") != "compose.yml ci/auth_corpus_external.override.yml ci/auth_corpus.bake.hcl" {
			add("%s: the bake files must be compose.yml, the corpus override and ci/auth_corpus.bake.hcl, got %v", jobName, files)
		}
		if withString(b, "set") != "" {
			add("%s: the bake step sets no value: the cache lines live in ci/auth_corpus.bake.hcl", jobName)
		}
		env := asMap(b["env"])
		if tag := asString(env["AUTH_CORPUS_IMAGE_TAG"]); tag != "ci-prebuilt" {
			add("%s: the bake step must tag the stub images ci-prebuilt (AUTH_CORPUS_IMAGE_TAG), got %q", jobName, tag)
		}
		// The bake parse needs every no-default interpolation of compose.yml and the corpus override.
		for _, v := range []string{"BUGSINK_SECRET_KEY", "AUTH_CORPUS_STUB_DIR", "AUTH_CORPUS_API_PORT", "AUTH_CORPUS_OPERATOR_PORT"} {
			if asString(env[v]) == "" {
				add("%s: the bake step must set %s for the compose parse", jobName, v)
			}
		}
		write := asString(env["AUTH_CORPUS_CACHE_WRITE"])
		switch {
		case jobName == "auth-corpus-queue" && write != "":
			add("auth-corpus-queue: a pull request leg must never write the cache, got AUTH_CORPUS_CACHE_WRITE %q", write)
		case jobName == "auth-corpus-image-cache" && write != "1":
			add("auth-corpus-image-cache must write the cache (AUTH_CORPUS_CACHE_WRITE 1), got %q", write)
		}
		if strings.Contains(fmt.Sprint(asMap(jobs[jobName])["env"]), "AUTH_CORPUS_CACHE_WRITE") {
			add("%s: AUTH_CORPUS_CACHE_WRITE belongs on the seed job's bake step only", jobName)
		}
	}
	for _, s := range stepsOf(jobs["auth-corpus-queue"]) {
		if r := asString(s["run"]); strings.Contains(r, "ci/auth_corpus_external.sh") {
			if env := asString(asMap(s["env"])["AUTH_CORPUS_PREBUILT_TAG"]); env != "ci-prebuilt" {
				add("auth-corpus-queue step %q must set AUTH_CORPUS_PREBUILT_TAG ci-prebuilt, so the script starts the baked images with --no-build; got %q", asString(s["name"]), env)
			}
		}
	}
	seed := asMap(jobs["auth-corpus-image-cache"])
	if cond := asString(seed["if"]); !ifSame(cond, seedIf) {
		add("auth-corpus-image-cache must run only on a push to main of this repository, got if: %q", cond)
	}
	if perms := asMap(seed["permissions"]); len(perms) != 1 || asString(perms["contents"]) != "read" {
		add("auth-corpus-image-cache must hold exactly contents: read, got %v", seed["permissions"])
	}
	if strings.Contains(fmt.Sprint(seed), "secrets.") {
		add("auth-corpus-image-cache must read no secret")
	}
	if strings.Contains(fmt.Sprint(asMap(jobs["auth-gate"])["needs"]), "auth-corpus-image-cache") {
		add("auth-gate must not need the cache seed job")
	}
	return out
}

func authCorpusCacheInputs(t *testing.T, root string) (string, string) {
	t.Helper()
	return readFile(t, filepath.Join(root, ".github/workflows/go-auth-service.yml")), readFile(t, filepath.Join(root, "ci/auth_corpus.bake.hcl"))
}

func TestAuthCorpusBuildCacheIsReadOnlyOnPullRequests(t *testing.T) {
	wf, hcl := authCorpusCacheInputs(t, rootOf(t))
	if v := authCorpusCacheViolations(parseYAML(t, wf, "go-auth-service.yml"), hcl); len(v) > 0 {
		t.Fatal(strings.Join(v, "\n"))
	}
}

// corpusStep returns the first step of the job that matches, failing the test when none does: a plant on a missing step proves nothing.
func corpusStep(t *testing.T, doc yamlMap, job string, match func(yamlMap) bool) yamlMap {
	t.Helper()
	for _, s := range stepsOf(jobsOf(doc)[job]) {
		if match(s) {
			return s
		}
	}
	t.Fatalf("planted defect did not land: no matching step in job %s", job)
	return nil
}

func corpusBake(t *testing.T, doc yamlMap, job string) yamlMap {
	t.Helper()
	bakes := corpusBakeSteps(stepsOf(jobsOf(doc)[job]))
	if len(bakes) != 1 {
		t.Fatalf("planted defect did not land: job %s has %d docker/bake-action steps, want exactly 1", job, len(bakes))
	}
	return bakes[0]
}

func corpusScriptStep(t *testing.T, doc yamlMap) yamlMap {
	return corpusStep(t, doc, "auth-corpus-queue", func(s yamlMap) bool { return strings.Contains(asString(s["run"]), "ci/auth_corpus_external.sh") })
}

func TestAuthCorpusBuildCachePlantedDefectsAreCaught(t *testing.T) {
	wf, hcl := authCorpusCacheInputs(t, rootOf(t))
	for _, c := range []struct {
		name, hclOld, hclNew string
		edit                 func(t *testing.T, doc yamlMap)
		want                 string
	}{
		{name: "a pull request leg writes the cache", edit: func(t *testing.T, doc yamlMap) {
			asMap(corpusBake(t, doc, "auth-corpus-queue")["env"])["AUTH_CORPUS_CACHE_WRITE"] = "1"
		}, want: "must never write the cache"},
		{name: "the bake file writes unconditionally", hclOld: `cache-to   = AUTH_CORPUS_CACHE_WRITE == "1" ? ["type=gha,scope=authcorpus-smtpsink,mode=max"] : []`, hclNew: `cache-to   = ["type=gha,scope=authcorpus-smtpsink,mode=max"]`, want: "only when AUTH_CORPUS_CACHE_WRITE is 1"},
		{name: "a target reads another scope", hclOld: `cache-from = ["type=gha,scope=authcorpus-go-api"]`, hclNew: `cache-from = ["type=gha,scope=authcorpus-auth-service"]`, want: "only its own scope"},
		{name: "the seed job runs on pull requests", edit: func(t *testing.T, doc yamlMap) {
			asMap(jobsOf(doc)["auth-corpus-image-cache"])["if"] = seedIfPlant
		}, want: "only on a push to main"},
		{name: "a disabled duplicate bake step precedes the real one", edit: func(t *testing.T, doc yamlMap) {
			steps := asList(asMap(jobsOf(doc)["auth-corpus-queue"])["steps"])
			real := corpusBake(t, doc, "auth-corpus-queue")
			decoy := yamlMap{}
			for k, v := range real {
				decoy[k] = v
			}
			decoy["if"] = "false"
			at := slices.IndexFunc(steps, func(s any) bool { return asString(asMap(s)["uses"]) == asString(real["uses"]) })
			asMap(jobsOf(doc)["auth-corpus-queue"])["steps"] = slices.Insert(steps, at, any(decoy))
		}, want: "more than one docker/bake-action step"},
		{name: "the seed job gets a wider token", edit: func(t *testing.T, doc yamlMap) {
			asMap(asMap(jobsOf(doc)["auth-corpus-image-cache"])["permissions"])["actions"] = "write"
		}, want: "exactly contents: read"},
		{name: "the seed job reads a secret", edit: func(t *testing.T, doc yamlMap) {
			asMap(jobsOf(doc)["auth-corpus-image-cache"])["env"] = yamlMap{"T": "${{ secrets.GITHUB_TOKEN }}"}
		}, want: "must read no secret"},
		{name: "the bake parse lacks the stub directory", edit: func(t *testing.T, doc yamlMap) {
			env := asMap(corpusBake(t, doc, "auth-corpus-queue")["env"])
			if _, ok := env["AUTH_CORPUS_STUB_DIR"]; !ok {
				t.Fatal("planted defect did not land: the bake step sets no AUTH_CORPUS_STUB_DIR")
			}
			delete(env, "AUTH_CORPUS_STUB_DIR")
		}, want: "AUTH_CORPUS_STUB_DIR"},
		{name: "the legs rebuild instead of using the baked images", edit: func(t *testing.T, doc yamlMap) {
			env := asMap(corpusScriptStep(t, doc)["env"])
			if _, ok := env["AUTH_CORPUS_PREBUILT_TAG"]; !ok {
				t.Fatal("planted defect did not land: the script step sets no AUTH_CORPUS_PREBUILT_TAG")
			}
			delete(env, "AUTH_CORPUS_PREBUILT_TAG")
		}, want: "AUTH_CORPUS_PREBUILT_TAG"},
		{name: "a shell step reads the cache token", edit: func(t *testing.T, doc yamlMap) {
			step := corpusScriptStep(t, doc)
			step["run"] = "echo \"${ACTIONS_RUNTIME_TOKEN}\"; " + asString(step["run"])
		}, want: "reads the actions cache token"},
	} {
		doc, h := parseYAML(t, wf, c.name), hcl
		if c.edit != nil {
			c.edit(t, doc)
		}
		if c.hclOld != "" {
			if strings.Count(h, c.hclOld) != 1 {
				t.Fatalf("%s: the plant anchor occurs %d times", c.name, strings.Count(h, c.hclOld))
			}
			h = strings.Replace(h, c.hclOld, c.hclNew, 1)
		}
		v := strings.Join(authCorpusCacheViolations(doc, h), "\n")
		if !strings.Contains(v, c.want) {
			t.Errorf("%s: want a violation naming %q, got:\n%s", c.name, c.want, v)
		}
	}
}
