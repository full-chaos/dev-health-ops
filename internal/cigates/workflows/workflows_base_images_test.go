package workflows_test

import (
	"bytes"
	"fmt"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/cienv"
)

// CHAOS-10366 (part A): the two base images every Go image build starts from (the golang build image and the debian runtime
// image of docker/go-api-tools.Dockerfile) are mirrored to ghcr.io/full-chaos by mirror-test-images.yml, from ci/base_images.tsv,
// by digest. The Dockerfiles pull them from there, not from mirror.gcr.io (which answers 429 under load). This gate holds: the tsv names
// exactly go-build and tools-runtime and parses through the one reader (ci/builder_images.sh); every Dockerfile pin is that
// same ref (the registry prefix aside); the mirror workflow resolves the tsv in BOTH of its resolve steps, runs the anonymous
// digest check after the publish, and starts on a change of either file.

const baseImagesOwner = "full-chaos"

var baseImageDockerfiles = []string{
	"docker/go-worker.Dockerfile", "docker/smtpsink.Dockerfile", "docker/providerstub.Dockerfile", "docker/idpstub.Dockerfile", "docker/go-api-tools.Dockerfile",
}

var baseImageFiles = append([]string{
	"compose.yml", "ci/builder_images.sh", "ci/builder_images.tsv", "ci/base_images.tsv", "ci/verify_base_images.sh", mirrorWf,
}, baseImageDockerfiles...)

var baseImageArg = regexp.MustCompile(`(?m)^ARG (GO_BUILD_IMAGE|TOOLS_RUNTIME_IMAGE)="([^"]+)"$`)

func baseImagesDeclared(t *testing.T, root string) (map[string]string, string, int) {
	t.Helper()
	cmd := exec.Command("bash", filepath.Join(root, "ci", "builder_images.sh"), baseImagesOwner, "ci/base_images.tsv")
	cmd.Dir = root
	cmd.Env = cienv.Scrubbed()
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	code := 0
	if err := cmd.Run(); err != nil {
		ee, ok := err.(*exec.ExitError)
		if !ok {
			t.Fatal(err)
		}
		code = ee.ExitCode()
	}
	declared := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
		f := strings.Split(line, "\t")
		if len(f) == 3 && f[0] == "upstream" {
			declared[f[1]] = f[2]
		}
	}
	return declared, errb.String(), code
}

// stripRegistry removes the owner-qualified ghcr prefix of a Dockerfile pin.
func stripRegistry(ref string) (string, bool) {
	for _, p := range []string{"ghcr.io/" + baseImagesOwner + "/"} {
		if rest, ok := strings.CutPrefix(ref, p); ok {
			return rest, true
		}
	}
	return ref, false
}

func baseImagesViolations(t *testing.T, root string) []string {
	t.Helper()
	declared, stderr, code := baseImagesDeclared(t, root)
	if code != 0 {
		return []string{"ci/builder_images.sh ci/base_images.tsv failed: " + stderr}
	}
	var out []string
	if len(declared) != 2 || declared["go-build"] == "" || declared["tools-runtime"] == "" {
		out = append(out, fmt.Sprintf("ci/base_images.tsv must name exactly go-build and tools-runtime, got %v", declared))
	}
	want := map[string]string{"GO_BUILD_IMAGE": declared["go-build"], "TOOLS_RUNTIME_IMAGE": declared["tools-runtime"]}
	seen := map[string]int{}
	for _, f := range baseImageDockerfiles {
		for _, m := range baseImageArg.FindAllStringSubmatch(readFile(t, filepath.Join(root, f)), -1) {
			seen[m[1]]++
			rest, ok := stripRegistry(m[2])
			if !ok {
				out = append(out, fmt.Sprintf("%s: ARG %s=%q names a registry other than ghcr.io/%s", f, m[1], m[2], baseImagesOwner))
				continue
			}
			if rest != want[m[1]] {
				out = append(out, fmt.Sprintf("%s: ARG %s pins %q, but ci/base_images.tsv declares %q (the digest and tag must match)", f, m[1], rest, want[m[1]]))
			}
		}
	}
	if seen["GO_BUILD_IMAGE"] != 5 || seen["TOOLS_RUNTIME_IMAGE"] != 1 {
		out = append(out, fmt.Sprintf("the Dockerfile walk found GO_BUILD_IMAGE x%d and TOOLS_RUNTIME_IMAGE x%d, want x5 and x1: the walk found nothing to hold", seen["GO_BUILD_IMAGE"], seen["TOOLS_RUNTIME_IMAGE"]))
	}

	var compose struct {
		Services map[string]struct {
			Image string `yaml:"image"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal([]byte(readFile(t, filepath.Join(root, "compose.yml"))), &compose); err != nil {
		t.Fatalf("compose.yml: %v", err)
	}
	var goServices, goImages []string
	names := make([]string, 0, len(compose.Services))
	for name := range compose.Services {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if img := expandDefaults(compose.Services[name].Image, nil); strings.Contains(img, "/library/golang:") {
			goServices = append(goServices, name)
			goImages = append(goImages, img)
		}
	}
	if len(goServices) != 1 {
		out = append(out, fmt.Sprintf("compose.yml: found %d image refs naming library/golang: (one per service), want exactly 1 (the GO_BUILD_IMAGE builder): the walk found nothing to hold", len(goServices)))
	} else if wantRef := "ghcr.io/" + baseImagesOwner + "/" + want["GO_BUILD_IMAGE"]; goImages[0] != wantRef {
		out = append(out, fmt.Sprintf("compose.yml: service %s builder image pins %q, but ci/base_images.tsv go-build (GO_BUILD_IMAGE) declares %q (the digest and tag must match)", goServices[0], goImages[0], wantRef))
	} else if goServices[0] != "auth-issuer-tls-init" {
		out = append(out, fmt.Sprintf("compose.yml: the GO_BUILD_IMAGE builder must be the service auth-issuer-tls-init, got %s", goServices[0]))
	}

	doc := loadWf(t, root, "mirror-test-images.yml")
	resolve := `ci/builder_images.sh "${OWNER}" ci/base_images.tsv`
	for _, job := range []string{"precheck", "mirror"} {
		found := false
		for _, s := range stepsOf(jobsOf(doc)[job]) {
			if asString(s["id"]) == "images" && strings.Contains(asString(s["run"]), resolve) {
				found = true
			}
		}
		if !found {
			out = append(out, fmt.Sprintf("mirror-test-images.yml: job %s: the `images` resolve step does not read ci/base_images.tsv through `%s`", job, resolve))
		}
	}
	verifyAt, digestAt := -1, -1
	for i, s := range stepsOf(jobsOf(doc)["mirror"]) {
		if strings.Contains(asString(s["run"]), `bash ci/verify_base_images.sh "${OWNER}"`) {
			verifyAt = i
			if t := fmt.Sprint(s); strings.Contains(t, "secrets.") || strings.Contains(t, "GITHUB_TOKEN") {
				out = append(out, "mirror-test-images.yml: the anonymous base-image check must use no secret and no token")
			}
		}
		if asString(s["name"]) == "Verify every mirrored digest matches upstream" {
			digestAt = i
		}
	}
	if verifyAt < 0 {
		out = append(out, "mirror-test-images.yml: job mirror has no step running `bash ci/verify_base_images.sh \"${OWNER}\"` (the published digest is never compared to the pin anonymously)")
	} else if digestAt >= 0 && verifyAt < digestAt {
		out = append(out, "mirror-test-images.yml: the anonymous base-image check must run AFTER the publish and its digest verification")
	}
	on := asMap(doc["on"])
	for _, event := range []string{"push", "pull_request"} {
		paths := map[string]bool{}
		for _, p := range asList(asMap(on[event])["paths"]) {
			paths[asString(p)] = true
		}
		for _, want := range []string{"ci/base_images.tsv", "ci/verify_base_images.sh"} {
			if !paths[want] {
				out = append(out, fmt.Sprintf("mirror-test-images.yml: %s paths lack %s (a change of it would not start the mirror)", event, want))
			}
		}
	}
	return out
}

func TestBaseImagesMirrored(t *testing.T) {
	expectNoViolations(t, baseImagesViolations(t, repoRoot(t)))
}

func TestBaseImagesPlantedDefects(t *testing.T) {
	root := repoRoot(t)
	cases := []struct {
		name string
		muts []mutation
		want []string
	}{
		{"a tsv ref loses its digest pin", []mutation{{"ci/base_images.tsv", "library/golang:1.27.5-alpine@sha256:", "library/golang:1.27.5-alpine@sha1:"}}, []string{"ci/builder_images.sh ci/base_images.tsv failed", "@sha256"}},
		{"a tsv ref has no digest at all", []mutation{{"ci/base_images.tsv", "library/golang:1.27.5-alpine@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d", "library/golang:1.27.5-alpine"}}, []string{"ci/builder_images.sh ci/base_images.tsv failed"}},
		{"a third image is added to the tsv", []mutation{{"ci/base_images.tsv", "tools-runtime\t", "extra\tlibrary/alpine:3@sha256:" + strings.Repeat("a", 64) + "\ntools-runtime\t"}}, []string{"must name exactly go-build and tools-runtime"}},
		{"a Dockerfile digest drifts from the tsv", []mutation{{"docker/smtpsink.Dockerfile", "@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d", "@sha256:" + strings.Repeat("b", 64)}}, []string{"docker/smtpsink.Dockerfile", "GO_BUILD_IMAGE", "digest and tag must match"}},
		{"the compose builder digest drifts alone", []mutation{{"compose.yml", "library/golang:1.27.5-alpine@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d", "library/golang:1.27.5-alpine@sha256:" + strings.Repeat("b", 64)}}, []string{"compose.yml", "GO_BUILD_IMAGE", "ci/base_images.tsv"}},
		{"the compose builder ref drops the library golang name", []mutation{{"compose.yml", "image: ghcr.io/full-chaos/library/golang:", "image: ghcr.io/full-chaos/library/golangx:"}}, []string{"compose.yml", "found 0 image refs"}},
		{"an x- extension holds the right ref while the service image drifts", []mutation{
			{"compose.yml", "library/golang:1.27.5-alpine@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d", "library/golang:1.27.5-alpine@sha256:" + strings.Repeat("b", 64) + " # builder"},
			{"compose.yml", "\nservices:\n", "\nx-go-builder:\n  image: ghcr.io/full-chaos/library/golang:1.27.5-alpine@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d\n\nservices:\n"},
		}, []string{"compose.yml", "auth-issuer-tls-init", "GO_BUILD_IMAGE", "ci/base_images.tsv"}},
		{"the runtime pin drifts", []mutation{{"docker/go-api-tools.Dockerfile", "@sha256:88200866dfff7ea7f5cbcb6ec7c8a701889efe6fe859fe64d6990e4b07ea4171", "@sha256:" + strings.Repeat("c", 64)}}, []string{"TOOLS_RUNTIME_IMAGE"}},
		{"a Dockerfile pin names another registry", []mutation{{"docker/providerstub.Dockerfile", "ARG GO_BUILD_IMAGE=\"ghcr.io/full-chaos/", "ARG GO_BUILD_IMAGE=\"mirror.gcr.io/"}}, []string{"names a registry other than"}},
		{"the precheck resolve step stops reading the tsv", []mutation{{mirrorWf, `bash ci/builder_images.sh "${OWNER}" ci/base_images.tsv`, `bash ci/builder_images.sh "${OWNER}"`}}, []string{"job precheck", "does not read ci/base_images.tsv"}},
		{"the anonymous check is gone", []mutation{{mirrorWf, `bash ci/verify_base_images.sh "${OWNER}"`, `true "${OWNER}"`}}, []string{"has no step running"}},
		{"the push filter lacks the tsv", []mutation{{mirrorWf, "      - ci/base_images.tsv\n", ""}}, []string{"paths lack ci/base_images.tsv"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tree := plantTree(t, root, baseImageFiles, c.muts...)
			expectViolation(t, baseImagesViolations(t, tree), c.want...)
		})
	}
}

// The compose.yml builder pin is read as YAML: a quoted value or a trailing comment is the same pin.
func TestBaseImagesComposeBuilderSpellingsPass(t *testing.T) {
	root := repoRoot(t)
	const line = "image: ghcr.io/full-chaos/library/golang:1.27.5-alpine@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d"
	for _, c := range []struct{ name, to string }{
		{"quoted", "image: \"ghcr.io/full-chaos/library/golang:1.27.5-alpine@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d\""},
		{"trailing comment", line + " # the Go builder"},
		{"quoted with trailing comment", "image: \"ghcr.io/full-chaos/library/golang:1.27.5-alpine@sha256:373193bcdbf03ded14f4fce730caddd5fd877bebf719d7829c50a75589e45c8d\" # the Go builder"},
	} {
		t.Run(c.name, func(t *testing.T) {
			tree := plantTree(t, root, baseImageFiles, mutation{"compose.yml", line, c.to})
			expectNoViolations(t, baseImagesViolations(t, tree))
		})
	}
}

// CHAOS-10366 (part A, safety): the mirror workflow must never publish from a pull_request run. A PR run used to reach the
// mirror job (when the precheck found an image missing) with a workflow-wide packages: write token, so a PR pushed new
// packages into ghcr.io/full-chaos before any review. The shape held here:
//   - workflow-level permissions grant no write; the ONE job that publishes (mirror) holds packages: write;
//   - the mirror job runs only on a push, a workflow_dispatch or the weekly schedule, and only from refs/heads/main;
//   - on a pull_request the job `dry-run` runs with packages: read, no login, no secret and no step that can push, and
//     verifies each pinned base-image digest at its source.

const mirrorPublishIf = "github.ref == 'refs/heads/main' && (github.event_name == 'push' || github.event_name == 'workflow_dispatch' || github.event_name == 'schedule')"

func permissionsOf(v any) map[string]string {
	out := map[string]string{}
	for k, val := range asMap(v) {
		out[k] = asString(val)
	}
	return out
}

func permsEqual(got map[string]string, want map[string]string) bool {
	if len(got) != len(want) {
		return false
	}
	for k, v := range want {
		if got[k] != v {
			return false
		}
	}
	return true
}

var pushingCommand = regexp.MustCompile(`imagetools\s+create|docker\s+push|buildx\s+build[^\n]*--push|\bcrane\s+(push|copy|cp)\b|\bskopeo\s+copy\b`)

func mirrorPushGuardViolations(t *testing.T, root string) []string {
	t.Helper()
	doc := loadWf(t, root, "mirror-test-images.yml")
	var out []string
	for k, v := range permissionsOf(doc["permissions"]) {
		if v == "write" {
			out = append(out, fmt.Sprintf("mirror-test-images.yml: workflow-level permissions must grant no write (got %s: write): a job without its own permissions would inherit it, pull_request runs included", k))
		}
	}
	jobs := jobsOf(doc)
	for _, name := range sortedKeys(jobs) {
		perms := permissionsOf(asMap(jobs[name])["permissions"])
		for k, v := range perms {
			if v == "write" && !(name == "mirror" && k == "packages") {
				out = append(out, fmt.Sprintf("mirror-test-images.yml: job %s holds %s: write; only the mirror job may hold packages: write", name, k))
			}
		}
		if name != "mirror" {
			for _, s := range stepsOf(jobs[name]) {
				if pushingCommand.MatchString(asString(s["run"])) {
					out = append(out, fmt.Sprintf("mirror-test-images.yml: job %s runs a command that pushes to a registry; only the mirror job may", name))
				}
			}
		}
	}
	mirror := asMap(jobs["mirror"])
	if mirror == nil {
		return append(out, "mirror-test-images.yml: job mirror is missing")
	}
	if got := ifSquash(asString(mirror["if"])); !ifSame(got, mirrorPublishIf) {
		out = append(out, "mirror-test-images.yml: the mirror if must be the ref guard `"+mirrorPublishIf+"` (publish only from main, never on a pull_request), got: "+got)
	}
	if !permsEqual(permissionsOf(mirror["permissions"]), map[string]string{"contents": "read", "packages": "write"}) {
		out = append(out, "mirror-test-images.yml: job mirror permissions must be exactly contents: read, packages: write")
	}
	dry := asMap(jobs["dry-run"])
	if dry == nil {
		return append(out, "mirror-test-images.yml: job dry-run is missing (a pull_request run must verify the pinned digests at the source without publishing)")
	}
	if got := ifSquash(asString(dry["if"])); !ifSame(got, "github.event_name == 'pull_request'") {
		out = append(out, "mirror-test-images.yml: job dry-run must run on a pull_request only, got if: "+got)
	}
	if !permsEqual(permissionsOf(dry["permissions"]), map[string]string{"contents": "read", "packages": "read"}) {
		out = append(out, "mirror-test-images.yml: job dry-run permissions must be exactly contents: read, packages: read")
	}
	ran := false
	for _, s := range stepsOf(dry) {
		if u := strings.ToLower(asString(s["uses"])); strings.Contains(u, "login") {
			out = append(out, "mirror-test-images.yml: job dry-run must use no login action")
		}
		if txt := fmt.Sprint(s); strings.Contains(txt, "secrets.") || strings.Contains(txt, "GITHUB_TOKEN") {
			out = append(out, "mirror-test-images.yml: job dry-run must use no secret and no token")
		}
		if strings.Contains(asString(s["run"]), `bash ci/verify_base_sources.sh "${OWNER}"`) {
			ran = true
		}
	}
	if !ran {
		out = append(out, "mirror-test-images.yml: job dry-run does not run `bash ci/verify_base_sources.sh \"${OWNER}\"`")
	}
	return out
}

func TestMirrorPublishesOnlyFromMain(t *testing.T) {
	expectNoViolations(t, mirrorPushGuardViolations(t, repoRoot(t)))
}

func TestMirrorPublishGuardPlantedDefects(t *testing.T) {
	root := repoRoot(t)
	t.Run("write on pull_request: the workflow level grants packages: write again", func(t *testing.T) {
		tree := plantTree(t, root, []string{mirrorWf}, mutation{mirrorWf, "permissions:\n  contents: read\n\nconcurrency:", "permissions:\n  contents: read\n  packages: write\n\nconcurrency:"})
		expectViolation(t, mirrorPushGuardViolations(t, tree), "workflow-level permissions must grant no write")
	})
	ifReplace := func(from, to string) func(yamlMap) {
		return func(j yamlMap) { j["if"] = strings.Replace(asString(j["if"]), from, to, 1) }
	}
	loginStep := yamlMap{"uses": "docker/login-action@v3"}
	for _, c := range []struct {
		name, job string
		edit      func(yamlMap)
		want      string
	}{
		{"missing ref guard: the mirror if loses the main-only guard", "mirror", ifReplace("github.ref == 'refs/heads/main' &&", ""), "the mirror if must be the ref guard"},
		{"the mirror publishes on a pull_request again", "mirror", ifReplace("github.event_name == 'push'", "github.event_name == 'pull_request'"), "the mirror if must be the ref guard"},
		{"the mirror job loses its own write", "mirror", func(j yamlMap) { j["permissions"] = yamlMap{"contents": "read"} }, "job mirror permissions must be exactly"},
		{"the dry-run job gains write", "dry-run", func(j yamlMap) { asMap(j["permissions"])["packages"] = "write" }, "job dry-run holds packages: write"},
		{"the dry-run job logs in", "dry-run", func(j yamlMap) { j["steps"] = append([]any{loginStep}, asList(j["steps"])...) }, "job dry-run must use no login action"},
		{"the dry-run job pushes", "dry-run", replaceInRun(`bash ci/verify_base_sources.sh "${OWNER}"`, "docker buildx imagetools create --tag ghcr.io/x/y:z docker.io/library/z"), "job dry-run runs a command that pushes"},
		{"the dry-run job is gone from pull_request", "dry-run", func(j yamlMap) { j["if"] = "github.event_name == 'push'" }, "job dry-run must run on a pull_request only"},
		{"another job gains write", "ratelimit-probe", func(j yamlMap) { j["permissions"] = yamlMap{"contents": "read", "packages": "write"} }, "job ratelimit-probe holds packages: write"},
	} {
		t.Run(c.name, func(t *testing.T) {
			tree := plantDoc(t, mirrorWf, editJob(t, loadWf(t, root, "mirror-test-images.yml"), c.job, c.edit))
			expectViolation(t, mirrorPushGuardViolations(t, tree), c.want)
		})
	}
}

// CHAOS-10366 (part B): no image ref in a Dockerfile or in compose.yml names mirror.gcr.io (it answers 429 under load).
func mirrorGcrRefViolations(t *testing.T, root string, files []string) []string {
	t.Helper()
	var out []string
	for _, f := range files {
		for i, line := range strings.Split(readFile(t, filepath.Join(root, f)), "\n") {
			trimmed := strings.TrimSpace(line)
			if strings.HasPrefix(trimmed, "#") {
				continue
			}
			if strings.Contains(trimmed, "mirror.gcr.io/") {
				out = append(out, fmt.Sprintf("%s:%d names mirror.gcr.io: %s", f, i+1, trimmed))
			}
		}
	}
	return out
}

func TestNoMirrorGcrImageRefs(t *testing.T) {
	root := repoRoot(t)
	files := append([]string{"compose.yml"}, baseImageDockerfiles...)
	expectNoViolations(t, mirrorGcrRefViolations(t, root, files))
	tree := plantTree(t, root, files, mutation{"docker/smtpsink.Dockerfile", "ARG GO_BUILD_IMAGE=\"ghcr.io/full-chaos/", "ARG GO_BUILD_IMAGE=\"mirror.gcr.io/"})
	expectViolation(t, mirrorGcrRefViolations(t, tree, files), "docker/smtpsink.Dockerfile", "names mirror.gcr.io")
}
