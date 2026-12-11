package workflows_test

import (
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The go-api-tools runtime image carries a CA bundle (debian:bookworm-slim has none, so outbound TLS from the one-off
// tools pod failed certificate verification), and the docker-images workflow checks the bundle in the built image.

func runtimeStage(t *testing.T, dockerfile string) string {
	t.Helper()
	parts := regexp.MustCompile(`(?m)^FROM .* AS runtime`+pyS+`*$`).Split(dockerfile, -1)
	if len(parts) != 2 {
		t.Fatalf("expected exactly one runtime stage, found %d", len(parts)-1)
	}
	return parts[1]
}

var installsCABundle = regexp.MustCompile(`apt-get install[^\n]*(\\\n[^\n]*)*ca-certificates`)

func TestGoAPIToolsRuntimeStageInstallsCACertificates(t *testing.T) {
	root := rootOf(t)
	if !installsCABundle.MatchString(runtimeStage(t, readFile(t, filepath.Join(root, "docker", "go-api-tools.Dockerfile")))) {
		t.Fatal("the runtime stage of docker/go-api-tools.Dockerfile does not apt-get install ca-certificates")
	}
	planted := strings.Replace(readFile(t, filepath.Join(root, "docker", "go-api-tools.Dockerfile")), "ca-certificates", "curl", -1)
	if installsCABundle.MatchString(runtimeStage(t, planted)) {
		t.Fatal("a runtime stage without ca-certificates was accepted")
	}
}

// caBundleTestLine is a whole shell line that runs `test -s` (or -f) on the bundle inside the built image.
var caBundleTestLine = regexp.MustCompile(`^\s*docker run .*--entrypoint test\s+\S+\s+-[sf]\s+/etc/ssl/certs/ca-certificates\.crt\s*$`)

// dockerImagesChecksCABundle reports whether go-api-tools-build has the step "Assert CA bundle exists" and that step
// runs a file test of the bundle in the built image; a step that only names the path does not count.
func dockerImagesChecksCABundle(doc yamlMap) bool {
	for _, step := range stepsOf(jobsOf(doc)["go-api-tools-build"]) {
		if asString(step["name"]) != "Assert CA bundle exists" {
			continue
		}
		for _, line := range strings.Split(asString(step["run"]), "\n") {
			if caBundleTestLine.MatchString(line) {
				return true
			}
		}
	}
	return false
}

func TestDockerImagesWorkflowChecksTheCABundleInTheBuiltImage(t *testing.T) {
	doc := loadWf(t, rootOf(t), "docker-images.yml")
	if !dockerImagesChecksCABundle(doc) {
		t.Fatal("job go-api-tools-build of docker-images.yml no longer checks /etc/ssl/certs/ca-certificates.crt in the built image")
	}
}

func caStep(steps []any, name string) yamlMap {
	for _, s := range steps {
		if asString(asMap(s)["name"]) == name {
			return asMap(s)
		}
	}
	return nil
}

// The run line is read as shell words: a quoted bundle path is the same check.
func TestDockerImagesCABundleGuardAcceptsAQuotedBundlePath(t *testing.T) {
	doc := loadWf(t, rootOf(t), "docker-images.yml")
	step := caStep(asList(asMap(jobsOf(doc)["go-api-tools-build"])["steps"]), "Assert CA bundle exists")
	step["run"] = "docker run --rm --entrypoint test ghcr.io/full-chaos/go-api-tools-ca-check:local -s '/etc/ssl/certs/ca-certificates.crt'"
	if !dockerImagesChecksCABundle(doc) {
		t.Fatal("the guard refused a CA bundle check whose path is single-quoted")
	}
}

func TestDockerImagesCABundleGuardFiresPerPlantedDefect(t *testing.T) {
	const assertStep = "Assert CA bundle exists"
	const retryStep = "Retry check CA bundle in the built image after a failed first try"
	for _, tc := range []struct {
		name string
		edit func(steps []any) []any
	}{
		{"the assert step is gone and another step only echoes the path", func(steps []any) []any {
			var out []any
			for _, s := range steps {
				if asString(asMap(s)["name"]) == assertStep {
					continue
				}
				out = append(out, s)
			}
			asMap(out[len(out)-1])["run"] = asString(asMap(out[len(out)-1])["run"]) + "\necho \"CA path is /etc/ssl/certs/ca-certificates.crt\"\n"
			return out
		}},
		{"the assert step only echoes the path", func(steps []any) []any {
			for _, s := range steps {
				if asString(asMap(s)["name"]) == assertStep {
					asMap(s)["run"] = `echo "/etc/ssl/certs/ca-certificates.crt"`
				}
			}
			return steps
		}},
		{"the assert step runs a different file test", func(steps []any) []any {
			for _, s := range steps {
				if asString(asMap(s)["name"]) == assertStep {
					asMap(s)["run"] = "docker run --rm --entrypoint test ghcr.io/full-chaos/go-api-tools-ca-check:local -s /etc/ssl/certs/other.crt # /etc/ssl/certs/ca-certificates.crt"
				}
			}
			return steps
		}},
		{"the assert step checks another image", func(steps []any) []any {
			caStep(steps, assertStep)["run"] = "docker run --rm --entrypoint test alpine:3 -s /etc/ssl/certs/ca-certificates.crt"
			return steps
		}},
		{"the assert step is skipped by an if that is never true", func(steps []any) []any {
			caStep(steps, assertStep)["if"] = "${{ false }}"
			return steps
		}},
		{"the assert step sets continue-on-error", func(steps []any) []any {
			caStep(steps, assertStep)["continue-on-error"] = true
			return steps
		}},
		{"the retry step tags another image", func(steps []any) []any {
			asMap(caStep(steps, retryStep)["with"])["tags"] = "ghcr.io/full-chaos/go-api-tools-ca-check:other"
			return steps
		}},
	} {
		doc := loadWf(t, rootOf(t), "docker-images.yml")
		job := asMap(jobsOf(doc)["go-api-tools-build"])
		steps := asList(job["steps"])
		if len(steps) == 0 || !dockerImagesChecksCABundle(doc) {
			t.Fatalf("%s: the real workflow has no CA bundle check to plant against", tc.name)
		}
		job["steps"] = tc.edit(steps)
		if dockerImagesChecksCABundle(doc) {
			t.Errorf("%s: the guard accepted a workflow with no step that asserts the CA bundle exists", tc.name)
		}
	}
}
