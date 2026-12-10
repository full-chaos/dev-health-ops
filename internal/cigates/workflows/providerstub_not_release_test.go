package workflows_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The corpus provider stub (docker/providerstub.Dockerfile) is a test tool that answers provider hostnames: it must never
// be part of an image that is built for release. A release image is built from docker/go-worker.Dockerfile (or
// docker/go-api-tools.Dockerfile) by a workflow or a GitLab job; none of them may name the stub's binary or Dockerfile.

const providerStubName = "providerstub"

// corpusToolNames are the corpus-only images: the provider stub and the mail sink (docker/smtpsink.Dockerfile).
var corpusToolNames = []string{providerStubName, "smtpsink", "idpstub"}

// providerStubInRelease is every way the release inputs name the stub: inputs maps a path to the strings to scan (the
// parsed scalars of a YAML file, the whole text of a Dockerfile).
func providerStubInRelease(inputs map[string][]string) []string {
	var problems []string
	for path, scalars := range inputs {
		for _, name := range corpusToolNames {
			for _, scalar := range scalars {
				if strings.Contains(scalar, name) {
					problems = append(problems, path+" names "+name+": a release image input must not carry a corpus tool")
					break
				}
			}
		}
	}
	return problems
}

func releaseInputs(t *testing.T, root string) map[string][]string {
	t.Helper()
	paths := []string{"docker/go-worker.Dockerfile", "docker/go-api-tools.Dockerfile", ".gitlab-ci.yml"}
	workflows, err := filepath.Glob(filepath.Join(root, ".github", "workflows", "*.y*ml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, workflow := range workflows {
		rel, err := filepath.Rel(root, workflow)
		if err != nil {
			t.Fatal(err)
		}
		paths = append(paths, filepath.ToSlash(rel))
	}
	inputs := map[string][]string{}
	for _, path := range paths {
		raw, err := os.ReadFile(filepath.Join(root, path))
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(path, ".Dockerfile") {
			inputs[path] = []string{string(raw)}
			continue
		}
		inputs[path] = parsedScalars(parseYAML(t, string(raw), path))
	}
	return inputs
}

func TestProviderStubIsNotInAReleaseImage(t *testing.T) {
	root := repoRoot(t)
	inputs := releaseInputs(t, root)
	if problems := providerStubInRelease(inputs); len(problems) > 0 {
		t.Fatal(strings.Join(problems, "\n"))
	}
	dockerfile, err := os.ReadFile(filepath.Join(root, "docker", "providerstub.Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(dockerfile), "AS providerstub") {
		t.Error("docker/providerstub.Dockerfile must stay the corpus-only stage")
	}
	sink, err := os.ReadFile(filepath.Join(root, "docker", "smtpsink.Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(sink), "AS smtpsink") {
		t.Error("docker/smtpsink.Dockerfile must stay the corpus-only stage")
	}
}

// replaceScalar replaces the first occurrence of old in a string value of the parsed document, and reports whether one landed.
func replaceScalar(v any, old, repl string) bool {
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			if str, ok := e.(string); ok && strings.Contains(str, old) {
				x[k] = strings.Replace(str, old, repl, 1)
				return true
			}
			if replaceScalar(e, old, repl) {
				return true
			}
		}
	case []any:
		for i, e := range x {
			if str, ok := e.(string); ok && strings.Contains(str, old) {
				x[i] = strings.Replace(str, old, repl, 1)
				return true
			}
			if replaceScalar(e, old, repl) {
				return true
			}
		}
	}
	return false
}

func TestProviderStubReleaseCheckFailsWhenAReleaseInputNamesIt(t *testing.T) {
	root := repoRoot(t)
	yamlPlant := func(path string) []string {
		raw, err := os.ReadFile(filepath.Join(root, path))
		if err != nil {
			t.Fatal(err)
		}
		doc := parseYAML(t, string(raw), path)
		if !replaceScalar(doc, "docker/go-worker.Dockerfile", "docker/providerstub.Dockerfile") {
			t.Fatalf("%s: the plant did not land", path)
		}
		return parsedScalars(doc)
	}
	plants := map[string]func() (string, []string){
		"the release Dockerfile copies the binary": func() (string, []string) {
			raw, err := os.ReadFile(filepath.Join(root, "docker", "go-worker.Dockerfile"))
			if err != nil {
				t.Fatal(err)
			}
			return "docker/go-worker.Dockerfile", []string{string(raw) + "\nCOPY --from=build /out/providerstub /usr/local/bin/providerstub\n"}
		},
		"a release workflow points at the corpus Dockerfile": func() (string, []string) {
			return ".github/workflows/docker-images.yml", yamlPlant(".github/workflows/docker-images.yml")
		},
		"a GitLab release job builds the corpus Dockerfile": func() (string, []string) {
			return ".gitlab-ci.yml", yamlPlant(".gitlab-ci.yml")
		},
	}
	for name, plant := range plants {
		path, planted := plant()
		mutated := map[string][]string{}
		for p, scalars := range releaseInputs(t, root) {
			mutated[p] = scalars
		}
		mutated[path] = planted
		if problems := providerStubInRelease(mutated); len(problems) == 0 {
			t.Errorf("%s: the check passed", name)
		}
	}
}
