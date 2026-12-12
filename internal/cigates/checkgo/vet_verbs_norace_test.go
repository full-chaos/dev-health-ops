//go:build !race

package checkgo_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The vet and integration-vet verbs of ci/check_go.sh must fail on code that does not compile. Each scenario runs the
// real verb on a scratch module that holds a copy of the script (ROOT is the copy's parent), so a plant in the copy is
// what the verb runs. A valid authhistory file is in every fixture: check_vet refuses a tree with none.

const vetVerbTypeBreak = "func Broken() int {\n\treturn \"not an int\"\n}\n"

func vetVerbFixture(script, work string, files ...[2]string) error {
	base := [][2]string{
		{"go.mod", "module scratchmod\n\ngo 1.27\n"},
		{"scratchpkg/ok.go", "package scratchpkg\n"},
		{"scratchpkg/a_history_test.go", "//go:build authhistory\n\npackage scratchpkg\n"},
	}
	for _, f := range append(base, files...) {
		path := filepath.Join(work, filepath.FromSlash(f[0]))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(path, []byte(f[1]), 0o644); err != nil {
			return err
		}
	}
	raw, err := os.ReadFile(script)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(work, "ci"), 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(work, "ci", "check_go.sh"), raw, 0o755); err != nil {
		return err
	}
	if res := (cmdSpec{dir: work, env: inheritedEnv(nil)}).run("git", "init", "-q", "."); res.code != 0 {
		return fmt.Errorf("git init: %s", res.stderr)
	}
	return nil
}

func runVetVerb(work, verb string) cmdResult {
	return cmdSpec{dir: work, env: inheritedEnv([]string{"GOFLAGS", "GOWORK"})}.run("bash", "ci/check_go.sh", verb)
}

func vetVerbScenarios() []scenario {
	return []scenario{
		{"a_clean_tree_passes_vet_and_integration_vet", func(script, work string) error {
			if err := vetVerbFixture(script, work); err != nil {
				return err
			}
			for _, verb := range []string{"vet", "integration-vet"} {
				if res := runVetVerb(work, verb); res.code != 0 {
					return fmt.Errorf("control: check_go.sh %s exited %d on a clean tree\nstdout: %s\nstderr: %s", verb, res.code, tail(res.stdout, 1000), tail(res.stderr, 1000))
				}
			}
			return nil
		}},
		{"a_default_tag_break_fails_vet", func(script, work string) error {
			ok := [2]string{"brokenpkg/ok.go", "package brokenpkg\n"}
			broken := [2]string{"brokenpkg/broken_test.go", "package brokenpkg\n\n" + vetVerbTypeBreak}
			if err := vetVerbFixture(script, work, ok, broken); err != nil {
				return err
			}
			res := runVetVerb(work, "vet")
			if res.code == 0 {
				return fmt.Errorf("check_go.sh vet exited 0 on a default-tag compile break\nstdout: %s\nstderr: %s", tail(res.stdout, 1000), tail(res.stderr, 1000))
			}
			if !strings.Contains(res.stderr, "broken_test.go") || !strings.Contains(res.stderr, "not an int") {
				return fmt.Errorf("check_go.sh vet exited %d, but not on the planted break\nstdout: %s\nstderr: %s", res.code, tail(res.stdout, 1000), tail(res.stderr, 1000))
			}
			return nil
		}},
		{"an_integration_only_break_fails_integration_vet_and_not_vet", func(script, work string) error {
			broken := [2]string{"scratchpkg/broken_integration_test.go", "//go:build integration\n\npackage scratchpkg\n\n" + vetVerbTypeBreak}
			if err := vetVerbFixture(script, work, broken); err != nil {
				return err
			}
			if res := runVetVerb(work, "vet"); res.code != 0 {
				return fmt.Errorf("control: check_go.sh vet exited %d on a break only the integration tag compiles\nstdout: %s\nstderr: %s", res.code, tail(res.stdout, 1000), tail(res.stderr, 1000))
			}
			res := runVetVerb(work, "integration-vet")
			if res.code == 0 {
				return fmt.Errorf("check_go.sh integration-vet exited 0 on an integration-only compile break\nstdout: %s\nstderr: %s", tail(res.stdout, 1000), tail(res.stderr, 1000))
			}
			if !strings.Contains(res.stderr, "broken_integration_test.go") || !strings.Contains(res.stderr, "not an int") {
				return fmt.Errorf("check_go.sh integration-vet exited %d, but not on the planted break\nstdout: %s\nstderr: %s", res.code, tail(res.stdout, 1000), tail(res.stderr, 1000))
			}
			return nil
		}},
	}
}

func TestTheVetVerbsFailOnBrokenCode(t *testing.T) {
	t.Parallel()
	script := scriptPath(t, "ci/check_go.sh")
	scenarios := vetVerbScenarios()
	assertAllPass(t, script, scenarios)
	assertPlantsCaught(t, script, scenarios, []plant{
		p("integration-vet without the integration tag", `run_in_modules "go vet -tags=integration" go vet -mod=readonly -trimpath -tags=integration ./...`,
			`run_in_modules "go vet -tags=integration" go vet -mod=readonly -trimpath ./...`,
			"an_integration_only_break_fails_integration_vet_and_not_vet", "integration-vet exited 0"),
		p("run_in_modules hides a failing module", "GOWORK=off \"$@\"\n    )\n  done\n}", "GOWORK=off \"$@\" || true\n    )\n  done\n}",
			"a_default_tag_break_fails_vet", "vet exited 0"),
		p("vet builds instead of vetting, so test files are not compiled", `run_in_modules "go vet" go vet -mod=readonly -trimpath ./...`,
			`run_in_modules "go vet" go build -mod=readonly -trimpath ./...`,
			"a_default_tag_break_fails_vet", "vet exited 0"),
		p("integration-vet builds instead of vetting, so test files are not compiled",
			`run_in_modules "go vet -tags=integration" go vet -mod=readonly -trimpath -tags=integration ./...`,
			`run_in_modules "go vet -tags=integration" go build -mod=readonly -trimpath -tags=integration ./...`,
			"an_integration_only_break_fails_integration_vet_and_not_vet", "integration-vet exited 0"),
	})
}
