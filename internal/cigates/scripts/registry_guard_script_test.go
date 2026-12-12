//go:build !race

package scripts_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// Every venue oracle test is in `ci/venue_oracle_registry.d/`, and the registry is what runs. The registry check itself
// (discovery by structure and by name, the proof reach, the trigger rows) is internal/cigates/venueplan, proved by its
// own cells; these cells prove that `ci/check_go.sh venue-oracles` runs exactly the registry, after that check, in a
// scratch tree with a stand-in `go test` (the planner and the check run from this module, VENUE_PLAN_MODULE).

var venueRegistryCIFiles = []string{"ci/check_go.sh", "ci/reap-testcontainers-session.sh"}

const venueHarness = `"github.com/full-chaos/dev-health-ops/internal/testsupport/venueoracle"`

type vgo struct {
	pkg     string
	funcs   []string
	harness bool
	marker  string
	proof   string
	noProof bool
}

func (g vgo) src() string {
	proof := g.proof
	if proof == "" && !g.noProof {
		proof = "\tvenueoracle.Diff(t)\n"
	}
	body := "package " + g.pkg + "\n\n"
	if g.harness {
		body += "import (\n\t" + venueHarness + "\n)\n\n"
	}
	for _, name := range g.funcs {
		if g.marker == name {
			body += "//venueoracle:local-only needs a key CI does not hold\n"
		}
		body += fmt.Sprintf("func %s(t *testing.T) {\n%s}\n\n", name, proof)
	}
	return body
}

type vtree struct {
	t    *testing.T
	dir  string
	root string
}

func (v *vtree) write(rel, text string) {
	v.t.Helper()
	p := filepath.Join(v.dir, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		v.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
		v.t.Fatal(err)
	}
}

func (v *vtree) registry(rows []string, sorted bool) {
	v.t.Helper()
	dir := filepath.Join(v.dir, "ci", "venue_oracle_registry.d")
	if err := os.RemoveAll(dir); err != nil {
		v.t.Fatal(err)
	}
	groups := map[string][]string{}
	var order []string
	for _, line := range rows {
		if strings.TrimSpace(line) == "" {
			continue
		}
		pkg := strings.SplitN(line, "\t", 2)[0]
		if _, ok := groups[pkg]; !ok {
			order = append(order, pkg)
		}
		groups[pkg] = append(groups[pkg], line)
	}
	for _, pkg := range order {
		g := groups[pkg]
		if sorted {
			sort.Strings(g)
		}
		v.write("ci/venue_oracle_registry.d/"+strings.ReplaceAll(pkg, "/", "__")+".tsv", "# test tree registry\n"+strings.Join(g, "\n")+"\n")
	}
	if len(order) == 0 {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			v.t.Fatal(err)
		}
	}
}

func (v *vtree) rows() []string {
	v.t.Helper()
	files, _ := filepath.Glob(filepath.Join(v.dir, "ci", "venue_oracle_registry.d", "*.tsv"))
	sort.Strings(files)
	var out []string
	for _, f := range files {
		for _, l := range strings.Split(readText(v.t, f), "\n") {
			if l != "" && !strings.HasPrefix(l, "#") {
				out = append(out, l)
			}
		}
	}
	return out
}

func newVTree(t *testing.T) *vtree {
	t.Helper()
	v := &vtree{t: t, dir: t.TempDir(), root: rootOf(t)}
	for _, f := range venueRegistryCIFiles {
		v.write(f, readText(t, filepath.Join(v.root, filepath.FromSlash(f))))
	}
	v.write("go.mod", "module example.com/x\n")
	v.write("internal/a/a_test.go", vgo{pkg: "a", funcs: []string{"TestAlpha", "TestBeta"}, harness: true}.src())
	v.write("internal/b/b_test.go", vgo{pkg: "b", funcs: []string{"TestVenueOracleGamma"}}.src())
	v.write("internal/c/c_test.go", vgo{pkg: "c", funcs: []string{"TestDelta", "TestEpsilonVenueOracle"}, harness: true, marker: "TestEpsilonVenueOracle"}.src())
	v.registry([]string{
		"internal/a\tTestAlpha\trun", "internal/a\tTestBeta\trun", "internal/b\tTestVenueOracleGamma\trun",
		"internal/c\tTestDelta\trun", "internal/c\tTestEpsilonVenueOracle\tlocal",
	}, true)
	return v
}

func (v *vtree) run(script string, env []string, verb ...string) cmdResult {
	v.t.Helper()
	tmp := filepath.Join(v.dir, "tmp")
	if err := os.MkdirAll(tmp, 0o755); err != nil {
		v.t.Fatal(err)
	}
	e := inheritedEnv(deadlineEnvNames, append([]string{"TMPDIR=" + tmp, "DEV_HEALTH_GO_CACHE=" + filepath.Join(tmp, "gocache")}, env...)...)
	return freeSpec{dir: v.dir, env: e}.run("bash", append([]string{filepath.Join(v.dir, script)}, verb...)...)
}

func venueFails(t *testing.T, r cmdResult, needles ...string) {
	t.Helper()
	if r.code == 0 {
		t.Fatalf("accepted:\n%s%s", r.stdout, r.stderr)
	}
	for _, n := range needles {
		if !strings.Contains(r.stderr, n) {
			t.Errorf("stderr lacks %q:\n%s", n, r.stderr)
		}
	}
}

func venuePasses(t *testing.T, r cmdResult, stdout ...string) {
	t.Helper()
	if r.code != 0 {
		t.Fatalf("rejected (exit %d):\n%s%s", r.code, r.stdout, r.stderr)
	}
	for _, n := range stdout {
		if !strings.Contains(r.stdout, n) {
			t.Errorf("stdout lacks %q:\n%s", n, r.stdout)
		}
	}
}

const venueFakeGo = `#!/usr/bin/env bash
case "$1" in
  version) echo "go version __GO_TOOLCHAIN__ linux/amd64"; exit 0 ;;
  env) echo "${FAKE_GOROOT}"; exit 0 ;;
  run | build) exec "__REAL_GO__" "$@" ;;
esac
pattern="" ; pkg=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    -run) pattern="$2"; shift ;;
    ./*) pkg="$1" ;;
  esac
  shift
done
printf '%s %s\n' "${pkg}" "${pattern}" >> "${FAKE_GO_LOG}"
names="${pattern#^(}"; names="${names%)\$}"
IFS='|' read -ra list <<< "${names}"
for n in "${list[@]}"; do
  case "${FAKE_GO_SKIP_PROOF:-}" in "${n}") continue ;; esac
  printf 'executed' > "${DEV_HEALTH_LIVE_PYTHON_ORACLE_PROOF_DIR}/${n}"
done
exit 0
`

func (v *vtree) verb(skipProof string) (cmdResult, []string) {
	v.t.Helper()
	bin := filepath.Join(v.dir, "bin")
	goroot := filepath.Join(v.dir, "fakeroot")
	log := filepath.Join(v.dir, "fake_go.log")
	realGo, err := exec.LookPath("go")
	if err != nil {
		v.t.Fatal(err)
	}
	v.write("bin/go", strings.NewReplacer("__GO_TOOLCHAIN__", pinnedGoToolchain(v.t), "__REAL_GO__", realGo).Replace(venueFakeGo))
	v.write("fakeroot/bin/gofmt", "#!/bin/sh\n")
	v.write("fake_go.log", "")
	for _, p := range []string{filepath.Join(bin, "go"), filepath.Join(goroot, "bin", "gofmt")} {
		if err := os.Chmod(p, 0o755); err != nil {
			v.t.Fatal(err)
		}
	}
	r := v.run("ci/check_go.sh", []string{"PATH=" + bin + string(os.PathListSeparator) + os.Getenv("PATH"), "FAKE_GO_LOG=" + log, "FAKE_GOROOT=" + goroot,
		"FAKE_GO_SKIP_PROOF=" + skipProof, "VENUE_PLAN_MODULE=" + v.root, "DEV_HEALTH_GO_CACHE=" + sharedGoCache(v.t, realGo)}, "venue-oracles")
	var calls []string
	for _, l := range strings.Split(strings.TrimRight(readText(v.t, log), "\n"), "\n") {
		if l != "" {
			calls = append(calls, l)
		}
	}
	sort.Strings(calls)
	return r, calls
}

func TestRegistryVerbRunsTheRegistry(t *testing.T) {
	t.Parallel()
	t.Run("the verb runs exactly the registry", func(t *testing.T) {
		t.Parallel()
		r, calls := newVTree(t).verb("")
		venuePasses(t, r, "4 registered test(s) across 3 package(s)", "local-only: TestEpsilonVenueOracle")
		want := []string{"./internal/a ^(TestAlpha|TestBeta)$", "./internal/b ^(TestVenueOracleGamma)$", "./internal/c ^(TestDelta)$"}
		if strings.Join(calls, "|") != strings.Join(want, "|") {
			t.Errorf("go test calls %v, want %v", calls, want)
		}
		if strings.Contains(r.stdout, "5 registered test(s)") {
			t.Error("the local-only row was counted as runnable")
		}
	})
	t.Run("the verb runs a registry only test discovery cannot reach", func(t *testing.T) {
		t.Parallel()
		v := newVTree(t)
		v.write("internal/e/e_test.go", vgo{pkg: "e", funcs: []string{"TestReachesHarnessSomeOtherWay"}}.src())
		v.registry(append(v.rows(), "internal/e\tTestReachesHarnessSomeOtherWay\trun"), true)
		r, calls := v.verb("")
		venuePasses(t, r)
		if !contains(calls, "./internal/e ^(TestReachesHarnessSomeOtherWay)$") {
			t.Errorf("calls %v lack the registry-only test", calls)
		}
	})
	t.Run("the verb fails before running anything on an unregistered test", func(t *testing.T) {
		t.Parallel()
		v := newVTree(t)
		v.write("internal/d/d_test.go", vgo{pkg: "d", funcs: []string{"TestVenueOracleOmega"}}.src())
		r, calls := v.verb("")
		venueFails(t, r, "internal/d TestVenueOracleOmega")
		if len(calls) != 0 {
			t.Errorf("the verb ran go test before validating the registry: %v", calls)
		}
	})
	t.Run("the verb fails when a registered test writes no proof", func(t *testing.T) {
		t.Parallel()
		r, _ := newVTree(t).verb("TestBeta")
		venueFails(t, r, "venue oracle TestBeta did not run a real comparison")
	})
	t.Run("a package registered only local only fails", func(t *testing.T) {
		t.Parallel()
		v := newVTree(t)
		v.write("internal/f/f_test.go", vgo{pkg: "f", funcs: []string{"TestOnlyVenueOracle"}, harness: true, marker: "TestOnlyVenueOracle"}.src())
		v.registry(append(v.rows(), "internal/f\tTestOnlyVenueOracle\tlocal"), true)
		r, _ := v.verb("")
		venueFails(t, r, "internal/f is registered but no test there is run")
	})
}

func contains(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

// The verb line `ci/check_go.sh venue-oracle-registry` (what ci/merge-tree-vet.sh runs) passes on the real tree, fails with
// exit 1 on an unregistered venue test, and refuses an argument with exit 2.
func TestRegistryCheckVerbLine(t *testing.T) {
	t.Parallel()
	realGo, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	r := freeSpec{dir: rootOf(t), env: inheritedEnv(nil)}.run("bash", "ci/check_go.sh", "venue-oracle-registry")
	venuePasses(t, r, "registered test(s), all found by discovery and by name")
	v := newVTree(t)
	env := []string{"VENUE_PLAN_MODULE=" + v.root, "DEV_HEALTH_GO_CACHE=" + sharedGoCache(t, realGo)}
	venuePasses(t, v.run("ci/check_go.sh", env, "venue-oracle-registry"), "5 registered test(s)")
	v.write("internal/d/d_test.go", vgo{pkg: "d", funcs: []string{"TestVenueOracleOmega"}}.src())
	planted := v.run("ci/check_go.sh", env, "venue-oracle-registry")
	if planted.code != 1 || !strings.Contains(planted.stderr, "internal/d TestVenueOracleOmega (run) exists but is NOT in ci/venue_oracle_registry.d/") {
		t.Errorf("an unregistered venue test: exit %d, want 1 naming it:\n%s%s", planted.code, planted.stdout, planted.stderr)
	}
	extra := v.run("ci/check_go.sh", env, "venue-oracle-registry", "extra")
	if extra.code != 2 || !strings.Contains(extra.stderr, "venue-oracle-registry accepts no arguments") {
		t.Errorf("an argument: exit %d, want 2:\n%s%s", extra.code, extra.stdout, extra.stderr)
	}
}
