package affected_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// CHAOS-15209: plan-verdict --reach-store reads the reach store a main push wrote (plan-reads --reach-store-out) for a
// commit S at or before the merge base B. A code-scope site uses its stored reachers only when the
// store has a row for it, the row is not `*`, and the head reads of the site are a subset of the stored ones by
// fingerprint; any other site selects its package's reverse import closure, and when any site uses the store the closure
// of Δ (the packages whose .go files differ between S and the head) is selected too. A module or compiled file that
// differs between S and B, a missing store and a store whose header does not hold all select the closure of every site.
// plan-reads --reach-assert computes the head's reach and fails when a reacher is outside that selection.

// b.go has two sites in one file: Load (called by c's test) and Load2 (called by e's test); d's test links b and calls
// neither. The store of S: b.go is reached from c and e.
const storeReader = "package b\n\nimport \"os\"\n\nfunc Load() ([]byte, error) { return os.ReadFile(os.Getenv(\"READ_PATH\")) }\n\n" +
	"func Load2() ([]byte, error) { return os.ReadFile(os.Getenv(\"READ_PATH_2\")) }\n\nfunc Name() string { return \"b\" }\n"

type storeFixture struct {
	f     *verdictFixture
	work  string
	repo  *gitRepo
	s     string // the store commit
	store string // the store directory of s
	good  []byte // the store file
}

// newStoreFixture takes the committed reach fixture as S and writes the store of S.
func newStoreFixture(t *testing.T) *storeFixture {
	t.Helper()
	return newStoreFixtureWith(t, nil)
}

// newStoreFixtureWith is newStoreFixture with files added to its tree, or put in place of its own.
func newStoreFixtureWith(t *testing.T, extra map[string]string) *storeFixture {
	t.Helper()
	files := map[string]string{
		"b/b.go":      storeReader,
		"c/c_test.go": reachCaller,
		"d/d_test.go": reachTest("d", "\t_ = b.Name()\n"),
		"e/e.go":      "package e\n",
		"e/e_test.go": reachTest("e", "\t_, _ = b.Load2()\n"),
		"f/f.go":      "package f\n",
	}
	for p, body := range extra {
		files[p] = body
	}
	f, work := reachFixture(t, files)
	primeReachFixture(t, f)
	r := &gitRepo{dir: f.root}
	s := r.git("rev-parse", "HEAD")
	if r.err != nil {
		t.Fatal(r.err)
	}
	sf := &storeFixture{f: f, work: work, repo: r, s: s, store: filepath.Join(work, "store")}
	res := reachRun(t, f.root, reachEnv(), "--reach-store-out", sf.store)
	if res.code != 0 || !strings.Contains(res.stdout, "plan-reads: reach store "+s[:12]+": wrote") {
		t.Fatalf("plan-reads --reach-store-out exited %d:\n%s%s", res.code, res.stdout, res.stderr)
	}
	good, err := os.ReadFile(filepath.Join(sf.store, "reach-store.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(good), "\nb\tb.go\tc\nb\tb.go\te\n") || !strings.Contains(string(good), "\n#site b\tb.go\t") {
		t.Fatalf("the store of S does not hold the rows c and e of b.go and its #site line:\n%s", good)
	}
	sf.good = good
	return sf
}

// branch checks out a new branch at S and commits each change in turn; it returns the sha of every commit.
func (sf *storeFixture) branch(t *testing.T, name string, commits ...map[string]string) []string {
	t.Helper()
	sf.repo.git("checkout", "-q", "-b", name, sf.s)
	var shas []string
	for i, files := range commits {
		for p, body := range files {
			sf.repo.write(p, body)
		}
		sf.repo.git("add", "-A")
		sf.repo.git("commit", "-q", "-m", name+" "+string(rune('0'+i)))
		shas = append(shas, sf.repo.git("rev-parse", "HEAD"))
	}
	if sf.repo.err != nil {
		t.Fatal(sf.repo.err)
	}
	return shas
}

func (sf *storeFixture) checkout(t *testing.T, name string) {
	t.Helper()
	sf.repo.git("checkout", "-q", name)
	if sf.repo.err != nil {
		t.Fatal(sf.repo.err)
	}
}

// storeVerdict runs plan-verdict on a change of walked/data.txt (a data file no package names) with the store flags and
// returns its verdict and keys on one line, and its `reach store` line.
func (sf *storeFixture) storeVerdict(t *testing.T, store, mergeBase string) (string, string) {
	t.Helper()
	return sf.storeVerdictOf(t, store, sf.s, mergeBase)
}

// storeVerdictOf is storeVerdict with the store commit (--reach-store-sha) given.
func (sf *storeFixture) storeVerdictOf(t *testing.T, store, storeSHA, mergeBase string) (string, string) {
	t.Helper()
	list := filepath.Join(sf.work, "changed.txt")
	if err := os.WriteFile(list, []byte("walked/data.txt\x00"), 0o644); err != nil {
		t.Fatal(err)
	}
	res := cmdSpec{dir: sf.f.root, env: gitEnv}.run(cigate(t), "plan-verdict", "--event", "pull_request", "--changed", list,
		"--golist", sf.f.golist, "--keys", sf.f.keys, "--root", sf.f.root, "--base", mergeBase,
		"--reach-store", store, "--reach-store-sha", storeSHA, "--merge-base", mergeBase)
	if res.code != 0 {
		t.Fatalf("plan-verdict exited %d:\n%s%s", res.code, res.stdout, res.stderr)
	}
	line := ""
	for _, l := range strings.Split(res.stderr, "\n") {
		if strings.HasPrefix(l, "reach store ") {
			line = l
		}
	}
	return strings.Join(strings.Fields(res.stdout), " "), line
}

// reseal rewrites a store body under a fresh v3 header (a store a main push could have written): the digest covers the
// header's schema, key and commit, and the body.
func reseal(key, sha, body string) []byte {
	head := "# reach-cache-v3 key " + key + " sha " + sha
	sum := sha256.Sum256([]byte(head + "\n" + body))
	return []byte(head + " rows-sha256 " + hex.EncodeToString(sum[:]) + "\n" + body)
}

// editStore applies fn to the lines of the store body of good and returns the header fields and the new body.
func editStore(t *testing.T, good []byte, fn func(line string) string) ([]string, string) {
	t.Helper()
	head, body, _ := strings.Cut(string(good), "\n")
	var out []string
	for _, l := range strings.Split(strings.TrimSuffix(body, "\n"), "\n") {
		if l = fn(l); l != "" {
			out = append(out, l)
		}
	}
	return strings.Split(head, " "), strings.Join(out, "\n") + "\n"
}

func writeStore(t *testing.T, dir string, b []byte) string {
	t.Helper()
	p := filepath.Join(dir, "reach-store.tsv")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

const closureOfB = "AFFECTED 5 b c d e f"

func TestReachStoreSelection(t *testing.T) {
	sf := newStoreFixture(t)
	sf.branch(t, "exact", map[string]string{"walked/data.txt": "data\n"})
	t.Run("exact_store_selects_the_stored_reachers", func(t *testing.T) {
		sf.checkout(t, "exact")
		got, line := sf.storeVerdict(t, sf.store, sf.s)
		if got != "AFFECTED 2 c e" || line != "reach store "+sf.s[:12]+": exact" {
			t.Fatalf("got %q, line %q; want AFFECTED 2 c e and an exact line", got, line)
		}
	})
	// (1) A commit between S and B adds a call from d's test to the site; the pull request changes only walked/data.txt.
	// The stored rows do not name d: closure(Δ) selects it.
	t.Run("stale_ancestor_selects_the_closure_of_delta", func(t *testing.T) {
		shas := sf.branch(t, "stale", map[string]string{"d/d_test.go": reachTest("d", "\t_, _ = b.Load()\n")}, map[string]string{"walked/data.txt": "data\n"})
		got, line := sf.storeVerdict(t, sf.store, shas[0])
		if got != "AFFECTED 3 c d e" || line != "reach store "+sf.s[:12]+": ancestor+Δ 1" {
			t.Fatalf("got %q, line %q; want AFFECTED 3 c d e and an ancestor+Δ 1 line", got, line)
		}
	})
	// (2) The store did not see one read of b.go (its #site line lacks a fingerprint, as when an unchanged file's read
	// became unbounded through another package): the site selects closure(b), not the stored rows.
	t.Run("a_read_the_store_did_not_see_selects_the_closure", func(t *testing.T) {
		sf.checkout(t, "exact")
		head, body := editStore(t, sf.good, func(l string) string {
			if fp, ok := strings.CutPrefix(l, "#site b\tb.go\t"); ok {
				return "#site b\tb.go\t" + strings.Split(fp, ",")[0]
			}
			if l == "b\tb.go\te" {
				return ""
			}
			return l
		})
		dir := filepath.Join(sf.work, "store-fp")
		writeStore(t, dir, reseal(head[3], head[5], body))
		got, line := sf.storeVerdict(t, dir, sf.s)
		if got != closureOfB || line != "reach store "+sf.s[:12]+": exact" {
			t.Fatalf("got %q, line %q; want %s", got, line, closureOfB)
		}
	})
	// (3) go.mod or a compiled file differs between S and B: the store is refused, every site selects its closure.
	for _, c := range []struct{ name, file, body string }{
		{"go_mod_differs", "go.mod", "module m\n\n// x\n"},
		{"an_assembly_file_differs", "b/x.s", "// asm\n"},
	} {
		t.Run("store_refused_when_"+c.name, func(t *testing.T) {
			shas := sf.branch(t, "refuse-"+c.name, map[string]string{c.file: c.body}, map[string]string{"walked/data.txt": "data\n"})
			got, line := sf.storeVerdict(t, sf.store, shas[0])
			want := "reach store " + sf.s[:12] + ": refused (" + c.file + " differs between the store tree and the merge base)"
			if got != closureOfB || line != want {
				t.Fatalf("got %q, line %q; want %s and %q", got, line, closureOfB, want)
			}
		})
	}
	// (4) No store (the fetch missed): a miss line and the closure of every site, never FULL.
	t.Run("no_store_selects_every_closure", func(t *testing.T) {
		sf.checkout(t, "exact")
		got, line := sf.storeVerdict(t, filepath.Join(sf.work, "no-store"), sf.s)
		if got != closureOfB || line != "reach store "+sf.s[:12]+": miss (no readable store)" {
			t.Fatalf("got %q, line %q; want %s and a miss line", got, line, closureOfB)
		}
	})
	// (6) A store of another schema or whose rows were edited after it was written is refused.
	t.Run("a_v2_or_tampered_store_is_refused", func(t *testing.T) {
		sf.checkout(t, "exact")
		head, body := editStore(t, sf.good, func(l string) string { return l })
		v2Body := ""
		for _, l := range strings.Split(body, "\n") {
			if l != "" && !strings.HasPrefix(l, "#site ") {
				v2Body += l + "\n"
			}
		}
		v2Sum := sha256.Sum256([]byte(v2Body))
		_, tampered := editStore(t, sf.good, func(l string) string {
			if l == "b\tb.go\te" {
				return ""
			}
			return l
		})
		v3Sum := sha256.Sum256([]byte(body))
		v2Layout := "# reach-cache-v2 key " + head[3] + " rows-sha256 " + hex.EncodeToString(v2Sum[:]) + "\n" + v2Body
		v2Schema := "# reach-cache-v2 key " + head[3] + " sha " + head[5] + " rows-sha256 " + hex.EncodeToString(v3Sum[:]) + "\n" + body
		for _, c := range []struct {
			name  string
			store []byte
			why   string
		}{
			{"v2_layout", []byte(v2Layout), "its first line is not a reach store header"},
			{"v2_schema", []byte(v2Schema), "schema reach-cache-v2 is not reach-cache-v3"},
			{"tampered_rows", []byte(strings.Join(head, " ") + "\n" + tampered), "its header does not bind its rows (rows-sha256)"},
			{"another_commit", reseal(head[3], strings.Repeat("0", 40), body), "the store was written for commit 000000000000, not " + sf.s[:12]},
		} {
			file := writeStore(t, filepath.Join(sf.work, "store-"+c.name), c.store)
			got, line := sf.storeVerdict(t, file, sf.s)
			if want := "reach store " + sf.s[:12] + ": refused (" + c.why + ")"; got != closureOfB || line != want {
				t.Errorf("%s: got %q, line %q; want %s and %q", c.name, got, line, closureOfB, want)
			}
		}
	})
	// (7) The digest covers the header's commit and key: the store of S relabelled as the store of B (its rows kept, d's
	// new call between S and B unseen) is refused, and every site selects its closure.
	t.Run("a_store_relabelled_to_another_commit_is_refused", func(t *testing.T) {
		shas := sf.branch(t, "relabel", map[string]string{"d/d_test.go": reachTest("d", "\t_, _ = b.Load()\n")}, map[string]string{"walked/data.txt": "data\n"})
		head, body := editStore(t, sf.good, func(l string) string { return l })
		head[5] = shas[0]
		file := writeStore(t, filepath.Join(sf.work, "store-relabel"), []byte(strings.Join(head, " ")+"\n"+body))
		got, line := sf.storeVerdictOf(t, file, shas[0], shas[0])
		want := "reach store " + shas[0][:12] + ": refused (its header does not bind its rows (rows-sha256))"
		if got != closureOfB || line != want {
			t.Fatalf("got %q, line %q; want %s and %q", got, line, closureOfB, want)
		}
	})
}

// Δ holds every package directory the head builds that owns a changed .go file, a testdata package a test imports
// included; a changed .go file no package of the head builds (the last file of a deleted package) refuses the store.
func TestReachStoreDeltaCoversEveryBuildInput(t *testing.T) {
	bridge := func(call string) string {
		return "package bridge\n\nimport \"m/b\"\n\nfunc Run() { " + call + " }\n"
	}
	sf := newStoreFixtureWith(t, map[string]string{
		"retired/tool.go":           "package retired\n",
		"testdata/bridge/bridge.go": bridge("_ = b.Name()"),
		"d/d_test.go":               "package d\n\nimport (\n\t\"testing\"\n\n\t\"m/testdata/bridge\"\n)\n\nfunc TestT(t *testing.T) { bridge.Run() }\n",
	})
	// d's test binary links the testdata package: the go list of the head names it in the Deps of m/d.test.
	golist, err := os.ReadFile(sf.f.golist)
	if err != nil {
		t.Fatal(err)
	}
	const dBin = `{"Deps":["m/d [m/d.test]","m/b"],"ImportPath":"m/d.test"}`
	if !strings.Contains(string(golist), dBin) {
		t.Fatalf("the fixture go list has no line %s:\n%s", dBin, golist)
	}
	withBridge := strings.Replace(string(golist), dBin, `{"Deps":["m/d [m/d.test]","m/b","m/testdata/bridge"],"ImportPath":"m/d.test"}`, 1)
	if err := os.WriteFile(sf.f.golist, []byte(withBridge), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Run("a_changed_testdata_package_a_test_imports_is_in_delta", func(t *testing.T) {
		shas := sf.branch(t, "bridge", map[string]string{"testdata/bridge/bridge.go": bridge("_, _ = b.Load()")}, map[string]string{"walked/data.txt": "data\n"})
		got, line := sf.storeVerdict(t, sf.store, shas[0])
		if got != "AFFECTED 3 c d e" || line != "reach store "+sf.s[:12]+": ancestor+Δ 1" {
			t.Fatalf("got %q, line %q; want AFFECTED 3 c d e and an ancestor+Δ 1 line", got, line)
		}
	})
	t.Run("the_deleted_last_file_of_a_package_refuses_the_store", func(t *testing.T) {
		sf.repo.git("checkout", "-q", "-b", "retire", sf.s)
		sf.repo.git("rm", "-q", "retired/tool.go")
		sf.repo.git("commit", "-q", "-m", "retire")
		mergeBase := sf.repo.git("rev-parse", "HEAD")
		sf.repo.write("walked/data.txt", "data\n")
		sf.repo.git("add", "-A")
		sf.repo.git("commit", "-q", "-m", "data")
		if sf.repo.err != nil {
			t.Fatal(sf.repo.err)
		}
		got, line := sf.storeVerdict(t, sf.store, mergeBase)
		want := "reach store " + sf.s[:12] + ": refused (retired/tool.go differs between the store tree and the head and is in no listed package)"
		if got != closureOfB || line != want {
			t.Fatalf("got %q, line %q; want %s and %q", got, line, closureOfB, want)
		}
	})
}

// (5) plan-reads --reach-assert: the head's reachers of each site must be inside the selection the plan makes from the
// store; stale rows that miss a reacher are red, the true store is green, and a head with no Go change computes nothing.
func TestReachStoreAssert(t *testing.T) {
	sf := newStoreFixture(t)
	sf.branch(t, "exact", map[string]string{"walked/data.txt": "data\n"})
	sf.branch(t, "stale", map[string]string{"d/d_test.go": reachTest("d", "\t_, _ = b.Load()\n")}, map[string]string{"walked/data.txt": "data\n"})
	assert := func(t *testing.T, store string) cmdResult {
		t.Helper()
		return reachRun(t, sf.f.root, reachEnv(), "--reach-assert", store, "--reach-store-sha", sf.s, "--golist", sf.f.golist)
	}
	t.Run("the_true_store_is_green", func(t *testing.T) {
		res := assert(t, sf.store)
		if res.code != 0 || !strings.Contains(res.stdout, "reach store "+sf.s[:12]+": ancestor+Δ 1") || !strings.Contains(res.stdout, "program run(s)") {
			t.Fatalf("want a computed green assert (exit 0):\n%s%s", res.stdout, res.stderr)
		}
	})
	t.Run("stale_rows_that_miss_a_reacher_are_red", func(t *testing.T) {
		head, body := editStore(t, sf.good, func(l string) string {
			if l == "b\tb.go\te" {
				return ""
			}
			return l
		})
		file := writeStore(t, filepath.Join(sf.work, "store-stale"), reseal(head[3], head[5], body))
		res := assert(t, file)
		want := "reach-assert: b b.go: reacher(s) e of the head are outside the selection from the store of " + sf.s[:12]
		if res.code != 1 || !strings.Contains(res.stdout, want) {
			t.Fatalf("want exit 1 and %q:\n%s%s", want, res.stdout, res.stderr)
		}
	})
	t.Run("no_go_change_computes_nothing", func(t *testing.T) {
		sf.checkout(t, "exact")
		res := assert(t, sf.store)
		want := "plan-reads: reach-assert: skipped: no Go, module or compiled file differs between " + sf.s[:12] + " and HEAD"
		if res.code != 0 || !strings.Contains(res.stdout, want) || strings.Contains(res.stdout, "program run(s)") {
			t.Fatalf("want exit 0, %q and no compute:\n%s%s", want, res.stdout, res.stderr)
		}
	})
}

// The assert compares the head reachers of each site with the selection the plan makes over every site: e, which a stale
// row of b/b.go misses, is selected by the stored row of b/other.go, as the plan selects it.
func TestReachStoreAssertCountsTheSelectionOfEverySite(t *testing.T) {
	sf := newStoreFixtureWith(t, map[string]string{
		"b/other.go":  "package b\n\nimport \"os\"\n\nfunc Load3() ([]byte, error) { return os.ReadFile(os.Getenv(\"READ_PATH_3\")) }\n",
		"e/e_test.go": reachTest("e", "\t_, _ = b.Load2()\n\t_, _ = b.Load3()\n"),
	})
	if !strings.Contains(string(sf.good), "\nb\tother.go\te\n") {
		t.Fatalf("the store of S does not hold the row e of b/other.go:\n%s", sf.good)
	}
	sf.branch(t, "stale", map[string]string{"d/d_test.go": reachTest("d", "\t_, _ = b.Load()\n")}, map[string]string{"walked/data.txt": "data\n"})
	head, body := editStore(t, sf.good, func(l string) string {
		if l == "b\tb.go\te" {
			return ""
		}
		return l
	})
	file := writeStore(t, filepath.Join(sf.work, "store-stale"), reseal(head[3], head[5], body))
	res := reachRun(t, sf.f.root, reachEnv(), "--reach-assert", file, "--reach-store-sha", sf.s, "--golist", sf.f.golist)
	if res.code != 0 || strings.Contains(res.stdout, "reach-assert: b ") || !strings.Contains(res.stdout, "program run(s)") {
		t.Fatalf("want a computed green assert (exit 0), e selected through the stored row of b/other.go:\n%s%s", res.stdout, res.stderr)
	}
}

// writeGoList writes a go list -test -json stand-in of the reach fixture at root: its packages, and the test binary of each
// key of bins with the packages it links.
func writeGoList(t *testing.T, root, file string, bins map[string][]string) {
	t.Helper()
	mod := map[string]string{"Path": "m"}
	var lines []string
	add := func(e map[string]any) {
		raw, err := json.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines, string(raw))
	}
	for _, p := range []string{"a", "b", "c", "d", "e", "f", "x", "internal/testsupport/h", "internal/cigates/affected"} {
		add(map[string]any{"ImportPath": "m/" + p, "Dir": filepath.Join(root, p), "Module": mod})
	}
	add(map[string]any{"ImportPath": "m/cmd/tool", "Dir": filepath.Join(root, "cmd/tool"), "Module": mod, "Deps": []string{"m/a", "m/b"}})
	owners := make([]string, 0, len(bins))
	for p := range bins {
		owners = append(owners, p)
	}
	sort.Strings(owners)
	for _, p := range owners {
		deps := []string{"m/" + p + " [m/" + p + ".test]"}
		for _, d := range bins[p] {
			deps = append(deps, "m/"+d)
		}
		add(map[string]any{"ImportPath": "m/" + p + ".test", "Deps": deps})
	}
	if err := os.WriteFile(file, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

// CHAOS-15336: the reach rows come from the integration build, so a program can reach a site only through a tagged file:
// here d's test is //go:build integration and calls b.Name, and the head makes Name call the site Load. The untagged go
// list does not link d to b, so the untagged links alone report d as missed (a red leg, never a narrower plan); with the
// integration go list (--golist-integration) the assert credits a reacher that the untagged OR the integration links put
// in the selection, here closure(Δ) of b.
func TestReachStoreAssertCreditsTheIntegrationLinks(t *testing.T) {
	sf := newStoreFixtureWith(t, map[string]string{"d/d_test.go": "//go:build integration\n\n" + reachTest("d", "\t_ = b.Name()\n")})
	sf.branch(t, "tagged", map[string]string{"b/b.go": strings.Replace(storeReader, "func Name() string { return \"b\" }", "func Name() string { _, _ = Load(); return \"b\" }", 1)})
	untagged := filepath.Join(sf.work, "golist-untagged.json")
	integration := filepath.Join(sf.work, "golist-integration.json")
	bins := map[string][]string{"a": nil, "b": nil, "c": {"b"}, "d": nil, "e": {"b"}, "f": {"b"}, "x": nil}
	writeGoList(t, sf.f.root, untagged, bins)
	bins["d"] = []string{"b"}
	writeGoList(t, sf.f.root, integration, bins)
	args := []string{"--reach-assert", sf.store, "--reach-store-sha", sf.s, "--golist", untagged}
	t.Run("the_untagged_links_alone_miss_the_tagged_reacher", func(t *testing.T) {
		res := reachRun(t, sf.f.root, reachEnv(), args...)
		want := "reach-assert: b b.go: reacher(s) d of the head are outside the selection from the store of " + sf.s[:12]
		if res.code != 1 || !strings.Contains(res.stdout, want) {
			t.Fatalf("want exit 1 and %q:\n%s%s", want, res.stdout, res.stderr)
		}
	})
	t.Run("the_integration_links_credit_it", func(t *testing.T) {
		res := reachRun(t, sf.f.root, reachEnv(), append(append([]string{}, args...), "--golist-integration", integration)...)
		if res.code != 0 || strings.Contains(res.stdout, "reach-assert: b ") || !strings.Contains(res.stdout, "program run(s)") {
			t.Fatalf("want a computed green assert (exit 0), d credited through its integration links to b:\n%s%s", res.stdout, res.stderr)
		}
	})
}

// CHAOS-15336: the store of a commit stands only for a merge base on whose first-parent chain that commit is. A store of a
// newer commit, or of a side-branch commit merged into main (an ancestor, but not a first parent), is refused: the closure
// of every site. The check is bounded: git rev-list --first-parent <store>..<merge base> walks only the first-parent commits
// the store commit does not hold, never all of main.
func TestReachStoreRefusesAStoreOffTheFirstParentChain(t *testing.T) {
	sf := newStoreFixture(t)
	head, body := editStore(t, sf.good, func(l string) string { return l })
	resealed := func(name, sha string) string {
		return filepath.Dir(writeStore(t, filepath.Join(sf.work, name), reseal(head[3], sha, body)))
	}
	t.Run("a_store_of_a_newer_commit", func(t *testing.T) {
		n := sf.branch(t, "ahead", map[string]string{"walked/data.txt": "data\n"})[0]
		got, line := sf.storeVerdictOf(t, resealed("store-ahead", n), n, sf.s)
		want := "reach store " + n[:12] + ": refused (the store commit " + n[:12] + " is not an ancestor of the merge base " + sf.s[:12] + ")"
		if got != closureOfB || line != want {
			t.Fatalf("got %q, line %q; want %s and %q", got, line, closureOfB, want)
		}
	})
	t.Run("a_store_of_a_side_branch_commit_merged_into_main", func(t *testing.T) {
		side := sf.branch(t, "side", map[string]string{"walked/side.txt": "side\n"})[0]
		m1 := sf.branch(t, "main2", map[string]string{"walked/data.txt": "data\n"})[0]
		sf.repo.git("merge", "-q", "--no-ff", "--no-edit", "-m", "merge side", "side")
		m := sf.repo.git("rev-parse", "HEAD")
		// The bound: from the merge the first-parent walk lists the merge and m1 and stops at S, which the side commit holds;
		// 2 commits, whatever the history behind S.
		walked := strings.Fields(sf.repo.git("rev-list", "--first-parent", side+".."+m))
		if sf.repo.err != nil {
			t.Fatal(sf.repo.err)
		}
		if len(walked) != 2 || walked[0] != m || walked[1] != m1 {
			t.Fatalf("the first-parent walk %s..%s lists %q, want the merge and %s only", side[:12], m[:12], walked, m1[:12])
		}
		got, line := sf.storeVerdictOf(t, resealed("store-side", side), side, m)
		want := "reach store " + side[:12] + ": refused (the store commit " + side[:12] + " is not on the first-parent chain of the merge base " + m[:12] + ")"
		if got != closureOfB || line != want {
			t.Fatalf("got %q, line %q; want %s and %q", got, line, closureOfB, want)
		}
	})
}
