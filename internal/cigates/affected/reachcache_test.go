package affected_test

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/cigates/affected"
)

// CHAOS-11421: the input hash of the reach computation (reachKey, `plan-reads --print-reach-key`, the key of a reach
// store header) moves with every input of the computation and with nothing else. These tests run the built cigate on a
// fixture module (the planted faults of reach_test.go's style).

func reachEnv(extra ...string) []string {
	return inheritedEnv([]string{"GOFLAGS", "GOWORK", "GOTOOLCHAIN"}, append([]string{"GOFLAGS=-mod=mod", "GOWORK=off", "GOTOOLCHAIN=local",
		"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null"}, extra...)...)
}

func reachRun(t *testing.T, root string, env []string, args ...string) cmdResult {
	t.Helper()
	return cmdSpec{dir: root, env: env}.run(cigate(t), append([]string{"plan-reads", "--root", root}, args...)...)
}

func reachKeyOf(t *testing.T, root string, env []string) string {
	t.Helper()
	res := reachRun(t, root, env, "--print-reach-key")
	key := strings.TrimSpace(res.stdout)
	if res.code != 0 || len(key) != 64 {
		t.Fatalf("--print-reach-key exited %d:\n%s%s", res.code, res.stdout, res.stderr)
	}
	return key
}

func appendTo(t *testing.T, path, text string) {
	t.Helper()
	old, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(old, text...), 0o644); err != nil {
		t.Fatal(err)
	}
}

func reachCacheHead() map[string]string {
	return map[string]string{
		"b/b.go":         reachReader,
		"b/embed.go":     "package b\n\nimport \"embed\"\n\n//go:embed assets/*.txt\nvar assets embed.FS\n",
		"b/assets/x.txt": "x\n",
		"b/notes.txt":    "notes\n",
		"c/c_test.go":    reachCaller,
		"d/d_test.go":    reachTest("d", "\t_ = b.Name()\n"),
		"e/e.go":         "package e\n",
		"f/f.go":         "package f\n",
	}
}

func TestReachCacheKeyCoversEveryInput(t *testing.T) {
	f, _ := reachFixture(t, reachCacheHead())
	primeReachFixture(t, f)
	env := reachEnv("CGO_ENABLED=0")
	base := reachKeyOf(t, f.root, env)
	if again := reachKeyOf(t, f.root, env); again != base {
		t.Fatalf("the key is not stable: %s then %s", base, again)
	}
	p := func(rel string) string { return filepath.Join(f.root, filepath.FromSlash(rel)) }
	changes := []struct {
		name  string
		apply func()
		env   []string
		undo  func()
	}{
		{name: "a .go file", apply: func() { appendTo(t, p("b/b.go"), "\n// x\n") }},
		{name: "a _test.go file", apply: func() { appendTo(t, p("c/c_test.go"), "\n// x\n") }},
		{name: "a new untracked .go file", apply: func() { appendTo(t, p("e/new.go"), "package e\n") }},
		{name: "go.mod", apply: func() { appendTo(t, p("go.mod"), "\n// x\n") }},
		{name: "go.sum", apply: func() { appendTo(t, p("go.sum"), "x\n") }},
		{name: "reads.tsv", apply: func() { appendTo(t, p(tablesDir+"reads.tsv"), "# x\n") }},
		{name: "a go:embed file", apply: func() { appendTo(t, p("b/assets/x.txt"), "y\n") }},
		{name: "a non-Go file beside Go files", apply: func() { appendTo(t, p("b/notes.txt"), "y\n") }},
		{name: "GOFLAGS", env: reachEnv("GOFLAGS=-mod=readonly")},
		{name: "GOARCH", env: reachEnv("GOARCH=" + otherArch())},
		{name: "GOOS", env: reachEnv("GOOS=freebsd")},
		{name: "CGO_ENABLED", env: reachEnv("CGO_ENABLED=1")},
		{name: "GOEXPERIMENT", env: reachEnv("GOEXPERIMENT=fieldtrack")},
	}
	for _, c := range changes {
		t.Run(c.name, func(t *testing.T) {
			if c.apply != nil {
				snap := snapshotTree(t, f.root)
				c.apply()
				defer restoreTree(t, f.root, snap)
			}
			e := env
			if c.env != nil {
				e = c.env
			}
			if got := reachKeyOf(t, f.root, e); got == base {
				t.Fatalf("changing %s kept the key %s: a stale result would be reused", c.name, base)
			}
		})
	}
	for _, rel := range []string{"docs/a.md", ".github/workflows/go.yml", "ci/check_go.sh", "web/readme.txt"} {
		snap := snapshotTree(t, f.root)
		appendTo(t, p(rel), "\nchanged\n")
		got := reachKeyOf(t, f.root, env)
		restoreTree(t, f.root, snap)
		if got != base {
			t.Errorf("changing %s moved the key: a change outside the Go inputs must reuse", rel)
		}
	}
}

func otherArch() string {
	if runtime.GOARCH == "amd64" {
		return "arm64"
	}
	return "amd64"
}

func snapshotTree(t *testing.T, root string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		b, err := os.ReadFile(path)
		out[path] = b
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func restoreTree(t *testing.T, root string, snap map[string][]byte) {
	t.Helper()
	now := snapshotTree(t, root)
	for path := range now {
		if _, ok := snap[path]; !ok {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		}
	}
	for path, b := range snap {
		if err := os.WriteFile(path, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// CHAOS-11421 r1: inputs the first key missed.
func TestReachCacheKeyIncludesIgnoredGoFiles(t *testing.T) {
	f, _ := reachFixture(t, reachCacheHead())
	appendTo(t, filepath.Join(f.root, ".git"+"ignore"), "d/ignored_test.go\n")
	env := reachEnv()
	without := reachKeyOf(t, f.root, env)
	appendTo(t, filepath.Join(f.root, "d", "ignored_test.go"), reachTest("d", "\t_ = b.Load\n"))
	if with := reachKeyOf(t, f.root, env); with == without {
		t.Fatal("a git-ignored .go file that the build loads left the key unchanged")
	}
}

func TestReachCacheKeyIncludesTheFileSelectionEnvironment(t *testing.T) {
	f, _ := reachFixture(t, reachCacheHead())
	base := reachEnv("GOARCH=amd64", "GOAMD64=v1", "GOARM64=v8.0")
	key := reachKeyOf(t, f.root, base)
	for name, e := range map[string][]string{
		"GOAMD64": reachEnv("GOARCH=amd64", "GOAMD64=v3", "GOARM64=v8.0"),
		"GOARM64": reachEnv("GOARCH=amd64", "GOAMD64=v1", "GOARM64=v9.0"),
	} {
		if got := reachKeyOf(t, f.root, e); got == key {
			t.Errorf("%s left the key unchanged", name)
		}
	}
}

func TestReachCacheRefusesALocalReplaceOutsideTheRepository(t *testing.T) {
	f, work := reachFixture(t, reachCacheHead())
	ext := filepath.Join(work, "ext")
	if err := os.MkdirAll(ext, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{"go.mod": "module ext\n", "e.go": "package ext\n"} {
		if err := os.WriteFile(filepath.Join(ext, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	primeReachFixture(t, f)
	appendTo(t, filepath.Join(f.root, "go.mod"), "\nrequire ext v0.0.0\n\nreplace ext => ../ext\n")
	if res := reachRun(t, f.root, reachEnv(), "--print-reach-key"); res.code == 0 {
		t.Fatalf("a replace outside the repository must give no key:\n%s%s", res.stdout, res.stderr)
	}
}

// CHAOS-15209: a reach.d directory is no input of the computation any more (the loader refuses one): adding it, or a
// file in it, leaves the key as it was.
func TestReachKeyIgnoresReachDir(t *testing.T) {
	f, _ := reachFixture(t, reachCacheHead())
	env := reachEnv()
	// The first go command in the fixture may add go.sum; take that key once before comparing.
	reachKeyOf(t, f.root, env)
	base := reachKeyOf(t, f.root, env)
	appendTo(t, filepath.Join(f.root, filepath.FromSlash(tablesDir+"reach.d/b.tsv")), "b\tb.go\tc\n")
	if got := reachKeyOf(t, f.root, env); got != base {
		t.Fatalf("a reach.d file moved the key from %s to %s: the store no longer reads it", base, got)
	}
}

func TestReachCacheKeyIncludesAReplaceTreeInsideTheRepository(t *testing.T) {
	head := reachCacheHead()
	head["ext/go.mod"] = "module ext\n"
	head["ext/e.go"] = "package ext\n"
	f, _ := reachFixture(t, head)
	appendTo(t, filepath.Join(f.root, "go.mod"), "\nrequire ext v0.0.0\n\nreplace ext => ./ext\n")
	env := reachEnv()
	before := reachKeyOf(t, f.root, env)
	appendTo(t, filepath.Join(f.root, "ext", "e.go"), "\nfunc F() {}\n")
	if after := reachKeyOf(t, f.root, env); after == before {
		t.Fatal("a change in a replace tree inside the repository left the key unchanged")
	}
}

// CHAOS-11421 r2: the key is the whole `go env -json` minus a named denylist of volatile path keys.
func TestReachCacheKeyCoversTheCompilerEnvironment(t *testing.T) {
	f, _ := reachFixture(t, reachCacheHead())
	// The first go command in the fixture may add go.sum; take that key once before comparing.
	reachKeyOf(t, f.root, reachEnv())
	base := reachKeyOf(t, f.root, reachEnv("CGO_ENABLED=1", "CC=gcc"))
	for name, e := range map[string][]string{
		"CC":           reachEnv("CGO_ENABLED=1", "CC=/definitely/missing/c-compiler"),
		"CXX":          reachEnv("CGO_ENABLED=1", "CC=gcc", "CXX=/definitely/missing/cxx"),
		"CGO_CFLAGS":   reachEnv("CGO_ENABLED=1", "CC=gcc", "CGO_CFLAGS=-O0"),
		"CGO_CXXFLAGS": reachEnv("CGO_ENABLED=1", "CC=gcc", "CGO_CXXFLAGS=-O0"),
		"CGO_LDFLAGS":  reachEnv("CGO_ENABLED=1", "CC=gcc", "CGO_LDFLAGS=-s"),
		"PKG_CONFIG":   reachEnv("CGO_ENABLED=1", "CC=gcc", "PKG_CONFIG=/definitely/missing/pkg-config"),
		"GOFLAGS":      reachEnv("CGO_ENABLED=1", "CC=gcc", "GOFLAGS=-tags=extra"),
	} {
		if got := reachKeyOf(t, f.root, e); got == base {
			t.Errorf("%s left the key unchanged: a cached result would skip the load that now fails", name)
		}
	}
}

func TestReachCacheKeyIgnoresVolatilePathVariables(t *testing.T) {
	f, _ := reachFixture(t, reachCacheHead())
	// The first go command in the fixture may add go.sum; take that key once before comparing.
	reachKeyOf(t, f.root, reachEnv())
	base := reachKeyOf(t, f.root, reachEnv())
	other := reachEnv("GOCACHE="+t.TempDir(), "GOTMPDIR="+t.TempDir(), "GOPATH="+t.TempDir(), "GOTELEMETRYDIR="+t.TempDir())
	if got := reachKeyOf(t, f.root, other); got != base {
		t.Fatal("a different GOCACHE, GOTMPDIR, GOPATH or GOTELEMETRYDIR moved the key: a runner path would miss every restore")
	}
}

// The scan memo's file reads live beside this file's existing source-hash tests
// so their declared dynamic-read site remains reachcache_test.go.
type scanMemoKey struct {
	root string
	hash [sha256.Size]byte
}

type scanMemoEntry struct {
	once  sync.Once
	reads []affected.Read
	err   error
}

type scanMemo struct {
	entries sync.Map // scanMemoKey -> *scanMemoEntry
}

// scanner captures the source identity once. Its closure is valid only while
// that tree is unchanged; callers editing a tree must request a new scanner.
// Hash or scan errors fail open to a live scan, never an empty cached answer.
func (m *scanMemo) scanner(root string) func(string) ([]affected.Read, error) {
	root, err := filepath.Abs(root)
	if err != nil {
		return affected.ScanReads
	}
	sources, err := affected.ScannedGoSources(root)
	if err != nil {
		return affected.ScanReads
	}
	sort.Strings(sources)
	h := sha256.New()
	for _, rel := range sources {
		body, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
		if err != nil {
			return affected.ScanReads
		}
		fmt.Fprintf(h, "%d:%s%d:", len(rel), rel, len(body))
		_, _ = h.Write(body)
	}
	key := scanMemoKey{root: root}
	copy(key.hash[:], h.Sum(nil))
	value, _ := m.entries.LoadOrStore(key, &scanMemoEntry{})
	entry := value.(*scanMemoEntry)
	return func(requested string) ([]affected.Read, error) {
		if requested != root {
			return affected.ScanReads(requested)
		}
		entry.once.Do(func() { entry.reads, entry.err = affected.ScanReads(root) })
		if entry.err != nil {
			m.entries.Delete(key)
			return affected.ScanReads(requested)
		}
		// Keep consumers from changing the shared scan, including concurrent verdicts.
		return append([]affected.Read(nil), entry.reads...), nil
	}
}

var unchangedRealTree struct {
	once sync.Once
	scan func(string) ([]affected.Read, error)
	memo scanMemo
}

// realTreeScan is exclusively for the unchanged checkout. Its root and source
// hash are computed once per process. Fixtures/overlays keep a live ScanReads.
func realTreeScan(t *testing.T) func(string) ([]affected.Read, error) {
	t.Helper()
	root := repoRoot(t)
	unchangedRealTree.once.Do(func() { unchangedRealTree.scan = unchangedRealTree.memo.scanner(root) })
	return unchangedRealTree.scan
}

func TestReadsPathsAreTrackedRepositoryPaths(t *testing.T) {
	affected.CheckReadsPathsAreTrackedRepositoryPaths(t, realTreeScan(t))
}

func scanMemoFixture(t *testing.T, path string) string {
	t.Helper()
	root := t.TempDir()
	for rel, body := range map[string]string{
		"go.mod":       "module m\n",
		"p/p.go":       fmt.Sprintf("package p\nvar doc = %q\n", "../docs/"+path),
		"docs/" + path: "fixture\n",
	} {
		file := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func requireScanPath(t *testing.T, scan func(string) ([]affected.Read, error), root, want string) {
	t.Helper()
	reads, err := scan(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range reads {
		if r.Kind == affected.ReadPath && r.File == "p/p.go" && r.Path == want {
			return
		}
	}
	t.Fatalf("scan of %s = %+v, want %s", root, reads, want)
}

func TestScanMemoSeparatesRoots(t *testing.T) {
	var memo scanMemo
	a := scanMemoFixture(t, "a.md")
	b := scanMemoFixture(t, "b.md")
	requireScanPath(t, memo.scanner(a), a, "docs/a.md")
	requireScanPath(t, memo.scanner(b), b, "docs/b.md")
	// Even a captured scanner cannot serve its memo to a fixture/overlay root.
	requireScanPath(t, memo.scanner(a), b, "docs/b.md")

	// Identical Go paths and bytes still need separate entries: the root's
	// first-level names affect which literals ScanReads recognizes.
	c := scanMemoFixture(t, "a.md")
	if err := os.RemoveAll(filepath.Join(c, "docs")); err != nil {
		t.Fatal(err)
	}
	reads, err := memo.scanner(c)(c)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range reads {
		if r.Kind == affected.ReadPath && r.Path == "docs/a.md" {
			t.Fatalf("a different root reused the first scan: %+v", reads)
		}
	}
}

func TestScanMemoHashesSourceBytesAndPaths(t *testing.T) {
	var memo scanMemo
	root := scanMemoFixture(t, "a.md")
	requireScanPath(t, memo.scanner(root), root, "docs/a.md")
	file := filepath.Join(root, "p", "p.go")
	if err := os.WriteFile(file, []byte("package p\nvar doc = \"../docs/b.md\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	requireScanPath(t, memo.scanner(root), root, "docs/b.md")
	if err := os.Rename(file, filepath.Join(root, "p", "renamed.go")); err != nil {
		t.Fatal(err)
	}
	reads, err := memo.scanner(root)(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range reads {
		if r.File == "p/renamed.go" && r.Path == "docs/b.md" {
			return
		}
	}
	t.Fatalf("renamed source absent from scan: %+v", reads)
}

func TestScanMemoConcurrentReuse(t *testing.T) {
	var memo scanMemo
	root := scanMemoFixture(t, "a.md")
	scan := memo.scanner(root)
	var wg sync.WaitGroup
	var successes atomic.Int32
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			reads, err := scan(root)
			if err == nil {
				for i := range reads {
					if reads[i].Path == "docs/a.md" {
						successes.Add(1)
						reads[i].Path = "private copy"
					}
				}
			}
		}()
	}
	wg.Wait()
	if got := successes.Load(); got != 16 {
		t.Fatalf("successful independent scans = %d, want 16", got)
	}
	entries := 0
	memo.entries.Range(func(_, _ any) bool { entries++; return true })
	if entries != 1 {
		t.Fatalf("memo entries = %d, want 1", entries)
	}
	requireScanPath(t, scan, root, "docs/a.md")
}

func TestScanMemoFailsOpen(t *testing.T) {
	var memo scanMemo
	root := filepath.Join(t.TempDir(), "missing")
	scan := memo.scanner(root) // fingerprint fails, so use a live scan later.
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "p.go"), []byte("package p\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := scan(root); err != nil {
		t.Fatalf("hash failure did not fall back: %v", err)
	}
	file := filepath.Join(root, "p.go")
	if err := os.WriteFile(file, []byte("package p\nfunc broken(\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	scan = memo.scanner(root)
	if _, err := scan(root); err == nil {
		t.Fatal("scan error was hidden")
	}
	if err := os.WriteFile(file, []byte("package p\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := scan(root); err != nil {
		t.Fatalf("scan error was cached instead of failing open: %v", err)
	}
}
