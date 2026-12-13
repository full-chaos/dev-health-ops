package sharedserver_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// isolatedScopeRoots are the package trees whose test funcs are classified.
var isolatedScopeRoots = []string{
	"internal/storage/postgres",
	"internal/pgmigrate",
	"internal/storage/roleprovision",
	"internal/storage/roleacl",
	"internal/rivermigrate",
	"internal/storage/river",
}

var (
	funcHeader = regexp.MustCompile(`^func\s+(\([^)]*\)\s*)?([A-Za-z_][A-Za-z0-9_]*)\(`)
	sharedCall = regexp.MustCompile(`\bcontainers\.Start(Postgres|ClickHouse)(FromTemplate)?\(`)
)

// scopeStatements is serverWide with DROP SCHEMA left out: a schema lives in one database, so it is not server-wide state.
var scopeStatements = scopeStatementList()

func scopeStatementList() []struct {
	name    string
	words   []string
	pattern *regexp.Regexp
} {
	var out []struct {
		name    string
		words   []string
		pattern *regexp.Regexp
	}
	for _, statement := range serverWide {
		if strings.HasPrefix(statement.name, "DROP ROLE, USER") {
			statement.pattern = regexp.MustCompile(`(?i)\bDROP\s+(ROLE|USER|GROUP|DATABASE)\b`)
		}
		out = append(out, statement)
	}
	return out
}

type funcFacts struct {
	file     string
	line     int
	kinds    map[string]bool
	isolated bool
	shared   bool
	calls    []string
}

// scopeFacts reads every test file of the package trees under root and returns, per package dir, the facts of each top-level func.
func scopeFacts(t *testing.T, root string, roots []string) map[string]map[string]*funcFacts {
	t.Helper()
	files := map[string][]string{}
	for _, tree := range roots {
		err := filepath.WalkDir(filepath.Join(root, tree), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if entry.Name() == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			if strings.HasSuffix(path, "_test.go") {
				files[filepath.Dir(path)] = append(files[filepath.Dir(path)], path)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	out := map[string]map[string]*funcFacts{}
	for dir, list := range files {
		rel, _ := filepath.Rel(root, dir)
		rel = filepath.ToSlash(rel)
		funcs := map[string]*funcFacts{}
		for _, file := range list {
			data, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			lines := strings.Split(string(data), "\n")
			regions := topLevelFuncs(lines)
			infos := lexLines(lines)
			names := map[int]string{}
			for number, line := range lines {
				if m := funcHeader.FindStringSubmatch(line); m != nil {
					names[number] = m[2]
					funcs[m[2]] = &funcFacts{file: filepath.Base(file), line: number + 1, kinds: map[string]bool{}}
				}
			}
			for number, line := range lines {
				if regions[number] < 0 || strings.HasPrefix(strings.TrimSpace(line), "//") {
					continue
				}
				facts := funcs[names[regions[number]]]
				if facts == nil {
					continue
				}
				if isolatedCall.MatchString(line) {
					facts.isolated = true
				}
				if sharedCall.MatchString(line) {
					facts.shared = true
				}
				facts.calls = append(facts.calls, funcCalls(infos[number].code)...)
				joined, end := concatenation(infos, number)
				for _, statement := range scopeStatements {
					if matches(statement.pattern, line) || (joined != "" && matches(statement.pattern, joined) &&
						!anyMatches(statement.pattern, lines[number:end+1])) {
						facts.kinds[statement.name] = true
					}
				}
			}
		}
		out[rel] = funcs
	}
	return out
}

var callName = regexp.MustCompile(`(?:^|[^.A-Za-z0-9_])([A-Za-z_][A-Za-z0-9_]*)\(`)

func funcCalls(code string) []string {
	var names []string
	for _, m := range callName.FindAllStringSubmatch(code, -1) {
		names = append(names, m[1])
	}
	return names
}

// closure returns facts merged over fn and every same-package func it calls, directly or not.
func closure(funcs map[string]*funcFacts, start string) (kinds []string, isolated, shared bool) {
	seen := map[string]bool{}
	kindSet := map[string]bool{}
	var walk func(name string)
	walk = func(name string) {
		facts := funcs[name]
		if facts == nil || seen[name] {
			return
		}
		seen[name] = true
		isolated = isolated || facts.isolated
		shared = shared || facts.shared
		for kind := range facts.kinds {
			kindSet[kind] = true
		}
		for _, call := range facts.calls {
			walk(call)
		}
	}
	walk(start)
	for kind := range kindSet {
		kinds = append(kinds, kind)
	}
	sort.Strings(kinds)
	return kinds, isolated, shared
}

// isolatedInScope returns, per package dir, the test funcs that need a private server: one that
// takes StartPostgresIsolated, or one that starts a server and changes server-wide state. A test
// that starts no server cannot change one, whatever statements its strings hold.
func isolatedInScope(facts map[string]map[string]*funcFacts) map[string][]string {
	out := map[string][]string{}
	for dir, funcs := range facts {
		for name := range funcs {
			if !strings.HasPrefix(name, "Test") {
				continue
			}
			kinds, isolated, shared := closure(funcs, name)
			if isolated || (len(kinds) > 0 && shared) {
				out[dir] = append(out[dir], name)
			}
		}
		sort.Strings(out[dir])
	}
	return out
}

func contains(names []string, name string) bool {
	for _, other := range names {
		if other == name {
			return true
		}
	}
	return false
}

// scopeProblems compares the code with the reviewed list and the open debt.
func scopeProblems(facts map[string]map[string]*funcFacts, listed, debt map[string][]string) []string {
	var problems []string
	computed := isolatedInScope(facts)
	for dir, names := range computed {
		for _, name := range names {
			if !contains(listed[dir], name) {
				problems = append(problems, dir+": "+name+" needs a private server but is not in isolatedTests")
			}
		}
	}
	for dir, names := range listed {
		for _, name := range names {
			if !contains(computed[dir], name) {
				problems = append(problems, dir+": "+name+" is in isolatedTests but no longer needs a private server (or is gone)")
				continue
			}
			_, isolated, shared := closure(facts[dir], name)
			private := isolated && !shared
			switch {
			case !private && !contains(debt[dir], name):
				problems = append(problems, dir+": "+name+" is Isolated but uses the shared path; take containers.StartPostgresIsolated in it and in every helper it starts a server with")
			case private && contains(debt[dir], name):
				problems = append(problems, dir+": "+name+" now takes a private server; remove it from sharedPathDebt")
			}
		}
	}
	for dir, names := range debt {
		for _, name := range names {
			if !contains(listed[dir], name) {
				problems = append(problems, dir+": "+name+" is in sharedPathDebt but not in isolatedTests")
			}
		}
	}
	sort.Strings(problems)
	return problems
}

func TestIsolatedScopeTestsTakeAPrivateServer(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	facts := scopeFacts(t, root, isolatedScopeRoots)
	if len(isolatedTests) == 0 {
		t.Fatal("isolatedTests is empty; the guard would pass on nothing")
	}
	for _, problem := range scopeProblems(facts, isolatedTests, sharedPathDebt) {
		t.Error(problem)
	}
}

func TestIsolatedScopeGuardCatchesAPlantedSharedPathMutation(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "internal", "planted", "planted_test.go")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	body := "package planted\n\n" +
		"func TestSharedMutation(t *testing.T) {\n\tinstance, _ := containers.StartPostgres(ctx)\n\tplantSetting(instance)\n}\n\n" +
		"func plantSetting(instance *containers.Instance) {\n\texec(\"ALTER SYSTEM SET work_mem = '7MB'\")\n}\n\n" +
		"func TestPrivateMutation(t *testing.T) {\n\tinstance, _ := containers.StartPostgresIsolated(ctx)\n\texec(\"ALTER ROLE app SET search_path = x\")\n}\n\n" +
		"func TestNoServer(t *testing.T) {\n\twant := \"ALTER SYSTEM SET work_mem = '7MB'\"\n}\n\n" +
		"func TestSharedSafe(t *testing.T) {\n\tinstance, _ := containers.StartPostgres(ctx)\n\texec(\"CREATE TABLE only_here (id int)\")\n}\n"
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	facts := scopeFacts(t, root, []string{"internal/planted"})
	dir := "internal/planted"
	both := map[string][]string{dir: {"TestPrivateMutation", "TestSharedMutation"}}

	got := scopeProblems(facts, both, nil)
	if len(got) != 1 || !strings.Contains(got[0], "TestSharedMutation is Isolated but uses the shared path") {
		t.Errorf("planted shared-path ALTER SYSTEM: problems = %q, want only TestSharedMutation on the shared path", got)
	}
	if got := scopeProblems(facts, both, map[string][]string{dir: {"TestSharedMutation"}}); len(got) != 0 {
		t.Errorf("a debt row did not cover the planted test: %q", got)
	}
	got = scopeProblems(facts, map[string][]string{dir: {"TestPrivateMutation"}}, nil)
	if len(got) != 1 || !strings.Contains(got[0], "TestSharedMutation needs a private server but is not in isolatedTests") {
		t.Errorf("an unlisted server-wide test was not reported: %q", got)
	}
	got = scopeProblems(facts, map[string][]string{dir: {"TestPrivateMutation", "TestSharedMutation", "TestSharedSafe"}}, nil)
	if !strings.Contains(strings.Join(got, "\n"), "TestSharedSafe is in isolatedTests but no longer needs") {
		t.Errorf("a shared-safe row in the list was not reported: %q", got)
	}
}
