package sharedserver_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
)

// referenceScan is the scan before the word filter and the parallel walk, kept as the oracle of the Matches cells.
func referenceScan(t *testing.T, root string) ([]string, []finding) {
	t.Helper()
	testFiles := map[string][]string{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			switch entry.Name() {
			case ".git", "node_modules", "testdata", "vendor":
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(path, "_test.go") {
			testFiles[filepath.Dir(path)] = append(testFiles[filepath.Dir(path)], path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var optedIn []string
	var findings []finding
	for dir, files := range testFiles {
		sources := map[string]string{}
		opted := false
		for _, file := range files {
			data, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			sources[file] = string(data)
			fileOpts, err := optsIn(sources[file])
			if err != nil {
				t.Fatalf("%s: %v", file, err)
			}
			opted = opted || fileOpts
		}
		if !opted {
			continue
		}
		rel, _ := filepath.Rel(root, dir)
		optedIn = append(optedIn, filepath.ToSlash(rel))
		for file, source := range sources {
			relFile, _ := filepath.Rel(root, file)
			lines := strings.Split(source, "\n")
			regions := topLevelFuncs(lines)
			infos := lexLines(lines)
			isolated := map[int]bool{}
			for number, line := range lines {
				if regions[number] >= 0 && isolatedCall.MatchString(line) {
					isolated[regions[number]] = true
				}
			}
			for number, line := range lines {
				if strings.HasPrefix(strings.TrimSpace(line), "//") || (regions[number] >= 0 && isolated[regions[number]]) {
					continue
				}
				joined, end := concatenation(infos, number)
				for _, statement := range serverWide {
					// A joined match counts once, at the first line, unless one line of the concatenation matches alone.
					if matches(statement.pattern, line) || (joined != "" && matches(statement.pattern, joined) &&
						!anyMatches(statement.pattern, lines[number:end+1])) {
						findings = append(findings, finding{filepath.ToSlash(relFile), number + 1, statement.name})
					}
				}
			}
		}
	}
	sort.Strings(optedIn)
	sort.Slice(findings, func(i, j int) bool {
		if findings[i].file != findings[j].file {
			return findings[i].file < findings[j].file
		}
		return findings[i].line < findings[j].line
	})
	return optedIn, findings
}

// sortedFindings orders findings by file, line and kind; the reference scan
// leaves the kinds of one line in map order.
func sortedFindings(findings []finding) []finding {
	sorted := slices.Clone(findings)
	sort.Slice(sorted, func(i, j int) bool {
		a, b := sorted[i], sorted[j]
		if a.file != b.file {
			return a.file < b.file
		}
		if a.line != b.line {
			return a.line < b.line
		}
		return a.kind < b.kind
	})
	return sorted
}

// requireReferenceResult fails t unless scan and referenceScan return the same
// result under root, and returns the reference findings.
func requireReferenceResult(t *testing.T, root string) []finding {
	t.Helper()
	optedIn, findings := scan(t, root)
	wantOptedIn, wantFindings := referenceScan(t, root)
	if !slices.Equal(optedIn, wantOptedIn) {
		t.Errorf("opted-in packages = %v, reference scan %v", optedIn, wantOptedIn)
	}
	got, want := map[finding]int{}, map[finding]int{}
	for _, f := range findings {
		got[f]++
	}
	for _, f := range wantFindings {
		want[f]++
	}
	for _, f := range slices.Compact(sortedFindings(slices.Concat(findings, wantFindings))) {
		if got[f] != want[f] {
			t.Errorf("%s:%d %s: scan finds it %d time(s), the reference scan %d", f.file, f.line, f.kind, got[f], want[f])
		}
	}
	return wantFindings
}

func TestScanMatchesTheReferenceOnPlantedLines(t *testing.T) {
	if len(serverWide) > 64 {
		t.Fatalf("%d serverWide patterns; matchSet keeps one bit per pattern in a uint64", len(serverWide))
	}
	// planted[i] matches serverWide[i].
	planted := []string{
		`exec("ALTER SYSTEM SET work_mem = '7MB'")`,
		`exec("SELECT pg_reload_conf()")`,
		`exec("CREATE TABLESPACE ts LOCATION '/tmp'")`,
		`exec("ALTER QUOTA planted_quota FOR INTERVAL 1 hour MAX queries = 2")`,
		`exec("ALTER ROLE app_writer SET search_path = x")`,
		`exec("DROP ROLE worker_test")`,
		`exec("DROP TABLE IF EXISTS worker_test.events")`,
		`exec("CREATE WORKLOAD planted_workload")`,
		`exec("CREATE SUBSCRIPTION planted_sub CONNECTION 'host=x' PUBLICATION p")`,
		`exec("SELECT pg_replication_origin_create('planted_origin')")`,
		`exec("SECURITY LABEL ON ROLE worker_test IS 'x'")`,
		`exec("SELECT pg_cancel_backend(123)")`,
		`exec("SELECT pg_stat_reset_shared('bgwriter')")`,
		`exec("SELECT pg_switch_wal()")`,
		`exec("CHECKPOINT")`,
		`exec("CREATE ROLE venue_writer LOGIN")`,
		`exec("CREATE NAMED COLLECTION planted_nc AS host = 'h'")`,
		`exec("CREATE FUNCTION planted_udf AS (x) -> x + 1")`,
		`exec("GRANT pg_monitor TO worker_test")`,
		`exec("REVOKE pg_monitor FROM worker_test")`,
		`exec("CREATE EXTENSION citext SCHEMA ext_schema")`,
		`exec("SYSTEM DROP DNS CACHE")`,
		`exec("SYSTEM STOP MERGES")`,
		`exec("KILL QUERY WHERE 1")`,
		`exec("CREATE DATABASE planted_db")`,
		`exec("CREATE TABLE default.planted (id UInt8) ENGINE = Memory")`,
		`exec("SELECT pg_create_physical_replication_slot('planted_slot')")`,
		`exec("PREPARE TRANSACTION 'planted'")`,
		`exec("GRANT SET ON PARAMETER work_mem TO PUBLIC")`,
		`exec("COMMENT ON ROLE worker_test IS 'planted'")`,
		`instance.Container.Stop(ctx, nil)`,
	}
	if len(planted) != len(serverWide) {
		t.Fatalf("%d planted lines for %d serverWide patterns", len(planted), len(serverWide))
	}
	lines := slices.Clone(planted)
	// The same statements split after their first word, as a two-line concatenation.
	for _, line := range planted {
		if open := strings.Index(line, `"`); open >= 0 && strings.Contains(line[open:], " ") {
			cut := open + strings.Index(line[open:], " ") + 1
			lines = append(lines, line[:cut]+"\" +", "\t\""+line[cut:])
		}
	}
	// (?i) folds ſ to s and K (Kelvin) to k, so the reference flags these two lines.
	folded := map[int]string{len(lines) + 3: "ALTER SYSTEM", len(lines) + 4: "action on another session"}
	lines = append(lines,
		"exec(\"ALTER \u017fYSTEM SET work_mem = '7MB'\")",
		"exec(\"SELECT pg_cancel_bac\u212aend(123)\")",
		"exec(`DROP", "ROLE worker_test`)",
		`exec("DROP " + "ROLE worker_test")`,
		`exec("CREATE DATABASE IF NOT EXISTS " + database)`,
		`exec("SYSTEM STOP MERGES " + table)`,
		`exec("SELECT 'DROP ROLE'")`,
		`t.Log("waiting for the next CHECKPOINT of the pool")`,
		`// CREATE ROLE in a comment`,
	)
	root := t.TempDir()
	write := func(rel, body string) {
		t.Helper()
		path := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	inFunc := func(name string, lines []string) string {
		return "func " + name + "(t *testing.T) {\n" + strings.Join(lines, "\n") + "\n}\n"
	}
	write("internal/opted/main_test.go", sharedTestMain)
	write("internal/opted/planted_test.go", "package opted\n"+inFunc("TestPlanted", lines))
	write("internal/opted/isolated_test.go", "package opted\n"+
		inFunc("TestIsolated", append([]string{"instance, _ := containers.StartClickHouseIsolated(ctx)"}, lines...))+
		inFunc("plantHelper", lines))
	write("internal/notopted/planted_test.go", "package notopted\n"+inFunc("TestPlanted", lines))

	flagged := map[finding]bool{}
	for _, f := range requireReferenceResult(t, filepath.Join(root, "internal")) {
		flagged[f] = true
	}
	for index, statement := range serverWide {
		if !flagged[finding{"opted/planted_test.go", index + 3, statement.name}] {
			t.Errorf("the reference scan does not flag planted line %d as %s: %s", index+3, statement.name, planted[index])
		}
	}
	for line, kind := range folded {
		if !flagged[finding{"opted/planted_test.go", line, kind}] {
			t.Errorf("the reference scan does not flag planted line %d as %s", line, kind)
		}
	}
}
