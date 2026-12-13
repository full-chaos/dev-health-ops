// Package sharedserver_test guards the shared-server test mode
// (containers.RunWithSharedServers): in a package that opts in, a test func
// that changes server-wide state must take a private server with
// containers.StartPostgresIsolated or containers.StartClickHouseIsolated.
// The runtime leak check catches what a test leaves behind; this guard catches
// server-wide changes that are undone before the end but still reach
// neighbouring tests while they run.
package sharedserver_test

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"
)

const (
	optInCall = "containers.RunWithSharedServers("
	ident     = `[A-Za-z_][A-Za-z0-9_]*`
	// name is a literal object name; a keyword there (`IF` of IF NOT EXISTS
	// followed by a built name) is not one, see literalName.
	name = `(?P<name>[A-Za-z_][A-Za-z0-9_]*)`
)

// literalName reports whether a match of pattern on line names a literal
// object: when the pattern captures a name, a keyword in that place means the
// real name is built at run time ("CREATE DATABASE IF NOT EXISTS " + db).
func literalName(pattern *regexp.Regexp, line string) bool {
	index := pattern.SubexpIndex("name")
	if index < 0 {
		return true
	}
	for _, match := range pattern.FindAllStringSubmatch(line, -1) {
		switch strings.ToUpper(match[index]) {
		case "IF", "OR", "NOT":
		default:
			return true
		}
	}
	return false
}

// serverWide lists statements whose effect is not limited to the caller's
// scratch database. A name built at run time (containers.RoleName) is unique
// per call and passes; only a literal name in the source is flagged.
var serverWide = []struct {
	name    string
	words   []string // upper-case literals that every match of pattern contains
	pattern *regexp.Regexp
}{
	{"ALTER SYSTEM", []string{"ALTER", "SYSTEM"}, regexp.MustCompile(`(?i)\bALTER\s+SYSTEM\b`)},
	{"pg_reload_conf", []string{"PG_RELOAD_CONF"}, regexp.MustCompile(`(?i)\bpg_reload_conf\s*\(`)},
	{"CREATE TABLESPACE", []string{"CREATE", "TABLESPACE"}, regexp.MustCompile(`(?i)\bCREATE\s+TABLESPACE\b`)},
	{"ALTER access entity with a literal name", []string{"ALTER"}, regexp.MustCompile(
		`(?i)\bALTER\s+(QUOTA|SETTINGS\s+PROFILE|ROW\s+POLICY|MASKING\s+POLICY|WORKLOAD|RESOURCE)\s+(IF\s+EXISTS\s+)?` + name)},
	{"ALTER ROLE, USER, GROUP or DATABASE, any target", []string{"ALTER"}, regexp.MustCompile(`(?i)\bALTER\s+(ROLE|USER|GROUP|DATABASE)\b`)},
	{"DROP ROLE, USER, GROUP, DATABASE or SCHEMA, any target", []string{"DROP"}, regexp.MustCompile(`(?i)\bDROP\s+(ROLE|USER|GROUP|DATABASE|SCHEMA)\b`)},
	{"DROP TABLE in a shared database", []string{"DROP", "TABLE"}, regexp.MustCompile(
		"(?i)\\bDROP\\s+(TEMPORARY\\s+)?TABLE\\s+(IF\\s+EXISTS\\s+)?[`\"]?(default|worker_test|system|postgres|template0|template1)[`\"]?\\.")},
	{"ClickHouse workload, resource or masking policy", []string{"CREATE"}, regexp.MustCompile(
		`(?i)\bCREATE\s+(OR\s+REPLACE\s+)?(WORKLOAD|RESOURCE|MASKING\s+POLICY)\b`)},
	{"subscription", []string{"CREATE", "SUBSCRIPTION"}, regexp.MustCompile(`(?i)\bCREATE\s+SUBSCRIPTION\b`)},
	{"replication origin", []string{"PG_REPLICATION_ORIGIN_CREATE"}, regexp.MustCompile(`(?i)\bpg_replication_origin_create\b`)},
	{"SECURITY LABEL", []string{"SECURITY", "LABEL"}, regexp.MustCompile(`(?i)\bSECURITY\s+LABEL\b`)},
	{"action on another session", []string{"PG_", "_BACKEND"}, regexp.MustCompile(`(?i)\bpg_(terminate|cancel)_backend\b`)},
	{"cluster-wide statistics reset", []string{"PG_STAT_RESET_"}, regexp.MustCompile(`(?i)\bpg_stat_reset_(shared|slru|replication_slot|subscription_stats)\b`)},
	{"server WAL or log action", []string{"PG_"}, regexp.MustCompile(`(?i)\bpg_(switch_wal|rotate_logfile|create_restore_point)\b`)},
	{"CHECKPOINT", []string{"CHECKPOINT"}, regexp.MustCompile("(?i)[\"`]\\s*CHECKPOINT\\s*;?\\s*[\"`]")},
	{"CREATE access entity with a literal name", []string{"CREATE"}, regexp.MustCompile(
		`(?i)\bCREATE\s+(ROLE|USER|GROUP|QUOTA|SETTINGS\s+PROFILE|ROW\s+POLICY)\s+(IF\s+NOT\s+EXISTS\s+|OR\s+REPLACE\s+)?` + name)},
	{"ClickHouse named collection", []string{"NAMED", "COLLECTION"}, regexp.MustCompile(`(?i)\b(CREATE|ALTER)\s+NAMED\s+COLLECTION\b`)},
	{"ClickHouse SQL user-defined function", []string{"CREATE", "FUNCTION"}, regexp.MustCompile(
		`(?i)\bCREATE\s+(OR\s+REPLACE\s+)?FUNCTION\s+(IF\s+NOT\s+EXISTS\s+)?` + ident + `\s+(ON\s+CLUSTER\s+\S+\s+)?AS\s*\(`)},
	{"GRANT <role> TO with literal names", []string{"GRANT", "TO"}, regexp.MustCompile(
		`(?i)\bGRANT\s+` + ident + `(\s*,\s*` + ident + `)*\s+TO\s`)},
	{"REVOKE <role> FROM with literal names", []string{"REVOKE", "FROM"}, regexp.MustCompile(
		`(?i)\bREVOKE\s+(ADMIN\s+OPTION\s+FOR\s+)?` + ident + `(\s*,\s*` + ident + `)*\s+FROM\s`)},
	{"CREATE EXTENSION with a literal schema", []string{"CREATE", "EXTENSION", "SCHEMA"}, regexp.MustCompile(`(?i)\bCREATE\s+EXTENSION\b.*\bSCHEMA\s+` + ident)},
	{"server SYSTEM command", []string{"SYSTEM"}, regexp.MustCompile(`(?i)\bSYSTEM\s+(DROP|RELOAD|SHUTDOWN|KILL)\b`)},
	{"SYSTEM STOP/START without a table", []string{"SYSTEM"}, regexp.MustCompile(
		"\\bSYSTEM\\s+(STOP|START)\\s+(TTL MERGES|MERGES|MOVES|FETCHES|REPLICATED SENDS|DISTRIBUTED SENDS|" +
			"REPLICATION QUEUES|LISTEN)\\s*[\"`]\\s*($|[,);])")},
	{"KILL QUERY", []string{"KILL", "QUERY"}, regexp.MustCompile(`(?i)\bKILL\s+QUERY\b`)},
	{"CREATE DATABASE with a literal name", []string{"CREATE", "DATABASE"}, regexp.MustCompile(
		`(?i)\bCREATE\s+DATABASE\s+(IF\s+NOT\s+EXISTS\s+)?` + name)},
	{"object in a shared database (default, worker_test)", []string{"CREATE"}, regexp.MustCompile(
		`(?i)\bCREATE\s+(OR\s+REPLACE\s+)?(TEMPORARY\s+)?(TABLE|VIEW|MATERIALIZED\s+VIEW|DICTIONARY)\s+(IF\s+NOT\s+EXISTS\s+)?` +
			"[`\"]?(default|worker_test)[`\"]?\\.")},
	{"replication slot", []string{"PG_CREATE_", "_REPLICATION_SLOT"}, regexp.MustCompile(`(?i)\bpg_create_(physical|logical)_replication_slot\b`)},
	{"PREPARE TRANSACTION", []string{"PREPARE", "TRANSACTION"}, regexp.MustCompile(`(?i)\bPREPARE\s+TRANSACTION\b`)},
	{"GRANT/REVOKE ON PARAMETER", []string{"PARAMETER"}, regexp.MustCompile(`(?i)\b(GRANT|REVOKE)\b.*\bON\s+PARAMETER\b`)},
	{"COMMENT ON a cluster object", []string{"COMMENT"}, regexp.MustCompile(`(?i)\bCOMMENT\s+ON\s+(ROLE|DATABASE|TABLESPACE)\b`)},
	{"Instance.Container access", []string{".CONTAINER."}, regexp.MustCompile(`\.Container\.`)},
}

var isolatedCall = regexp.MustCompile(`\bcontainers\.Start(Postgres|ClickHouse)Isolated\(`)

type finding struct {
	file string
	line int
	kind string
}

// scan returns the opted-in package directories under root and every
// server-wide statement in a test file of one of them that takes no private server.
func scan(t *testing.T, root string) ([]string, []finding) {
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
	dirs := make([]string, 0, len(testFiles))
	for dir := range testFiles {
		dirs = append(dirs, dir)
	}
	sort.Strings(dirs)
	type dirResult struct {
		opted    bool
		findings []finding
		err      error
	}
	results := make([]dirResult, len(dirs))
	next := make(chan int)
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for i := range next {
				r := &results[i]
				r.opted, r.findings, r.err = scanDir(root, testFiles[dirs[i]])
			}
		})
	}
	for i := range dirs {
		next <- i
	}
	close(next)
	wg.Wait()
	var optedIn []string
	var findings []finding
	for i, dir := range dirs {
		if results[i].err != nil {
			t.Fatal(results[i].err)
		}
		if results[i].opted {
			rel, _ := filepath.Rel(root, dir)
			optedIn = append(optedIn, filepath.ToSlash(rel))
			findings = append(findings, results[i].findings...)
		}
	}
	sort.Strings(optedIn)
	sort.SliceStable(findings, func(i, j int) bool {
		if findings[i].file != findings[j].file {
			return findings[i].file < findings[j].file
		}
		return findings[i].line < findings[j].line
	})
	return optedIn, findings
}

// scanDir reports whether one directory's test files opt in and, if so, their findings.
func scanDir(root string, files []string) (bool, []finding, error) {
	sources := make([]string, len(files))
	opted := false
	for i, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			return false, nil, err
		}
		sources[i] = string(data)
		fileOpts, err := optsIn(sources[i])
		if err != nil {
			return false, nil, fmt.Errorf("%s: %v", file, err)
		}
		opted = opted || fileOpts
	}
	if !opted {
		return false, nil, nil
	}
	var findings []finding
	for i, file := range files {
		relFile, _ := filepath.Rel(root, file)
		findings = append(findings, scanFile(filepath.ToSlash(relFile), sources[i])...)
	}
	return true, findings, nil
}

func scanFile(relFile, source string) []finding {
	lines := strings.Split(source, "\n")
	regions := topLevelFuncs(lines)
	infos := lexLines(lines)
	isolated := map[int]bool{}
	for number, line := range lines {
		if regions[number] >= 0 && strings.Contains(line, "Isolated(") && isolatedCall.MatchString(line) {
			isolated[regions[number]] = true
		}
	}
	lineSets := make([]uint64, len(lines))
	lineDone := make([]bool, len(lines))
	lineSet := func(number int) uint64 {
		if !lineDone[number] {
			lineSets[number], lineDone[number] = matchSet(lines[number]), true
		}
		return lineSets[number]
	}
	var findings []finding
	for number, line := range lines {
		if strings.HasPrefix(strings.TrimSpace(line), "//") || (regions[number] >= 0 && isolated[regions[number]]) {
			continue
		}
		own := lineSet(number)
		// A joined match counts once, at the first line, unless one line of the concatenation matches alone.
		var joinedOnly uint64
		// A line that ends no "+", opens no raw string and holds no "+" joins nothing (see concatenation).
		if info := infos[number]; info.continues() || info.startsInRaw || strings.Contains(info.code, "+") {
			if joined, end := concatenation(infos, number); joined != "" {
				if joinedOnly = matchSet(joined); joinedOnly != 0 {
					for next := number; next <= end; next++ {
						joinedOnly &^= lineSet(next)
					}
				}
			}
		}
		for index, statement := range serverWide {
			if (own|joinedOnly)&(1<<index) != 0 {
				findings = append(findings, finding{relFile, number + 1, statement.name})
			}
		}
	}
	return findings
}

// matchSet sets bit i when serverWide[i] matches text; (?i) folds ſ and K, so only ASCII text skips by words.
func matchSet(text string) uint64 {
	ascii := true
	for i := 0; i < len(text) && ascii; i++ {
		ascii = text[i] < utf8.RuneSelf
	}
	upper := ""
	if ascii {
		upper = strings.ToUpper(text)
	}
	data := ""
	cleaned := false
	var set uint64
	for index, statement := range serverWide {
		if ascii && !containsAll(upper, statement.words) {
			continue
		}
		if !cleaned {
			data, cleaned = sqlData.ReplaceAllString(text, "''"), true
		}
		if statement.pattern.MatchString(data) && literalName(statement.pattern, data) {
			set |= 1 << index
		}
	}
	return set
}

func matches(pattern *regexp.Regexp, text string) bool {
	text = sqlData.ReplaceAllString(text, "''")
	return pattern.MatchString(text) && literalName(pattern, text)
}

func anyMatches(pattern *regexp.Regexp, lines []string) bool {
	for _, line := range lines {
		if matches(pattern, line) {
			return true
		}
	}
	return false
}

func containsAll(text string, words []string) bool {
	for _, word := range words {
		if !strings.Contains(text, word) {
			return false
		}
	}
	return true
}

// literalBoundary is the end of one string literal, "+", and the start of the next.
var literalBoundary = regexp.MustCompile("[\"`]\\s*\\+\\s*[\"`]")

// sqlData is a single-quoted SQL literal; its content is data, not a statement.
var sqlData = regexp.MustCompile(`'[^']*'`)

// lineInfo is one source line read as Go code: code is the line without a
// trailing // comment, startsInRaw and endsInRaw tell whether a raw string is
// open at the line's start and end, and plus whether the code ends in "+".
type lineInfo struct {
	code        string
	startsInRaw bool
	endsInRaw   bool
	plus        bool
}

func (l lineInfo) continues() bool { return l.plus || l.endsInRaw }

func lexLines(lines []string) []lineInfo {
	infos := make([]lineInfo, len(lines))
	inRaw := false
	for number, line := range lines {
		info := lineInfo{startsInRaw: inRaw}
		var code strings.Builder
	comment:
		for i := 0; i < len(line); i++ {
			c := line[i]
			switch {
			case inRaw:
				code.WriteByte(c)
				inRaw = c != '`'
			case c == '`':
				code.WriteByte(c)
				inRaw = true
			case c == '"' || c == '\'':
				code.WriteByte(c)
				for i++; i < len(line); i++ {
					code.WriteByte(line[i])
					if line[i] == '\\' && i+1 < len(line) {
						i++
						code.WriteByte(line[i])
					} else if line[i] == c {
						break
					}
				}
			case c == '/' && i+1 < len(line) && line[i+1] == '/':
				break comment
			default:
				code.WriteByte(c)
			}
		}
		info.code = code.String()
		info.endsInRaw = inRaw
		info.plus = !inRaw && strings.HasSuffix(strings.TrimSpace(info.code), "+")
		infos[number] = info
	}
	return infos
}

// concatenation returns the text of the concatenation that starts on
// lines[start] (the line and each next line after a trailing "+", or while a
// raw string stays open) with every boundary between two adjacent string
// literals removed, and the index of its last line. The text is "" when
// lines[start] continues the line before it or the concatenation joins no two
// literals and spans no raw string.
func concatenation(infos []lineInfo, start int) (string, int) {
	if start > 0 && infos[start-1].continues() {
		return "", start
	}
	end := start
	for end+1 < len(infos) && infos[end].continues() {
		end++
	}
	parts := make([]string, 0, end-start+1)
	rawSpan := false
	for _, info := range infos[start : end+1] {
		parts = append(parts, strings.TrimSpace(info.code))
		rawSpan = rawSpan || info.startsInRaw
	}
	text := strings.Join(parts, " ")
	joined := literalBoundary.ReplaceAllString(text, "")
	if joined == text && !rawSpan {
		return "", start
	}
	return joined, end
}

// topLevelFuncs maps each line to the line index of the top-level func it is
// in, or -1 outside every func. The Isolated exemption holds per func: a
// server-wide statement passes only in a func that takes a private server.
func topLevelFuncs(lines []string) []int {
	regions := make([]int, len(lines))
	current := -1
	for number, line := range lines {
		if strings.HasPrefix(line, "func ") {
			current = number
		}
		regions[number] = current
		// "}" alone closes a gofmt'd top-level func; a one-line func closes on its own line.
		if line == "}" || (strings.HasPrefix(line, "func ") && strings.HasSuffix(strings.TrimSpace(line), "}")) {
			current = -1
		}
	}
	return regions
}

func TestSharedServerPackagesIsolateServerWideStatements(t *testing.T) {
	optedIn, findings := repoScan(t)
	// This package's own fixtures name the opt-in call and every planted
	// statement in string literals; it is not a package that runs on a shared server.
	const self = "cigates/sharedserver"
	kept := optedIn[:0]
	for _, dir := range optedIn {
		if dir != self {
			kept = append(kept, dir)
		}
	}
	if len(kept) == 0 {
		t.Fatal("no package calls " + optInCall + "; the guard would pass on nothing")
	}
	for _, f := range findings {
		if strings.HasPrefix(f.file, self+"/") {
			continue
		}
		t.Errorf("internal/%s:%d: %s in a package that runs on a shared server (containers.RunWithSharedServers): "+
			"use containers.StartPostgresIsolated / StartClickHouseIsolated in this func, or build the name per call "+
			"(containers.RoleName)", f.file, f.line, f.kind)
	}
}

func TestGuardFlagsPlantedServerWideStatements(t *testing.T) {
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
	planted := []string{
		`exec("ALTER SYSTEM SET work_mem = '7MB'")`,
		`exec("SELECT pg_reload_conf()")`,
		`exec("CREATE TABLESPACE ts LOCATION '/tmp'")`,
		`exec("ALTER ROLE app_writer SET search_path = x")`,
		`exec("CREATE ROLE venue_writer LOGIN")`,
		`exec("CREATE USER IF NOT EXISTS ch_reader")`,
		`exec("CREATE SETTINGS PROFILE tight")`,
		`exec("GRANT pg_monitor TO worker_test")`,
		`exec("GRANT reader, writer TO app")`,
		`exec("REVOKE pg_monitor FROM worker_test")`,
		`exec("CREATE EXTENSION citext SCHEMA ext_schema")`,
		`exec("SYSTEM DROP DNS CACHE")`,
		"exec(`SYSTEM STOP MERGES`)",
		`exec("KILL QUERY WHERE 1")`,
		`instance.Container.Stop(ctx, nil)`,
		`exec("CREATE NAMED COLLECTION planted_nc AS host = 'h'")`,
		`exec("ALTER NAMED COLLECTION planted_nc SET port = 1")`,
		`exec("CREATE FUNCTION planted_udf AS (x) -> x + 1")`,
		`exec("CREATE OR REPLACE FUNCTION planted_udf AS (x) -> x * 2")`,
		`exec("CREATE USER OR REPLACE ch_reader")`,
		`exec("CREATE QUOTA planted_quota FOR INTERVAL 1 hour MAX queries = 1")`,
		`exec("CREATE ROW POLICY planted_policy ON t USING 1 TO ALL")`,
		`exec("CREATE DATABASE planted_db")`,
		`exec("ALTER DATABASE worker_test SET work_mem = '7MB'")`,
		"exec(\"CREATE TABLE default.planted (id UInt8) ENGINE = Memory\")",
		"exec(\"CREATE TABLE IF NOT EXISTS `worker_test`.planted (id int)\")",
		`exec("SELECT pg_create_physical_replication_slot('planted_slot')")`,
		`exec("PREPARE TRANSACTION 'planted'")`,
		`exec("GRANT SET ON PARAMETER work_mem TO PUBLIC")`,
		`exec("COMMENT ON ROLE worker_test IS 'planted'")`,
		`exec("CREATE SUBSCRIPTION planted_sub CONNECTION 'host=x' PUBLICATION p WITH (connect = false)")`,
		`exec("SELECT pg_replication_origin_create('planted_origin')")`,
		`exec("SECURITY LABEL ON ROLE worker_test IS 'x'")`,
		`exec("SELECT pg_terminate_backend(pid) FROM pg_stat_activity")`,
		`exec("SELECT pg_cancel_backend(123)")`,
		`exec("SELECT pg_stat_reset_shared('bgwriter')")`,
		`exec("SELECT pg_stat_reset_slru()")`,
		`exec("SELECT pg_switch_wal()")`,
		`exec("CHECKPOINT")`,
		`exec("CREATE WORKLOAD planted_workload")`,
		`exec("CREATE RESOURCE planted_resource (WRITE DISK default)")`,
		`exec("CREATE MASKING POLICY planted_mp ON t UPDATE c = 0 TO ALL")`,
		`exec("ALTER QUOTA planted_quota FOR INTERVAL 1 hour MAX queries = 2")`,
	}
	allowed := []string{
		`exec("CREATE ROLE " + role + " LOGIN")`,
		`exec("GRANT " + role + " TO " + other)`,
		`exec("GRANT SELECT ON ALL TABLES IN SCHEMA public TO " + role)`,
		`exec("SYSTEM STOP MERGES " + table)`,
		`exec("SYSTEM STOP MERGES teams")`,
		`exec("SYSTEM FLUSH LOGS")`,
		`exec("CREATE OR REPLACE FUNCTION touch() RETURNS trigger AS $$ BEGIN RETURN NEW; END $$ LANGUAGE plpgsql")`,
		`exec("CREATE FUNCTION f (a int) RETURNS int AS 'select a' LANGUAGE sql")`,
		`exec(fmt.Sprintf("CREATE DATABASE %q TEMPLATE %q", goDB, sourceDB))`,
		`exec("CREATE DATABASE IF NOT EXISTS " + database)`,
		`exec("CREATE USER IF NOT EXISTS " + user + " IDENTIFIED BY 'x'")`,
		`exec("CREATE TABLE only_here (id int)")`,
		`exec("CREATE TABLE default_values (id int)")`,
		`exec("SELECT count() FROM default.events")`,
		`exec("SELECT pg_stat_reset()")`,
		`t.Log("waiting for the next CHECKPOINT of the pool")`,
		`exec("CREATE TABLE workload_runs (id int)")`,
		`// CREATE ROLE is cluster-scoped; ALTER SYSTEM too`,
	}
	inFunc := func(name string, lines []string) string {
		return "func " + name + "(t *testing.T) {\n" + strings.Join(lines, "\n") + "\n}\n"
	}
	write("internal/opted/main_test.go", sharedTestMain)
	write("internal/opted/planted_test.go", "package opted\n"+inFunc("TestPlanted", planted))
	write("internal/opted/allowed_test.go", "package opted\n"+inFunc("TestAllowed", allowed))
	// One file, three funcs: the Isolated call covers its own func only, so the
	// unisolated test's statement and the helper it calls are both flagged.
	write("internal/opted/mixed_test.go", "package opted\n"+
		inFunc("TestIsolated", append([]string{"instance, _ := containers.StartPostgresIsolated(ctx)"}, planted...))+
		inFunc("TestShared", []string{`exec("ALTER SYSTEM SET work_mem = '7MB'")`, "plantSetting(t)"})+
		inFunc("plantSetting", []string{`exec("ALTER SYSTEM SET work_mem = '8MB'")`}))
	write("internal/notopted/planted_test.go", "package notopted\n"+inFunc("TestPlanted", planted))

	optedIn, findings := scan(t, filepath.Join(root, "internal"))

	if strings.Join(optedIn, ",") != "opted" {
		t.Errorf("opted-in packages = %v, want [opted]", optedIn)
	}
	flagged := map[int]bool{}
	// mixed_test.go: package line, TestIsolated (header, Isolated call,
	// planted lines, "}"), TestShared (header, statement, helper call, "}"),
	// plantSetting (header, statement).
	mixedSharedLine := 1 + 1 + 1 + len(planted) + 1 + 1 + 1
	mixedHelperLine := mixedSharedLine + 2 + 1 + 1
	mixed := map[int]bool{}
	for _, f := range findings {
		switch {
		case f.file == "opted/planted_test.go":
			flagged[f.line] = true
		case f.file == "opted/mixed_test.go" && (f.line == mixedSharedLine || f.line == mixedHelperLine):
			mixed[f.line] = true
		default:
			t.Errorf("unexpected finding %s:%d %s", f.file, f.line, f.kind)
		}
	}
	for index, line := range planted {
		if !flagged[index+3] {
			t.Errorf("planted line not flagged: %s", line)
		}
	}
	if !mixed[mixedSharedLine] {
		t.Errorf("an unisolated ALTER SYSTEM in a file whose other test takes an Isolated server was not flagged (want mixed_test.go:%d)", mixedSharedLine)
	}
	if !mixed[mixedHelperLine] {
		t.Errorf("an ALTER SYSTEM in a helper of the same file, called from the unisolated test, was not flagged (want mixed_test.go:%d)", mixedHelperLine)
	}
}

// scanFixture writes one opted-in package whose single test func holds lines,
// and returns the line numbers the guard flagged in it.
func scanFixture(t *testing.T, lines []string) map[int]bool {
	t.Helper()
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
	write("internal/opted/main_test.go", sharedTestMain)
	write("internal/opted/fixture_test.go", "package opted\nfunc TestFixture(t *testing.T) {\n"+strings.Join(lines, "\n")+"\n}\n")
	_, findings := scan(t, filepath.Join(root, "internal"))
	flagged := map[int]bool{}
	for _, f := range findings {
		if f.file != "opted/fixture_test.go" {
			t.Errorf("unexpected finding %s:%d %s", f.file, f.line, f.kind)
			continue
		}
		flagged[f.line-3] = true
	}
	return flagged
}

// TestGuardFlagsAnAlterBuiltFromAConcatenation: an ALTER whose target is built
// at run time still changes a role or database every other test shares, so the
// keyword in any string literal is enough.
func TestGuardFlagsAnAlterBuiltFromAConcatenation(t *testing.T) {
	statements := []string{
		`exec("ALTER ROLE " + target + " NOLOGIN")`,
		`exec(fmt.Sprintf("ALTER ROLE %s NOLOGIN", target))`,
		`exec("ALTER ROLE IF EXISTS " + target + " NOLOGIN")`,
		`exec("ALTER DATABASE " + target + " SET work_mem = '7MB'")`,
		`exec("ALTER SYSTEM " + setting)`,
		`exec("ALTER USER " + target + " NOLOGIN")`,
		`exec("ALTER USER worker_test NOLOGIN")`,
		`exec("ALTER GROUP " + target + " ADD USER u")`,
		`exec("ALTER GROUP IF EXISTS g ADD USER u")`,
	}
	flagged := scanFixture(t, statements)
	for index, statement := range statements {
		if !flagged[index] {
			t.Errorf("not flagged: %s", statement)
		}
	}
}

// TestGuardFlagsDropsOfServerWideObjects: DROP ROLE, DROP DATABASE and DROP
// SCHEMA at any name, and DROP TABLE in a database the test does not own.
func TestGuardFlagsDropsOfServerWideObjects(t *testing.T) {
	flaggedStatements := []string{
		`exec("DROP ROLE worker_test")`,
		`exec("DROP USER worker_test")`,
		`exec("DROP USER IF EXISTS " + user)`,
		`exec("DROP GROUP g")`,
		`exec("DROP GROUP IF EXISTS " + group)`,
		`exec("CREATE GROUP planted_group")`,
		`exec("DROP ROLE IF EXISTS " + role)`,
		`exec("DROP DATABASE " + database)`,
		`exec("DROP DATABASE IF EXISTS worker_test")`,
		`exec("DROP SCHEMA public CASCADE")`,
		`exec("DROP SCHEMA IF EXISTS " + schema)`,
		`exec("DROP TABLE default.events")`,
		`exec("DROP TABLE IF EXISTS worker_test.events")`,
		"exec(\"DROP TABLE IF EXISTS `default`.events\")",
	}
	allowedStatements := []string{
		`exec("DROP TABLE events")`,
		`exec("CREATE GROUP " + group)`,
		`exec("DROP TABLE IF EXISTS " + table)`,
		`exec("DROP TABLE IF EXISTS public.events")`,
		`exec("DROP INDEX events_idx")`,
		`exec("DROP VIEW default_view")`,
		`exec("SELECT 1 FROM drop_rolemap")`,
		`// DROP ROLE and DROP DATABASE are cluster-scoped`,
	}
	statements := append(append([]string{}, flaggedStatements...), allowedStatements...)
	flagged := scanFixture(t, statements)
	for index, statement := range statements {
		if want := index < len(flaggedStatements); flagged[index] != want {
			t.Errorf("flagged = %v for %s, want %v", flagged[index], statement, want)
		}
	}
}

// TestGuardFlagsAStatementSplitAcrossLiterals: adjacent literals of one
// concatenation are one statement, also when the concatenation spans lines.
func TestGuardFlagsAStatementSplitAcrossLiterals(t *testing.T) {
	statements := []string{
		`exec("DROP " + "ROLE worker_test")`,
		`exec("ALTER " + "SYSTEM SET work_mem = '7MB'")`,
		`exec("DROP " + "DATABASE " + database)`,
		"exec(`DROP ` + \"SCHEMA public CASCADE\")",
		`exec("CREATE " + "ROLE venue_writer LOGIN")`,
		`exec("ALTER" + " ROLE " + target + " NOLOGIN")`,
		`exec("DROP " +`,
		`	"ROLE worker_test")`,
		`exec("SELECT 1; " +`,
		`	"ALTER " +`,
		`	"SYSTEM SET work_mem = '7MB'")`,
		`exec("CREATE " + "ROLE " + role + " LOGIN")`,
		`exec("DROP " + table)`,
		`exec("SELECT 1 " + "FROM drop_rolemap")`,
		`exec("DROP" + "ROLE x")`,
		`query := "SELECT count() " +`,
		`	"FROM default.events"`,
		`exec("CREATE " +`,
		`	"ROLE " + role)`,
		`exec("DROP " + // the next literal names the object`,
		`	"ROLE worker_test")`,
		"exec(`DROP",
		"	` + \"ROLE worker_test\")",
		"exec(`DROP",
		"ROLE worker_test`)",
		`exec("SELECT 'DROP " + "ROLE'")`,
		`exec("SELECT 'DROP ROLE'")`,
		`exec("SELECT " + // a comment that ends in a plus +`,
		`	"1")`,
	}
	want := map[int]bool{0: true, 1: true, 2: true, 3: true, 4: true, 5: true, 6: true, 8: true, 19: true, 21: true, 23: true}
	flagged := scanFixture(t, statements)
	for index, statement := range statements {
		if flagged[index] != want[index] {
			t.Errorf("flagged = %v for line %d %s, want %v", flagged[index], index, statement, want[index])
		}
	}
}

// TestGuardLetsAnIsolatedFuncDropAndAlter: the private-server exemption
// covers the new statements like every other.
func TestGuardLetsAnIsolatedFuncDropAndAlter(t *testing.T) {
	flagged := scanFixture(t, []string{
		`instance, _ := containers.StartPostgresIsolated(ctx)`,
		`exec("ALTER ROLE " + target + " NOLOGIN")`,
		`exec("DROP ROLE " + target)`,
		`exec("DROP DATABASE " + target)`,
	})
	if len(flagged) != 0 {
		t.Errorf("an Isolated func was flagged: %v", flagged)
	}
}
