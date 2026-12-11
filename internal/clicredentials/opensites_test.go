package clicredentials

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const clickhousePackage = "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"

// classifiedOpenSites is the closed list of the places that open a ClickHouse
// connection (a call to the storage package's Open or OpenWith), keyed by file relative to
// internal/ or cmd/, with the number of calls and why what the place prints is
// safe. A verb's family is proved by TestNoVerbPrintsTheClickHouseLoginOrPassword
// (verbs_integration_test.go) or, for `dho sync`, by synccli's
// TestSyncTargetPrintsNeitherClickHouseLoginNorPassword. A new open site fails
// here until it is classified.
var classifiedOpenSites = map[string]struct {
	calls int
	why   string
}{
	"aicli/aicli.go":                              {1, "verb `dho ai allowlist`: every text through secrets.Boundary (verbs_integration_test.go)"},
	"chmigrate/command.go":                        {2, "verbs `dho migrate clickhouse upgrade|status|repair`: through secrets.Boundary (verbs_integration_test.go)"},
	"fixturescli/generate.go":                     {1, "verb `dho fixtures generate`: through secrets.Boundary (verbs_integration_test.go)"},
	"fixturescli/product_telemetry.go":            {1, "verb `dho fixtures product-telemetry`: through secrets.Boundary (verbs_integration_test.go)"},
	"fixturescli/synthetic.go":                    {1, "verb `dho fixtures load-synthetic`: through secrets.Boundary (verbs_integration_test.go)"},
	"metricscli/validateflags.go":                 {1, "verb `dho metrics validate-flags`: through secrets.Boundary (verbs_integration_test.go)"},
	"auth/usersbackfill/repoidentity_command.go":  {1, "verb `dho auth repo-identities-sync`: through secrets.Boundary (verbs_integration_test.go)"},
	"operationalbackfill/command.go":              {1, "verb `dho backfill operational`: through secrets.Boundary (verbs_integration_test.go)"},
	"synccli/synccli.go":                          {1, "verb `dho sync teams` (Atlassian): the store open (shared with the catalog providers) returns the raw cause (Config.RawCause); the Atlassian redact() and the catalog redact() both join the driver-resolved login and password and the process logger wrapped for the run (synccli TestSyncTeamsLogsNeitherClickHouseLoginNorPassword)"},
	"synccli/inline.go":                           {1, "verbs `dho sync <target>`: the store open returns the raw cause (Config.RawCause) and runTarget redacts the original text once with the sink, the database and the driver-resolved login and password (synccli credential_redaction_test.go)"},
	"workersctl/verbs_metrics_daily.go":           {1, "verb `dho workers metrics finalize-redrive` (run marker): prints a constant message or a fixed error code, never the error text"},
	"workersctl/verbs_providersync.go":            {3, "verbs `dho workers ...` (providersync cleanup, compact-ownership-intervals, drain-removed-dependencies): print a constant message or a fixed error code, never the error text"},
	"workersctl/testops_slot_recompute.go":        {1, "verb `dho workers metrics testops-slot-recompute`: prints a fixed error code (operator_backend_unavailable, operator_request_failed), never the error text"},
	"apiservice/admin/orgdeletion_clickhouse.go":  {1, "org deletion preflight: the API route and the go-api start line log a fixed reason (the route also the error with the DSN and its password removed, redactClickHouse) through the service's redacting logger; verb `dho admin orgs delete` prints a constant refusal and logs the redacted error through logging.NewJSON (verbs_integration_test.go)"},
	"apiservice/deps.go":                          {1, "daemon (api): the error is logged at startup; the open redacts its own error (storage/clickhouse factory)"},
	"queryapi/server/investment_explain_route.go": {1, "daemon (query-api): logged at runtime; the open redacts its own error"},
	"queryapi/server/workunit_explain_route.go":   {1, "daemon (query-api): logged at runtime; the open redacts its own error"},
	"streamrunnerservice/dependencies.go":         {1, "daemon (stream runner): logged at startup; the open redacts its own error"},
	"workerservice/dependencies.go":               {1, "daemon (worker): the ClickHouse schema gate logs only a fixed class on an open failure, never the error text"},
	"workerservice/daily.go":                      {8, "daemon (worker): logged at startup; the open redacts its own error"},
	"workerservice/provider_sync.go":              {2, "daemon (worker): logged at startup; the open redacts its own error"},
	"workerservice/reports.go":                    {1, "daemon (worker): logged at startup; the open redacts its own error"},
	"workerservice/sync_dispatch.go":              {1, "daemon (worker): logged at startup; the open redacts its own error"},
	"workerservice/workgraph.go":                  {2, "daemon (worker): logged at startup; the open redacts its own error"},
}

// TestEveryClickHouseOpenSiteIsClassified lists every call to the ClickHouse
// storage package's Open or OpenWith in non-test code and requires each place to be on
// classifiedOpenSites with the same number of calls.
func TestEveryClickHouseOpenSiteIsClassified(t *testing.T) {
	module, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]int{}
	rawCause := map[string]int{}
	factoryExempted := 0
	files := 0
	for _, top := range []string{"internal", "cmd"} {
		root := filepath.Join(module, top)
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			relative, _ := filepath.Rel(root, path)
			// The open sites are the places outside the storage package and the test
			// support; Config.RawCause is counted in every non-test file, and in the
			// storage package's factory.go outside OpenWith, whose failure branch
			// is the one place that reads it.
			skipOpens := top == "internal" && (strings.HasPrefix(filepath.ToSlash(relative), "storage/clickhouse/") ||
				strings.HasPrefix(filepath.ToSlash(relative), "testsupport/"))
			isFactory := top == "internal" && filepath.ToSlash(relative) == "storage/clickhouse/factory.go"
			parsed, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
			if err != nil {
				return err
			}
			files++
			var exemptFrom, exemptTo token.Pos
			if isFactory {
				for _, decl := range parsed.Decls {
					if function, ok := decl.(*ast.FuncDecl); ok && function.Recv == nil && function.Name.Name == "OpenWith" {
						exemptFrom, exemptTo = function.Pos(), function.End()
					}
				}
				if exemptTo == 0 {
					t.Fatal("storage/clickhouse/factory.go has no OpenWith: the RawCause exemption has nothing to cover")
				}
			}
			countRawCause := func(node ast.Node) {
				if node.Pos() >= exemptFrom && node.Pos() < exemptTo {
					factoryExempted++
					return
				}
				rawCause[filepath.ToSlash(top+"/"+filepath.ToSlash(relative))]++
			}
			aliases := map[string]bool{}
			for _, spec := range parsed.Imports {
				if value, _ := strconv.Unquote(spec.Path.Value); value == clickhousePackage {
					name := "clickhouse"
					if spec.Name != nil {
						name = spec.Name.Name
					}
					aliases[name] = true
				}
			}
			ast.Inspect(parsed, func(node ast.Node) bool {
				switch typed := node.(type) {
				case *ast.KeyValueExpr:
					if key, ok := typed.Key.(*ast.Ident); ok && key.Name == "RawCause" {
						countRawCause(typed)
					}
				case *ast.SelectorExpr:
					if typed.Sel.Name == "RawCause" {
						countRawCause(typed)
					}
				}
				call, ok := node.(*ast.CallExpr)
				if !ok || skipOpens || len(aliases) == 0 {
					return true
				}
				selector, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || (selector.Sel.Name != "Open" && selector.Sel.Name != "OpenWith") {
					return true
				}
				if pkg, ok := selector.X.(*ast.Ident); ok && aliases[pkg.Name] {
					key := filepath.ToSlash(relative)
					if top == "cmd" {
						key = "cmd/" + key
					}
					found[key]++
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if files < 500 {
		t.Fatalf("the scan read %d files: it measured nothing", files)
	}
	// Config.RawCause hands the driver's unredacted cause to the caller: only the
	// two dho sync openers may ask for it, and each redacts the original text once.
	if want := map[string]int{"internal/synccli/inline.go": 1, "internal/synccli/synccli.go": 1}; !reflect.DeepEqual(rawCause, want) {
		t.Errorf("Config.RawCause is set or read in %v, want exactly %v", rawCause, want)
	}
	if factoryExempted != 1 {
		t.Errorf("OpenWith reads Config.RawCause %d times, want exactly 1 (the failure branch)", factoryExempted)
	}
	var keys []string
	for key := range found {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		entry, ok := classifiedOpenSites[key]
		switch {
		case !ok:
			t.Errorf("%s opens ClickHouse %d time(s) and is not classified: if it prints a database error, add a row to verbs() in verbs_integration_test.go and classify it here", key, found[key])
		case entry.calls != found[key]:
			t.Errorf("%s opens ClickHouse %d time(s), classified %d (%s): classify the new open", key, found[key], entry.calls, entry.why)
		}
	}
	for key := range classifiedOpenSites {
		if found[key] == 0 {
			t.Errorf("%s is classified but no longer opens ClickHouse: remove the row", key)
		}
	}
}
