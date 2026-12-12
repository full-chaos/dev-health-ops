package syncadmin

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const (
	storedTargetReadKind  = "reads sync_configurations.sync_targets"
	incidentGateCallKind  = "calls the canonical-incident gate"
	storedTargetWriteKind = "writes sync_configurations.sync_targets"
)

// The stored sync_configurations.sync_targets list holds the targets requests
// asked for (CHAOS-8816): every reader runs the canonical-incident gate on
// the list as it is stored, so every writer must store only targets a gate
// read. A save of a whole-integration config stores the submitted targets
// that were stored before or that it adds, and gates exactly that list; the
// save of a parent gives the same list to its children. The censuses below
// keep the readers, the gate callers and the writers a named set for code
// that does not exist yet.
//
// What they pin: (1) the set of Go functions that hold a statement reading
// the column; (2) the set of Go functions that call one of the gate's entry
// points; (3) the set of Go functions that hold a statement writing the
// column, and the set of functions that call one of those; (4) that the one
// function that writes a list to a config the request does not name
// (cascadeToChildren) never reads the submitted list of the request. What
// they do not pin: a reader that selects the column through `SELECT *` or
// builds the statement from parts, a writer whose statement does not hold the
// column name, a write outside Go (the Alembic revisions, the fixture
// generator), and the data flow inside a function: that the save stores what
// its gate read is pinned by behaviour (TestTheSaveStoresWhatTheGateReads,
// TestASaveStoresOnlyWhatWasStoredOrWhatItAdds and the tests in
// child_cascade_integration_test.go and main_equality_integration_test.go).

// storedTargetReaders is every Go function of the production tree that holds
// a statement reading sync_configurations.sync_targets, with what it does
// with the list. A new reader is added here on purpose.
var storedTargetReaders = map[string]astcensus.Row{
	astcensus.Key("internal/api/syncadmin/store.go", "<decl>", storedTargetReadKind): {
		Count: 1, Why: "the api's column list (scanSyncConfig): the routes read the list from it; the routes that gate it are named in incidentGateCallers",
	},
	astcensus.Key("internal/queryapi/datahealth/connectors.go", "<decl>", storedTargetReadKind): {
		Count: 1, Why: "the data-health connector list: the first three items as a display label; no gate",
	},
	astcensus.Key("internal/queryapi/datahealth/sourcehealth.go", "<decl>", storedTargetReadKind): {
		Count: 1, Why: "the data-health connector list: the first three items as a display label; no gate",
	},
	astcensus.Key("internal/scheduler/sync/coordinator.go", "configuredSyncTargets", storedTargetReadKind): {
		Count: 1, Why: "the scheduler's pre-mint gate: gates the list as stored",
	},
	astcensus.Key("internal/scheduler/sync/materializer.go", "loadMaterializationPlan", storedTargetReadKind): {
		Count: 1, Why: "the scheduler's plan: gates the list as stored; the list narrows the datasets of a child config only",
	},
	astcensus.Key("internal/scheduler/sync/materializer.go", "preparePagerDutyRepair", storedTargetReadKind): {
		Count: 1, Why: "PagerDuty only: the list must be exactly [operational]",
	},
	astcensus.Key("internal/synccoverage/repository.go", "loadConfig", storedTargetReadKind): {
		Count: 1, Why: "sync coverage: the list scopes the datasets of a child or not-planner-managed config, intersected with the enabled rows; no gate",
	},
	astcensus.Key("internal/synchandoff/handoff.go", "LoadConfig", storedTargetReadKind): {
		Count: 1, Why: "the manual trigger and the webhook sync-now request: the list narrows the datasets of a child config only and is copied to the trigger for a log line",
	},
}

var storedTargetRead = regexp.MustCompile(`(?is)\bselect\b.*\bsync_targets\b|\bsync_targets::text\b`)

// storedTargetReaderRule counts the string literals under internal and cmd (no
// _test.go file) that match storedTargetRead.
var storedTargetReaderRule = astcensus.Rule{
	Dirs:     []string{"internal", "cmd"},
	MinFiles: 100,
	Match:    matchStoredTargetRead,
}

func matchStoredTargetRead(_ *ast.File, stack []ast.Node) []string {
	if text, ok := stringLiteral(stack); ok && storedTargetRead.MatchString(text) {
		return []string{storedTargetReadKind}
	}
	return nil
}

// incidentGateEntryPoints is the functions that decide "do these legacy
// targets need the canonical-incident feature".
var incidentGateEntryPoints = map[string]bool{
	"requireCanonicalIncident":             true,
	"syncTargetsRequireCanonicalIncident":  true,
	"SyncTargetsRequireCanonicalIncident":  true,
	"PlanDatasetRequiresCanonicalIncident": true,
}

// incidentGateCallers is every Go function of the production tree that calls
// a gate entry point, with the list it gates.
var incidentGateCallers = map[string]astcensus.Row{
	astcensus.Key("internal/api/syncadmin/backfill_trigger.go", "handlers.backfillSyncConfig", incidentGateCallKind): {
		Count: 1, Why: "backfill: the stored list",
	},
	astcensus.Key("internal/api/syncadmin/batch_create.go", "handlers.batchCreateSyncConfigs", incidentGateCallKind): {
		Count: 1, Why: "the batch create: the submitted list",
	},
	astcensus.Key("internal/api/syncadmin/create_config.go", "handlers.createSyncConfig", incidentGateCallKind): {
		Count: 1, Why: "the create: the submitted list (a request asked for every item)",
	},
	astcensus.Key("internal/api/syncadmin/dataset_selection.go", "handlers.deriveSkippedDatasets", incidentGateCallKind): {
		Count: 1, Why: "the configuration status read: the enabled dataset keys of a config, one at a time, never the stored list",
	},
	astcensus.Key("internal/api/syncadmin/manual_trigger.go", "handlers.triggerSyncConfig", incidentGateCallKind): {
		Count: 1, Why: "Sync now: the stored list",
	},
	astcensus.Key("internal/api/syncadmin/repositories_write.go", "handlers.replaceRepositories", incidentGateCallKind): {
		Count: 1, Why: "PUT repositories: the stored list",
	},
	astcensus.Key("internal/api/syncadmin/update_config.go", "handlers.updateSyncConfigTx", incidentGateCallKind): {
		Count: 1, Why: "the save: with a list, the list the save stores (for a config whose rows own its selection the submitted targets that were stored or that it adds, else the submitted list); with no list, the stored list",
	},
	astcensus.Key("internal/scheduler/sync/coordinator.go", "coordinatorEligibility", incidentGateCallKind): {
		Count: 1, Why: "the scheduler's pre-mint gate: the stored list",
	},
	astcensus.Key("internal/scheduler/sync/materializer.go", "SyncTargetsRequireCanonicalIncident", incidentGateCallKind): {
		Count: 1, Why: "the exported entry point itself",
	},
	astcensus.Key("internal/scheduler/sync/materializer.go", "loadMaterializationPlan", incidentGateCallKind): {
		Count: 1, Why: "the scheduler's plan: the stored list",
	},
	astcensus.Key("internal/scheduler/sync/plan_incident_gate.go", "PlanDatasetRequiresCanonicalIncident", incidentGateCallKind): {
		Count: 1, Why: "the scheduler's plan: the legacy targets of one enabled dataset row, from the registry (never the stored list): with the feature off the plan leaves that dataset out and plans the rest",
	},
	astcensus.Key("internal/scheduler/sync/plan_incident_gate.go", "splitCanonicalIncidentDatasets", incidentGateCallKind): {
		Count: 1, Why: "the scheduler's plan: the enabled dataset rows, one dataset key at a time",
	},
	astcensus.Key("internal/syncdispatchruntime/feature_disabled_termination.go", "datasetScopeRequiresCanonicalIncident", incidentGateCallKind): {
		Count: 1, Why: "dispatch: the legacy targets of one dataset key of a run unit or an enabled row, from the registry",
	},
}

// incidentGateCallerRule counts the calls under internal and cmd (no _test.go
// file) of a gate entry point.
var incidentGateCallerRule = astcensus.Rule{
	Dirs:     []string{"internal", "cmd"},
	MinFiles: 100,
	Match:    matchIncidentGateCall,
}

func matchIncidentGateCall(_ *ast.File, stack []ast.Node) []string {
	if call, ok := stack[len(stack)-1].(*ast.CallExpr); ok && incidentGateEntryPoints[callName(call)] {
		return []string{incidentGateCallKind}
	}
	return nil
}

// storedTargetWriters is every Go function of the production tree that holds
// a statement writing sync_configurations.sync_targets, with the list it
// writes.
var storedTargetWriters = map[string]astcensus.Row{
	astcensus.Key("internal/api/syncadmin/createwrite_tx.go", "createPlannerManagedConfig", storedTargetWriteKind): {
		Count: 1, Why: "the create and the batch create: the submitted list, to the new whole-integration config only",
	},
	astcensus.Key("internal/api/syncadmin/update_config.go", "writeConfigChanges", storedTargetWriteKind): {
		Count: 1, Why: "the save: the list its caller hands it, to the config its caller hands it",
	},
	astcensus.Key("internal/testsupport/pgseed/sync.go", "SyncConfiguration", storedTargetWriteKind): {
		Count: 1, Why: "a test seed (not in a production binary): a fixed list",
	},
}

var storedTargetWrite = regexp.MustCompile(`(?is)\binsert\s+into\s+(public\.)?sync_configurations\b.*\bsync_targets\b|\bsync_targets\s*=[^=]`)

// storedTargetWriterRule counts the string literals under internal and cmd (no
// _test.go file) that match storedTargetWrite.
var storedTargetWriterRule = astcensus.Rule{
	Dirs:     []string{"internal", "cmd"},
	MinFiles: 100,
	Match:    matchStoredTargetWrite,
}

func matchStoredTargetWrite(_ *ast.File, stack []ast.Node) []string {
	if text, ok := stringLiteral(stack); ok && storedTargetWrite.MatchString(text) {
		return []string{storedTargetWriteKind}
	}
	return nil
}

type targetWriterCaller struct {
	// toAnotherConfig: the function writes a list to a config the request
	// does not name. The list is the one the save stored on the config of the
	// request, so the function must not read the request's submitted list.
	toAnotherConfig bool
	source          string
}

// storedTargetWriterCallers is every Go function of the production tree that
// calls a function of storedTargetWriters, with the list it hands over.
var storedTargetWriterCallers = map[string]targetWriterCaller{
	"internal/api/syncadmin.handlers.createSyncConfigTx":       {false, "the create: the submitted list, for the config the request creates"},
	"internal/api/syncadmin.handlers.batchCreateSyncConfigsTx": {false, "the batch create: the submitted list, for the config the request creates"},
	"internal/api/syncadmin.handlers.updateSyncConfigTx": {false, "the save: for the config of the request, the list its gate read (the submitted targets " +
		"that were stored or that the save adds when its rows own the selection, else the submitted list)"},
	"internal/api/syncadmin.handlers.cascadeToChildren": {true, "the save of a parent: for each child, the list the save stored on the parent"},
}

// submittedListField is the field of the decoded request body that holds the
// submitted sync_targets list.
const submittedListField = "syncTargets"

type gateCensus struct {
	// calls: every function ("<dir>.<Recv.Name or Name>") -> the names of
	// every function it calls.
	calls map[string]map[string]bool
	// fields: function -> the names of every field or method it selects.
	fields map[string]map[string]bool
	files  int
}

func scanGateCensus(t *testing.T, repoRoot string, roots ...string) gateCensus {
	t.Helper()
	census := gateCensus{calls: map[string]map[string]bool{}, fields: map[string]map[string]bool{}}
	for _, root := range roots {
		err := filepath.WalkDir(filepath.Join(repoRoot, root), func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			census.files++
			parsed, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
			if err != nil {
				return err
			}
			relative, err := filepath.Rel(repoRoot, filepath.Dir(path))
			if err != nil {
				return err
			}
			for _, declaration := range parsed.Decls {
				function, ok := declaration.(*ast.FuncDecl)
				if !ok {
					continue
				}
				called := map[string]bool{}
				selected := map[string]bool{}
				ast.Inspect(declaration, func(node ast.Node) bool {
					switch typed := node.(type) {
					case *ast.SelectorExpr:
						selected[typed.Sel.Name] = true
					case *ast.CallExpr:
						called[callName(typed)] = true
					}
					return true
				})
				qualified := filepath.ToSlash(relative) + "." + astcensus.FuncName(function)
				census.calls[qualified] = called
				census.fields[qualified] = selected
			}
			return nil
		})
		if err != nil {
			t.Fatalf("scan %s: %v", root, err)
		}
	}
	return census
}

func gateCensusOfTheTree(t *testing.T) gateCensus {
	t.Helper()
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	census := scanGateCensus(t, root, "internal", "cmd")
	if census.files < 100 || len(census.calls) == 0 {
		t.Fatalf("the scan read %d files and found %d functions: it measured nothing", census.files, len(census.calls))
	}
	return census
}

// TestEveryReaderOfTheStoredTargetListIsNamed: the functions that read
// sync_configurations.sync_targets are exactly the named list. Every reader
// gates the stored list as it is stored: a new reader is named
// here with what it does with the list.
func TestEveryReaderOfTheStoredTargetListIsNamed(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, storedTargetReaderRule, storedTargetReaders)
}

// TestEveryCallerOfTheIncidentGateIsNamed: the functions that call a gate
// entry point are exactly the named list. A new caller is named here with the
// list it gates.
func TestEveryCallerOfTheIncidentGateIsNamed(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, incidentGateCallerRule, incidentGateCallers)
}

// functionOfKey is the function name of an astcensus key: "Recv.Name" for a
// method, "<decl>" outside a function.
func functionOfKey(key string) string {
	_, rest, _ := strings.Cut(key, " ")
	function, _, _ := strings.Cut(rest, "|")
	return function
}

// writerCalleeNames is the bare name of each production writer of rows: a call
// is matched by its bare name (callName), so two production writers of one
// bare name are refused: a caller of one would count as a caller of the other.
func writerCalleeNames(rows map[string]astcensus.Row) (map[string]bool, error) {
	names := map[string]bool{}
	production := 0
	for key := range rows {
		// A test seed is no production writer: its callers are tests.
		if !strings.HasPrefix(key, "internal/testsupport/") {
			production++
			function := functionOfKey(key)
			names[function[strings.LastIndex(function, ".")+1:]] = true
		}
	}
	if len(names) != production {
		return nil, fmt.Errorf("%d production writers reduce to %d bare names: a caller of one would count as a caller of the other", production, len(names))
	}
	return names, nil
}

// TestEveryWriterOfTheStoredTargetListIsNamed: the functions that write
// sync_configurations.sync_targets, and the functions that hand them a list,
// are exactly the named sets; the one that writes to another config never
// reads the submitted list of the request. A new writer must store only
// targets a gate read, and is named here with the list it writes.
func TestEveryWriterOfTheStoredTargetListIsNamed(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, storedTargetWriterRule, storedTargetWriters)
	census := gateCensusOfTheTree(t)
	writerNames, err := writerCalleeNames(storedTargetWriters)
	if err != nil {
		t.Fatal(err)
	}
	if len(writerNames) == 0 {
		t.Fatal("no production writer is named: the caller check below measured nothing")
	}
	got := []string{}
	for name, called := range census.calls {
		for callee := range called {
			if writerNames[callee] {
				got = append(got, name)
				break
			}
		}
	}
	sort.Strings(got)
	want := []string{}
	toAnotherConfig := 0
	for name, caller := range storedTargetWriterCallers {
		if strings.TrimSpace(caller.source) == "" {
			t.Errorf("writer caller %s does not say which list it hands over", name)
		}
		want = append(want, name)
		if caller.toAnotherConfig {
			toAnotherConfig++
		}
	}
	sort.Strings(want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the functions that hand a list to a writer of sync_configurations.sync_targets changed.\n got  %v\n want %v\n"+
			"A new caller is named here with the list it hands over; one that writes a list to a config other than the one "+
			"the request names must write the list the save stored, never the submitted list (CHAOS-8816).", got, want)
	}
	if toAnotherConfig == 0 || !census.fields["internal/api/syncadmin.handlers.updateSyncConfigTx"][submittedListField] {
		t.Fatal("no named caller writes to another config, or the save does not read the submitted list by the field " +
			submittedListField + ": the check below measured nothing")
	}
	for name, caller := range storedTargetWriterCallers {
		if caller.toAnotherConfig && census.fields[name][submittedListField] {
			t.Errorf("%s writes a list to another config (%s) and reads the submitted list of the request: "+
				"an item the request names only because a dataset row is on would become the child's selection", name, caller.source)
		}
	}
}

// TestGateCensusScanKeepsTheReceiver: two methods of one name in one package
// are two functions of the census, each with its own calls.
func TestGateCensusScanKeepsTheReceiver(t *testing.T) {
	root := plantTree(t, map[string]string{
		"internal/x/a.go": "package x\n\ntype A struct{}\n\nfunc (A) save() { writeConfigChanges() }\n",
		"internal/x/b.go": "package x\n\ntype B struct{}\n\nfunc (*B) save() {}\n",
	})
	census := scanGateCensus(t, root, "internal")
	got := []string{}
	for name := range census.calls {
		got = append(got, name)
	}
	sort.Strings(got)
	if want := []string{"internal/x.A.save", "internal/x.B.save"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("functions:\n got  %v\n want %v", got, want)
	}
	if !census.calls["internal/x.A.save"]["writeConfigChanges"] {
		t.Error("the census lost the call of A.save")
	}
}

// TestWriterCalleeNamesRefuseACollapse: a call is matched by its bare name, so
// two production writers of one bare name are refused; a test seed does not
// count.
func TestWriterCalleeNamesRefuseACollapse(t *testing.T) {
	rows := map[string]astcensus.Row{
		astcensus.Key("internal/x/a.go", "A.save", storedTargetWriteKind): {Count: 1, Why: "planted"},
		astcensus.Key("internal/x/b.go", "B.save", storedTargetWriteKind): {Count: 1, Why: "planted"},
	}
	if names, err := writerCalleeNames(rows); err == nil {
		t.Fatalf("want an error for %d rows that reduce to %d name, got nil", len(rows), len(names))
	}
	seeded := map[string]astcensus.Row{
		astcensus.Key("internal/x/a.go", "A.save", storedTargetWriteKind):           {Count: 1, Why: "planted"},
		astcensus.Key("internal/testsupport/y/y.go", "save", storedTargetWriteKind): {Count: 1, Why: "planted seed"},
	}
	names, err := writerCalleeNames(seeded)
	if err != nil || !reflect.DeepEqual(names, map[string]bool{"save": true}) {
		t.Fatalf("one writer and a test seed of the same name: got %v, %v; want map[save:true], nil", names, err)
	}
}

func TestStoredTargetCensusNamesPlantedSites(t *testing.T) {
	read := "package x\n\nfunc PlantedRead() string { return \"SELECT sync_targets FROM sync_configurations\" }\n"
	gate := "package x\n\nfunc PlantedGate() { requireCanonicalIncident(nil) }\n"
	write := "package x\n\nfunc PlantedWrite() string { return \"UPDATE sync_configurations SET sync_targets = $1\" }\n"
	for _, plant := range []struct {
		name string
		rule astcensus.Rule
		fn   string
		kind string
		src  string
	}{
		{"reader", storedTargetReaderRule, "PlantedRead", storedTargetReadKind, read},
		{"gate caller", incidentGateCallerRule, "PlantedGate", incidentGateCallKind, gate},
		{"writer", storedTargetWriterRule, "PlantedWrite", storedTargetWriteKind, write},
	} {
		t.Run(plant.name, func(t *testing.T) {
			problems := plantProblems(t, plant.rule, nil, map[string]string{"internal/x/x.go": plant.src})
			wantExactly(t, problems, astcensus.Key("internal/x/x.go", plant.fn, plant.kind)+": found 1, no row")
		})
	}
}

// TestStoredTargetWritePatternMatchesTheStatementsItMustFind keeps the writer
// scan honest: it finds each statement shape in use and ignores a read.
func TestStoredTargetWritePatternMatchesTheStatementsItMustFind(t *testing.T) {
	for text, want := range map[string]bool{
		"INSERT INTO sync_configurations\n(id, org_id, name, provider, sync_targets, sync_options) VALUES ($1)": true,
		"insert into public.sync_configurations (id, sync_targets) values ($1, $2)":                             true,
		"sync_targets = $%d::json": true,
		"UPDATE public.sync_configurations SET sync_targets=$2::json WHERE id = $1":                   true,
		"UPDATE public.sync_configurations\nSET last_sync_at = $2, last_sync_stats = $5::json":        false,
		"SELECT sync_targets::jsonb, provider FROM public.sync_configurations WHERE id = $1::uuid":    false,
		"SELECT coalesce(bool_and(sync_targets::jsonb='[\"operational\"]'::jsonb),FALSE) FROM locked": false,
		"INSERT INTO integrations (id, org_id) VALUES ($1, $2)":                                       false,
		"sync_targets": false,
	} {
		if got := storedTargetWrite.MatchString(text); got != want {
			t.Errorf("%q: match %v, want %v", text, got, want)
		}
	}
}

// TestStoredTargetReadPatternMatchesTheStatementsItMustFind keeps the reader
// scan honest: it finds each statement shape in use and ignores a write.
func TestStoredTargetReadPatternMatchesTheStatementsItMustFind(t *testing.T) {
	for text, want := range map[string]bool{
		"SELECT sync_targets::jsonb, provider FROM public.sync_configurations WHERE id = $1::uuid": true,
		"\nSELECT id, org_id, provider, sync_targets, is_active\nFROM public.sync_configurations":  true,
		"id, name, provider, sync_targets::text, sync_options::text, is_active,":                   true,
		"WITH locked AS (\n SELECT sync_targets FROM public.sync_configurations\n FOR UPDATE\n)":   true,
		"select c.provider, c.name, c.sync_targets from sync_configurations c":                     true,
		"INSERT INTO sync_configurations (id, org_id, name, provider, sync_targets) VALUES ($1)":   false,
		"sync_targets = $%d::json":                            false,
		"SELECT sync_options FROM public.sync_configurations": false,
		"sync_targets": false,
	} {
		if got := storedTargetRead.MatchString(text); got != want {
			t.Errorf("%q: match %v, want %v", text, got, want)
		}
	}
}

func TestIncidentGateCallerCensusSeesThroughParentheses(t *testing.T) {
	for _, plant := range []struct {
		name string
		call string
		want int
	}{
		{"plain control", "requireCanonicalIncident(nil)", 1},
		{"parenthesized callee", "(requireCanonicalIncident)(nil)", 1},
		{"parenthesized selector callee", "(h.requireCanonicalIncident)(nil)", 1},
		{"doubly parenthesized callee", "((requireCanonicalIncident))(nil)", 1},
		{"unlisted name control", "(requireSomethingElse)(nil)", 0},
	} {
		t.Run(plant.name, func(t *testing.T) {
			src := "package x\n\nfunc PlantedGate() { " + plant.call + " }\n"
			problems := plantProblems(t, incidentGateCallerRule, nil, map[string]string{"internal/x/x.go": src})
			if plant.want == 0 {
				if len(problems) != 0 {
					t.Fatalf("problems = %q, want none", problems)
				}
				return
			}
			wantExactly(t, problems, astcensus.Key("internal/x/x.go", "PlantedGate", incidentGateCallKind)+": found 1, no row")
		})
	}
}

func TestCallNameSeesThroughParentheses(t *testing.T) {
	for _, tc := range []struct{ source, want string }{
		{"f(x)", "f"},
		{"(f)(x)", "f"},
		{"((f))(x)", "f"},
		{"h.f(x)", "f"},
		{"(h.f)(x)", "f"},
		{"((h).f)(x)", "f"},
		{"f(x)(y)", ""},
		{"(func() {})()", ""},
	} {
		expr, err := parser.ParseExpr(tc.source)
		if err != nil {
			t.Fatal(err)
		}
		if got := callName(expr.(*ast.CallExpr)); got != tc.want {
			t.Errorf("%s: callName = %q, want %q", tc.source, got, tc.want)
		}
	}
}
