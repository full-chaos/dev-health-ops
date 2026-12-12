package platformrole

import (
	"go/ast"
	"go/token"
	"go/types"
	"path"
	"slices"
	"strconv"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
)

const (
	callsOwnedParse = "calls OwnedFromLookup"
	spellsOwnedName = "spells " + OwnedEnv
)

// ownedParsePackages declare OwnedFromLookup: rule's leaf parse and this
// package's, which is it.
var ownedParsePackages = []string{
	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole",
	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule",
}

const ownedSwitchPackage = "github.com/full-chaos/dev-health-ops/internal/auth/ownedswitch"

// ownedSite is a census row of the switch: the file, the function (<decl> for
// a package-level declaration), the kind and the count.
type ownedSite struct {
	file, function, kind string
	count                int
}

// ownedParseCallers are the functions that read AUTH_PLATFORM_ROLES_OWNED;
// each reads it through OwnedFromLookup or the leaf parse it is
// (rule.OwnedFromLookup). authconfig/ownedswitch.go is
// WarnInvalidPlatformRolesSwitch: auth-service's start, auth-migrate
// apply/grants and the dho auth verbs read the value's validity there for
// their one WARN.
var ownedParseCallers = []ownedSite{
	{"cmd/auth-migrate/main.go", "execute", callsOwnedParse, 1},
	{"cmd/auth-migrate/restorefence.go", "executeRestoreFence", callsOwnedParse, 1},
	{"internal/adminops/users.go", "operatorFor", callsOwnedParse, 1},
	{"internal/apiservice/api_posture.go", "apiPostureFor", callsOwnedParse, 1},
	{"internal/apiservice/service.go", "configureWith", callsOwnedParse, 1},
	{"internal/auth/authconfig/config.go", "Load", callsOwnedParse, 1},
	{"internal/auth/authconfig/ownedswitch.go", "WarnInvalidPlatformRolesSwitch", callsOwnedParse, 1},
	{"internal/auth/platformrole/platformrole.go", "OwnedFromLookup", callsOwnedParse, 1},
	{"internal/auth/usersbackfill/command.go", "usersBackfillOptions", callsOwnedParse, 1},
	{"internal/auth/usersbackfill/platformrole_command.go", "platformRoleOwnedGate", callsOwnedParse, 1},
	{"internal/auth/usersbackfill/users_create.go", "runUsersCreate", callsOwnedParse, 1},
	{"internal/mintcli/edgetoken/main.go", "ResolvePlatformRolesOwned", callsOwnedParse, 1},
	{"internal/queryapi/server/query_route_switches.go", "queryAPIPlatformRolesSwitch", callsOwnedParse, 1},
	{"internal/rivermigrate/api_posture.go", "apiPostureFromLookup", callsOwnedParse, 1},
	{"internal/rivermigrate/rivermigrate.go", "Execute", callsOwnedParse, 1},
	{"internal/rivermigrate/rivermigrate.go", "queryAPISessionReadFor", callsOwnedParse, 1},
}

// ownedNameDeclarations spell the switch's name: the constant, the option
// registries that list it for --help, and query-api's settings constant (its
// settings census resolves only string constants of the server package; a
// test there holds it equal to rule.OwnedEnv).
var ownedNameDeclarations = []ownedSite{
	{"internal/auth/platformrole/rule/rule.go", "<decl>", spellsOwnedName, 1},
	{"internal/platform/config/queryapi_options.go", "<decl>", spellsOwnedName, 1},
	{"internal/queryapi/server/query_route_switches.go", "<decl>", spellsOwnedName, 1},
}

// ownedSwitchWarnSites are the only calls of ownedswitch.Warn and of authconfig.WarnInvalidPlatformRolesSwitch, by
// file and function, the called function, the count argument and the name argument: one start point per process that
// reads AUTH_PLATFORM_ROLES_OWNED (auth-service, go-api and query-api count; the one-shot verbs have no meter), and
// authconfig's two wrappers. Every name is rule.OwnedEnv or, through WarnInvalidOwnedSwitches, an authconfig switch
// constant (authconfig's usersowned census pins those callers), so the counter's name label is bounded.
var ownedSwitchWarnSites = []ownedSite{
	{"cmd/auth-migrate/main.go", "execute", "WarnInvalidPlatformRolesSwitch count=false", 1},
	{"cmd/auth-migrate/restorefence.go", "executeRestoreFence", "Warn count=false name=rule.OwnedEnv", 1},
	{"internal/adminops/users.go", "operatorFor", "Warn count=false name=rule.OwnedEnv", 1},
	{"internal/apiservice/service.go", "configureWith", "Warn count=true name=rule.OwnedEnv", 1},
	{"internal/auth/authconfig/ownedswitch.go", "WarnInvalidOwnedSwitches", "Warn count=count name=name", 1},
	{"internal/auth/authconfig/ownedswitch.go", "WarnInvalidPlatformRolesSwitch", "Warn count=count name=rule.OwnedEnv", 1},
	{"internal/auth/authruntime/runtime.go", "Execute", "WarnInvalidPlatformRolesSwitch count=true", 1},
	{"internal/auth/usersbackfill/command.go", "warnInvalidPlatformRolesSwitch", "WarnInvalidPlatformRolesSwitch count=false", 1},
	{"internal/mintcli/edgetoken/main.go", "ResolvePlatformRolesOwned", "Warn count=false name=rule.OwnedEnv", 1},
	{"internal/queryapi/server/query_route_switches.go", "warnInvalidPlatformRolesSwitch", "Warn count=true name=rule.OwnedEnv", 1},
	{"internal/rivermigrate/rivermigrate.go", "Execute", "Warn count=false name=rule.OwnedEnv", 1},
}

// importNames is the set of the names f imports any of paths by, without _ and dot imports.
func importNames(f *ast.File, paths ...string) map[string]bool {
	names := map[string]bool{}
	for _, spec := range f.Imports {
		got, err := strconv.Unquote(spec.Path.Value)
		if err != nil || !slices.Contains(paths, got) {
			continue
		}
		name := path.Base(got)
		if spec.Name != nil {
			name = spec.Name.Name
		}
		if name != "_" && name != "." {
			names[name] = true
		}
	}
	return names
}

// matchOwnedSwitch finds a call of OwnedFromLookup on an import of a package
// that declares it, a string literal that is exactly the switch's name, and,
// inside a function, a call of ownedswitch.Warn or of
// WarnInvalidPlatformRolesSwitch, whose kind carries its count and name
// arguments.
func matchOwnedSwitch(f *ast.File, stack []ast.Node) []string {
	switch n := stack[len(stack)-1].(type) {
	case *ast.BasicLit:
		if value, err := strconv.Unquote(n.Value); n.Kind == token.STRING && err == nil && value == OwnedEnv {
			return []string{spellsOwnedName}
		}
	case *ast.CallExpr:
		sel, ok := ast.Unparen(n.Fun).(*ast.SelectorExpr)
		if !ok {
			return nil
		}
		x, _ := ast.Unparen(sel.X).(*ast.Ident)
		inFunc := slices.ContainsFunc(stack, func(n ast.Node) bool { _, ok := n.(*ast.FuncDecl); return ok })
		switch {
		case sel.Sel.Name == "OwnedFromLookup" && x != nil && importNames(f, ownedParsePackages...)[x.Name]:
			return []string{callsOwnedParse}
		case sel.Sel.Name == "Warn" && len(n.Args) == 5 && inFunc && x != nil && importNames(f, ownedSwitchPackage)[x.Name]:
			return []string{"Warn count=" + types.ExprString(ast.Unparen(n.Args[2])) + " name=" + types.ExprString(ast.Unparen(n.Args[3]))}
		case sel.Sel.Name == "WarnInvalidPlatformRolesSwitch" && len(n.Args) == 3 && inFunc:
			return []string{"WarnInvalidPlatformRolesSwitch count=" + types.ExprString(ast.Unparen(n.Args[2]))}
		}
	}
	return nil
}

// ownedSwitchRows are the census rows of the three lists.
func ownedSwitchRows(t *testing.T) map[string]astcensus.Row {
	t.Helper()
	rows := map[string]astcensus.Row{}
	add := func(why string, sites []ownedSite) {
		for _, site := range sites {
			key := astcensus.Key(site.file, site.function, site.kind)
			if _, dup := rows[key]; dup {
				t.Fatalf("%s listed twice", key)
			}
			rows[key] = astcensus.Row{Count: site.count, Why: why}
		}
	}
	add("reads the switch through its one parse", ownedParseCallers)
	add("spells the switch's name", ownedNameDeclarations)
	add("a start point's WARN of an invalid value, or a wrapper of it", ownedSwitchWarnSites)
	return rows
}

// The switch has one parse (rule.OwnedFromLookup, which OwnedFromLookup is):
// every process that reads it calls one of the two, and no other code spells
// its name. A value that is not a bool is reported only at the start points of
// ownedSwitchWarnSites.
func TestPlatformRolesOwnedIsParsedByOneFunction(t *testing.T) {
	checkSuperuserCensus(t, superuserCensusRule(matchOwnedSwitch), ownedSwitchRows(t),
		"read the switch through rule.OwnedFromLookup, name it by rule.OwnedEnv and report an invalid value only at a start point; "+
			"then update the lists")
}

func TestOwnedSwitchCensusNamesAPlantedSite(t *testing.T) {
	const head = "import \"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule\"\n\n"
	const reads = "\t_, _ = rule.OwnedFromLookup(lookup)\n"
	const planted = "package x\n\nimport (\n\tpr \"github.com/full-chaos/dev-health-ops/internal/auth/platformrole\"\n" +
		"\t\"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule\"\n" +
		"\tsw \"github.com/full-chaos/dev-health-ops/internal/auth/ownedswitch\"\n\tother \"example.com/rule\"\n)\n\n" +
		"const name = \"" + OwnedEnv + "\"\n\nvar on, _ = pr.OwnedFromLookup(lookup)\n\n" +
		"var early = authconfig.WarnInvalidPlatformRolesSwitch(lookup, logger, true)\n\nfunc (s *svc[K, V]) planted() {\n" + reads +
		"\t_, _ = other.OwnedFromLookup(lookup)\n\t_, _ = platformrole.OwnedFromLookup(lookup)\n\t_, _ = OwnedFromLookup(lookup)\n" +
		"\t// rule.OwnedFromLookup(lookup) \"" + OwnedEnv + "\"\n\t_ = \"" + OwnedEnv + "=true\"\n\t_ = `" + OwnedEnv + "`\n" +
		"\tsw.Warn(lookup, logger, true, rule.OwnedEnv, on)\n\tsw.Warn(lookup, logger, false, name)\n" +
		"\townedswitch.Warn(lookup, logger, true, name, on)\n\tauthconfig.WarnInvalidPlatformRolesSwitch(lookup, logger, f(x))\n" +
		"\tWarnInvalidPlatformRolesSwitch(lookup, logger, false)\n}\n"
	root := plantSuperuserTree(t, map[string]string{
		"internal/x/x.go":          planted,
		"internal/x/testdata/t.go": "package t\n\n" + head + "func plantedData() {\n" + reads + "}\n",
		"internal/x/x_test.go":     "package x\n\n" + head + "func plantedTest() {\n" + reads + "}\n",
		"cmd/c/main.go":            "package main\n\n" + head + "func main() {\n" + reads + "}\n",
		"other/o.go":               "package other\n\n" + head + "func outside() {\n" + reads + "}\n",
	})
	census := superuserCensusRule(matchOwnedSwitch)
	census.MinFiles = 0
	rows := map[string]astcensus.Row{
		astcensus.Key("cmd/c/main.go", "main", callsOwnedParse): {
			Count: 1, Why: "planted and listed",
		},
		astcensus.Key("internal/x/gone.go", "gone", callsOwnedParse): {
			Count: 1, Why: "a caller that went away",
		},
	}
	problems, err := astcensus.CheckProblems(root, census, rows)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key("internal/x/gone.go", "gone", callsOwnedParse) + ": row (a caller that went away) matches no site",
		astcensus.Key("internal/x/testdata/t.go", "plantedData", callsOwnedParse) + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "<decl>", callsOwnedParse) + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "<decl>", spellsOwnedName) + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "svc.planted", "Warn count=true name=rule.OwnedEnv") + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "svc.planted", "WarnInvalidPlatformRolesSwitch count=f(x)") + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "svc.planted", callsOwnedParse) + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "svc.planted", spellsOwnedName) + ": found 1, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

func TestOwnedSwitchCensusLooksThroughParentheses(t *testing.T) {
	const imports = "import (\n\t\"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule\"\n" +
		"\tsw \"github.com/full-chaos/dev-health-ops/internal/auth/ownedswitch\"\n\tother \"example.com/rule\"\n)\n\n"
	for _, tc := range []struct {
		name, body, kind string
		found            int
	}{
		{"parenthesized OwnedFromLookup callee", "_, _ = (rule.OwnedFromLookup)(lookup)", callsOwnedParse, 1},
		{"parenthesized package base", "_, _ = (rule).OwnedFromLookup(lookup)", callsOwnedParse, 1},
		{"parenthesized Warn arguments", "sw.Warn(lookup, logger, (true), (rule.OwnedEnv), on)", "Warn count=true name=rule.OwnedEnv", 1},
		{"parenthesized Warn callee and package", "(sw).Warn(lookup, logger, true, name, on)", "Warn count=true name=name", 1},
		{"parenthesized Warn method callee", "(sw.Warn)(lookup, logger, false, name, on)", "Warn count=false name=name", 1},
		{"parenthesized wrapper count", "authconfig.WarnInvalidPlatformRolesSwitch(lookup, logger, (false))", "WarnInvalidPlatformRolesSwitch count=false", 1},
		{"parenthesized wrapper callee", "(authconfig.WarnInvalidPlatformRolesSwitch)(lookup, logger, f(x))", "WarnInvalidPlatformRolesSwitch count=f(x)", 1},
		{"plain wrapper control", "authconfig.WarnInvalidPlatformRolesSwitch(lookup, logger, false)", "WarnInvalidPlatformRolesSwitch count=false", 1},
		{"parenthesized other package control", "_, _ = (other).OwnedFromLookup(lookup)", "", 0},
		{"parenthesized other callee control", "(other.OwnedFromLookup)(lookup)", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := plantSuperuserTree(t, map[string]string{
				"internal/x/x.go": "package x\n\n" + imports + "func planted() {\n\t" + tc.body + "\n}\n",
			})
			rule := superuserCensusRule(matchOwnedSwitch)
			rule.Dirs = []string{"internal"}
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			if tc.found > 0 {
				want = []string{astcensus.Key("internal/x/x.go", "planted", tc.kind) + ": found 1, no row"}
			}
			if !slices.Equal(problems, want) {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}
