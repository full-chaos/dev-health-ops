package platformrole

import (
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// ownedParseCallers are the files that read AUTH_PLATFORM_ROLES_OWNED; each
// reads it through OwnedFromLookup or the leaf parse it is (rule.OwnedFromLookup).
// authconfig/ownedswitch.go is WarnInvalidPlatformRolesSwitch: auth-service's
// start, auth-migrate apply/grants and the dho auth verbs read the value's
// validity there for their one WARN.
var ownedParseCallers = []string{
	"cmd/auth-migrate/main.go",
	"cmd/auth-migrate/restorefence.go",
	"internal/adminops/users.go",
	"internal/apiservice/api_posture.go",
	"internal/apiservice/service.go",
	"internal/auth/authconfig/config.go",
	"internal/auth/authconfig/ownedswitch.go",
	"internal/auth/platformrole/platformrole.go",
	"internal/auth/usersbackfill/command.go",
	"internal/auth/usersbackfill/platformrole_command.go",
	"internal/auth/usersbackfill/users_create.go",
	"internal/mintcli/edgetoken/main.go",
	"internal/queryapi/server/query_route_switches.go",
	"internal/rivermigrate/api_posture.go",
	"internal/rivermigrate/rivermigrate.go",
}

// ownedNameDeclarations spell the switch's name: the constant, the option
// registries that list it for --help, and query-api's settings constant (its
// settings census resolves only string constants of the server package; a
// test there holds it equal to rule.OwnedEnv).
var ownedNameDeclarations = []string{
	"internal/auth/platformrole/rule/rule.go",
	"internal/platform/config/queryapi_options.go",
	"internal/queryapi/server/query_route_switches.go",
}

// ownedSwitchWarnSites are the only calls of ownedswitch.Warn and of authconfig.WarnInvalidPlatformRolesSwitch, by
// file|declaration, the called function, the count argument and the name argument: one start point per process that
// reads AUTH_PLATFORM_ROLES_OWNED (auth-service, go-api and query-api count; the one-shot verbs have no meter), and
// authconfig's two wrappers. Every name is rule.OwnedEnv or, through WarnInvalidOwnedSwitches, an authconfig switch
// constant (authconfig's usersowned census pins those callers), so the counter's name label is bounded.
var ownedSwitchWarnSites = []string{
	"cmd/auth-migrate/main.go|execute WarnInvalidPlatformRolesSwitch count=false",
	"cmd/auth-migrate/restorefence.go|executeRestoreFence Warn count=false name=rule.OwnedEnv",
	"internal/adminops/users.go|operatorFor Warn count=false name=rule.OwnedEnv",
	"internal/apiservice/service.go|configureWith Warn count=true name=rule.OwnedEnv",
	"internal/auth/authconfig/ownedswitch.go|WarnInvalidOwnedSwitches Warn count=count name=name",
	"internal/auth/authconfig/ownedswitch.go|WarnInvalidPlatformRolesSwitch Warn count=count name=rule.OwnedEnv",
	"internal/auth/authruntime/runtime.go|Execute WarnInvalidPlatformRolesSwitch count=true",
	"internal/auth/usersbackfill/command.go|warnInvalidPlatformRolesSwitch WarnInvalidPlatformRolesSwitch count=false",
	"internal/mintcli/edgetoken/main.go|ResolvePlatformRolesOwned Warn count=false name=rule.OwnedEnv",
	"internal/queryapi/server/query_route_switches.go|warnInvalidPlatformRolesSwitch Warn count=true name=rule.OwnedEnv",
	"internal/rivermigrate/rivermigrate.go|Execute Warn count=false name=rule.OwnedEnv",
}

// ownedSwitchWarnCalls returns the ownedswitch.Warn and WarnInvalidPlatformRolesSwitch calls of one Go file, as
// ownedSwitchWarnSites rows.
func ownedSwitchWarnCalls(t *testing.T, rel string, body []byte) []string {
	t.Helper()
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, rel, body, 0)
	if err != nil {
		t.Fatal(err)
	}
	text := func(node ast.Node) string {
		var out strings.Builder
		if err := printer.Fprint(&out, fset, node); err != nil {
			t.Fatal(err)
		}
		return out.String()
	}
	var sites []string
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok {
			continue
		}
		ast.Inspect(fn, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			pkg, _ := sel.X.(*ast.Ident)
			switch {
			case pkg != nil && pkg.Name == "ownedswitch" && sel.Sel.Name == "Warn" && len(call.Args) == 5:
				sites = append(sites, rel+"|"+fn.Name.Name+" Warn count="+text(call.Args[2])+" name="+text(call.Args[3]))
			case sel.Sel.Name == "WarnInvalidPlatformRolesSwitch" && len(call.Args) == 3:
				sites = append(sites, rel+"|"+fn.Name.Name+" WarnInvalidPlatformRolesSwitch count="+text(call.Args[2]))
			}
			return true
		})
	}
	return sites
}

// The switch has one parse (rule.OwnedFromLookup, which OwnedFromLookup is):
// every process that reads it calls one of the two, and no other file spells
// its name. A value that is not a bool is reported only at the start points of
// ownedSwitchWarnSites.
func TestPlatformRolesOwnedIsParsedByOneFunction(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	callers, named := map[string]bool{}, map[string]bool{}
	var warnSites []string
	call := regexp.MustCompile(`\b(platformrole|rule)\.OwnedFromLookup\(`)
	warn := regexp.MustCompile(`\bownedswitch\.Warn\(|\bWarnInvalidPlatformRolesSwitch\(`)
	for _, dir := range []string{"cmd", "internal"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			body, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			rel := filepath.ToSlash(strings.TrimPrefix(path, root+string(filepath.Separator)))
			if call.Match(body) {
				callers[rel] = true
			}
			if strings.Contains(string(body), `"`+OwnedEnv+`"`) {
				named[rel] = true
			}
			if warn.Match(body) {
				warnSites = append(warnSites, ownedSwitchWarnCalls(t, rel, body)...)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := keys(callers); strings.Join(got, "\n") != strings.Join(ownedParseCallers, "\n") {
		t.Errorf("OwnedFromLookup callers:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(ownedParseCallers, "\n"))
	}
	if got := keys(named); strings.Join(got, "\n") != strings.Join(ownedNameDeclarations, "\n") {
		t.Errorf("files that spell %s:\n%s\nwant:\n%s", OwnedEnv, strings.Join(got, "\n"), strings.Join(ownedNameDeclarations, "\n"))
	}
	sort.Strings(warnSites)
	if strings.Join(warnSites, "\n") != strings.Join(ownedSwitchWarnSites, "\n") {
		t.Errorf("owned switch WARN sites:\n%s\nwant:\n%s", strings.Join(warnSites, "\n"), strings.Join(ownedSwitchWarnSites, "\n"))
	}
}

func keys(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
