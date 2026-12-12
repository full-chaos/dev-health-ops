package authconfig

import (
	"fmt"
	"go/ast"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/auth/ownedswitch"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const (
	notOwnedName       = "users-not-owned name "
	namesIgnoredMetric = "names IgnoredMetric"
	callsWarnInvalid   = "calls WarnInvalidOwnedSwitches "
)

// usersOwnedCensusRules are the roots both censuses read, one Rule per root, so each root keeps its own floor: a root
// that read (nearly) nothing fails even when the others are full.
var usersOwnedCensusRules = []astcensus.Rule{
	{Dirs: []string{"internal/auth"}, MinFiles: 350},
	{Dirs: []string{"cmd/auth-migrate"}, MinFiles: 10},
	{Dirs: []string{"cmd/auth-service"}, MinFiles: 1},
	{Dirs: []string{"internal/storage/postgres/authschema"}, MinFiles: 20},
}

// notOwnedNames are the names of the deleted users-not-owned branches: the store switches, the refusal, the users
// guard, the 503 credentials stub, the grants switch and the flip-back retention of the grants pass.
// session.ErrNotOwned is the platform-roles refusal and stays.
var notOwnedNames = map[string]bool{
	"ErrNotOwned": true, "OwnsUsers": true, "ownsUsers": true, "UsersOwnedByAuth": true, "UsersOwned": true,
	"usersOwned": true, "ErrUsersOwnedNotReady": true, "NotOwnedCredentialRoutes": true, "DeferNarrowing": true,
	"deferNarrowing": true, "usersOwnedPublicGrant": true, "retainUsersOwnedGrants": true, "retainReaderPlatformGrants": true,
	"excuseRetained": true,
}

// usersOwnedProblems scans each rule with match, checks its floor, and checks the sites of all rules against rows.
func usersOwnedProblems(
	root string, rules []astcensus.Rule, match func(*ast.File, []ast.Node) []string, rows map[string]astcensus.Row,
) ([]string, error) {
	found := map[string]int{}
	var problems []string
	for _, rule := range rules {
		rule.Match = match
		sites, files, err := astcensus.Scan(root, rule)
		if err != nil {
			return nil, err
		}
		if files < rule.MinFiles {
			problems = append(problems, fmt.Sprintf(
				"scanned %d production files under %s, want at least %d: the census would pass vacuously",
				files, strings.Join(rule.Dirs, ","), rule.MinFiles))
		}
		for key, n := range sites {
			found[key] += n
		}
	}
	return append(problems, astcensus.Problems(found, rows)...), nil
}

func checkUsersOwnedCensus(t *testing.T, match func(*ast.File, []ast.Node) []string, rows map[string]astcensus.Row) {
	t.Helper()
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	problems, err := usersOwnedProblems(root, usersOwnedCensusRules, match, rows)
	if err != nil {
		t.Fatalf("ast census: %v", err)
	}
	for _, p := range problems {
		t.Error(p)
	}
}

// matchNotOwnedName finds a notOwnedNames identifier, as a selector or alone, but session.ErrNotOwned and ErrNotOwned
// inside package session.
func matchNotOwnedName(f *ast.File, stack []ast.Node) []string {
	ident, ok := stack[len(stack)-1].(*ast.Ident)
	if !ok || ident == f.Name || !notOwnedNames[ident.Name] {
		return nil
	}
	if sel, ok := stack[len(stack)-2].(*ast.SelectorExpr); ok && sel.Sel == ident {
		if x, ok := ast.Unparen(sel.X).(*ast.Ident); ok && x.Name == "session" && ident.Name == "ErrNotOwned" {
			return nil
		}
		return []string{notOwnedName + ident.Name}
	}
	if ident.Name == "ErrNotOwned" && f.Name.Name == "session" {
		return nil
	}
	return []string{notOwnedName + ident.Name}
}

// auth-service, auth-migrate and their libraries hold no users-not-owned branch: no store switch, no ErrNotOwned refusal
// outside the platform-roles one of the session package, no users guard and no caller of the 503 credentials stub. The
// one reader of AUTH_USERS_OWNED is checked by internal/platform/usersownedswitch.
func TestNoUsersNotOwnedBranchInAuthServiceAndAuthMigrate(t *testing.T) {
	checkUsersOwnedCensus(t, matchNotOwnedName, nil)
}

func TestUsersNotOwnedCensusNamesAPlantedBranch(t *testing.T) {
	root := plantUsersOwnedTree(t, map[string]string{
		"internal/auth/x/x.go": "package x\n\nfunc planted() {\n\t_ = store.OwnsUsers\n\t_ = UsersOwned\n\t_ = session.ErrNotOwned\n" +
			"\t_ = other.ErrNotOwned\n\t_ = ErrNotOwned\n\t_ = usersOwned.Field\n\t_ = OwnsUsersX\n}\n",
		"internal/auth/session/s.go":                "package session\n\nfunc plantedSession() {\n\t_ = ErrNotOwned\n\t_ = session.ErrNotOwned\n\t_ = DeferNarrowing\n}\n",
		"internal/auth/usersowned/p.go":             "package usersOwned\n",
		"internal/auth/x/x_test.go":                 "package x\n\nvar _ = OwnsUsers\n",
		"internal/auth/x/testdata/t.go":             "package t\n\nvar _ = OwnsUsers\n",
		"cmd/auth-migrate/m.go":                     "package main\n\nvar ownsUsers = 1\n",
		"cmd/auth-service/main.go":                  "package main\n\nfunc main() {\n\texcuseRetained()\n}\n",
		"cmd/other/o.go":                            "package main\n\nvar _ = OwnsUsers\n",
		"internal/storage/postgres/authschema/a.go": "package authschema\n\ntype T struct{ UsersOwnedByAuth bool }\n",
	})
	problems, err := usersOwnedProblems(root, plantedUsersOwnedRules(map[string]int{"cmd/auth-service": 2}), matchNotOwnedName, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"scanned 1 production files under cmd/auth-service, want at least 2: the census would pass vacuously",
		astcensus.Key("cmd/auth-migrate/m.go", "<decl>", notOwnedName+"ownsUsers") + ": found 1, no row",
		astcensus.Key("cmd/auth-service/main.go", "main", notOwnedName+"excuseRetained") + ": found 1, no row",
		astcensus.Key("internal/auth/session/s.go", "plantedSession", notOwnedName+"DeferNarrowing") + ": found 1, no row",
		astcensus.Key("internal/auth/x/x.go", "planted", notOwnedName+"ErrNotOwned") + ": found 2, no row",
		astcensus.Key("internal/auth/x/x.go", "planted", notOwnedName+"OwnsUsers") + ": found 1, no row",
		astcensus.Key("internal/auth/x/x.go", "planted", notOwnedName+"UsersOwned") + ": found 1, no row",
		astcensus.Key("internal/auth/x/x.go", "planted", notOwnedName+"usersOwned") + ": found 1, no row",
		astcensus.Key("internal/storage/postgres/authschema/a.go", "<decl>", notOwnedName+"UsersOwnedByAuth") + ": found 1, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

// matchOwnedSwitchCounter finds a reference to WarnInvalidOwnedSwitches, called or held as a value, with its count
// argument and switch names in the kind, and a name of the counter: its literal value or an IgnoredMetric or OwnedSwitchIgnoredMetric identifier.
func matchOwnedSwitchCounter(f *ast.File, stack []ast.Node) []string {
	switch n := stack[len(stack)-1].(type) {
	case *ast.BasicLit:
		if value, err := strconv.Unquote(n.Value); n.Kind == token.STRING && err == nil && strings.Contains(value, ownedswitch.IgnoredMetric) {
			return []string{namesIgnoredMetric}
		}
	case *ast.Ident:
		if n != f.Name && (n.Name == "IgnoredMetric" || n.Name == "OwnedSwitchIgnoredMetric") {
			return []string{namesIgnoredMetric}
		}
		if n.Name == "WarnInvalidOwnedSwitches" && !isNameNotReference(stack, n) {
			return []string{warnInvalidKind(calleeOf(stack))}
		}
	case *ast.SelectorExpr:
		if n.Sel.Name == "WarnInvalidOwnedSwitches" {
			return []string{warnInvalidKind(calleeOf(stack))}
		}
	}
	return nil
}

// warnInvalidKind is the kind of a reference to WarnInvalidOwnedSwitches: its call with the count and the names, or a
// value (nil call), whose arguments are unknown.
func warnInvalidKind(call *ast.CallExpr) string {
	if call == nil {
		return callsWarnInvalid + "count=? names=? (not called)"
	}
	count := "?"
	if len(call.Args) > 2 {
		if id, ok := ast.Unparen(call.Args[2]).(*ast.Ident); ok {
			count = id.Name
		}
	}
	var names []string
	for _, arg := range call.Args[min(3, len(call.Args)):] {
		sel, ok := ast.Unparen(arg).(*ast.SelectorExpr)
		if !ok {
			names = append(names, "?")
			continue
		}
		names = append(names, sel.Sel.Name)
	}
	return callsWarnInvalid + "count=" + count + " names=" + strings.Join(names, ",")
}

// calleeOf is the call whose callee is the node on top of stack, through the parentheses around it; nil when the node is
// held as a value.
func calleeOf(stack []ast.Node) *ast.CallExpr {
	top := len(stack) - 1
	for top > 0 {
		if _, ok := stack[top-1].(*ast.ParenExpr); !ok {
			break
		}
		top--
	}
	if top == 0 {
		return nil
	}
	if call, ok := stack[top-1].(*ast.CallExpr); ok && call.Fun == stack[top] {
		return call
	}
	return nil
}

// isNameNotReference is true for an identifier that is a declared name, the Sel of a selector or a keyed field.
func isNameNotReference(stack []ast.Node, id *ast.Ident) bool {
	switch p := stack[len(stack)-2].(type) {
	case *ast.SelectorExpr:
		return p.Sel == id
	case *ast.FuncDecl:
		return p.Name == id
	case *ast.Field:
		return slices.Contains(p.Names, id)
	case *ast.ValueSpec:
		return slices.Contains(p.Names, id)
	case *ast.KeyValueExpr:
		return p.Key == id
	}
	return false
}

// ownedSwitchCounterSites are the only calls of authconfig.WarnInvalidOwnedSwitches, with the count argument and the
// switch names: auth-service ticks the counter, auth-migrate (no metrics provider) writes the WARN only, and every name
// is an authconfig switch constant, so the counter's name label holds one of three values. The ownedswitch package
// (its constant and ownedswitch.Warn) is the only code that names the counter.
var ownedSwitchCounterSites = map[string]astcensus.Row{
	astcensus.Key("cmd/auth-migrate/main.go", "execute", callsWarnInvalid+"count=false names=EnvSSOProvidersOwned,EnvOrgWritesOwned"): {
		Count: 1, Why: "auth-migrate has no metrics provider: it writes the WARN only",
	},
	astcensus.Key("internal/auth/authruntime/runtime.go", "Execute",
		callsWarnInvalid+"count=true names=EnvSSOProvidersOwned,EnvOrgWritesOwned,EnvSSODomainProofs"): {
		Count: 1, Why: "auth-service ticks the counter for its three owned switches",
	},
	astcensus.Key("internal/auth/ownedswitch/ownedswitch.go", "<decl>", namesIgnoredMetric): {
		Count: 2, Why: "the counter's name constant and its value",
	},
	astcensus.Key("internal/auth/ownedswitch/ownedswitch.go", "Warn", namesIgnoredMetric): {
		Count: 2, Why: "ownedswitch.Warn registers and names the counter",
	},
}

// One writer of auth_owned_switch_ignored_total: the ownedswitch package (its constant and ownedswitch.Warn) is the only
// code that names the counter (its constant or its literal), and WarnInvalidOwnedSwitches is called once by auth-service
// (counting) and once by auth-migrate (WARN only). platformrole's owned_parse census pins every ownedswitch.Warn caller.
func TestOnlyWarnInvalidOwnedSwitchesWritesTheOwnedSwitchCounter(t *testing.T) {
	checkUsersOwnedCensus(t, matchOwnedSwitchCounter, ownedSwitchCounterSites)
}

func TestOwnedSwitchCounterCensusNamesAPlantedWriter(t *testing.T) {
	const metric = "auth_owned_switch_ignored_total"
	root := plantUsersOwnedTree(t, map[string]string{
		"cmd/auth-migrate/main.go": "package main\n\nfunc execute() {\n\tauthconfig.WarnInvalidOwnedSwitches(lookup, logger, false, " +
			"authconfig.EnvSSOProvidersOwned, authconfig.EnvOrgWritesOwned)\n}\n",
		"internal/auth/authruntime/runtime.go": "package authruntime\n\nfunc Execute() {\n\tauthconfig.WarnInvalidOwnedSwitches(l, logger, true, " +
			"authconfig.EnvSSOProvidersOwned, authconfig.EnvOrgWritesOwned, authconfig.EnvSSODomainProofs)\n}\n",
		"internal/auth/ownedswitch/ownedswitch.go": "package ownedswitch\n\nconst IgnoredMetric = \"" + metric + "\"\n\n" +
			"func Warn() {\n\tcount(IgnoredMetric)\n\tlog(IgnoredMetric + \" counter\")\n}\n",
		"internal/auth/x/x.go": "package x\n\nfunc (s *svc) planted() {\n\tWarnInvalidOwnedSwitches(l, logger, yes(), EnvA, authconfig.EnvB)\n" +
			"\t_ = \"a " + metric + " b\"\n\t_ = metrics.OwnedSwitchIgnoredMetric\n\t_ = IgnoredMetricX\n\t_ = \"auth_owned_switch\"\n}\n",
		"cmd/auth-service/main.go":                  "package main\n\nvar short = f(authconfig.WarnInvalidOwnedSwitches(l))\n",
		"internal/auth/x/x_test.go":                 "package x\n\nvar _ = IgnoredMetric\n",
		"internal/auth/x/testdata/t.go":             "package t\n\nvar _ = IgnoredMetric\n",
		"internal/other/o.go":                       "package other\n\nvar _ = IgnoredMetric\n",
		"internal/storage/postgres/authschema/a.go": "package authschema\n\nvar _ = \"auth_owned_switch\"\n",
	})
	problems, err := usersOwnedProblems(root, plantedUsersOwnedRules(nil), matchOwnedSwitchCounter, ownedSwitchCounterSites)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key("cmd/auth-service/main.go", "<decl>", callsWarnInvalid+"count=? names=") + ": found 1, no row",
		astcensus.Key("internal/auth/x/x.go", "svc.planted", callsWarnInvalid+"count=? names=?,EnvB") + ": found 1, no row",
		astcensus.Key("internal/auth/x/x.go", "svc.planted", namesIgnoredMetric) + ": found 2, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

// plantedUsersOwnedRules are the census rules with the floors of floors (0 for a root it does not name).
func plantedUsersOwnedRules(floors map[string]int) []astcensus.Rule {
	rules := slices.Clone(usersOwnedCensusRules)
	for i := range rules {
		rules[i].MinFiles = floors[rules[i].Dirs[0]]
	}
	return rules
}

func plantUsersOwnedTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for rel, source := range files {
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(source), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func TestOwnedSwitchCounterCensusNamesEveryReferenceForm(t *testing.T) {
	const notCalled = callsWarnInvalid + "count=? names=? (not called)"
	const called = callsWarnInvalid + "count=true names=EnvA"
	for _, tc := range []struct {
		name string
		src  string
		want []string
	}{
		{"selector method value", "func planted() { f := authconfig.WarnInvalidOwnedSwitches; f(l) }", []string{notCalled + ": found 1, no row"}},
		{"selector passed value", "func planted() { use(authconfig.WarnInvalidOwnedSwitches) }", []string{notCalled + ": found 1, no row"}},
		{"unqualified method value", "func planted() { f := WarnInvalidOwnedSwitches; f(l) }", []string{notCalled + ": found 1, no row"}},
		{"unqualified passed value", "func planted() { use(WarnInvalidOwnedSwitches) }", []string{notCalled + ": found 1, no row"}},
		{"two values", "func planted() { use(WarnInvalidOwnedSwitches); use(authconfig.WarnInvalidOwnedSwitches) }", []string{notCalled + ": found 2, no row"}},
		{"call and value", "func planted() {\n\tauthconfig.WarnInvalidOwnedSwitches(l, logger, true, authconfig.EnvA)\n\tuse(authconfig.WarnInvalidOwnedSwitches)\n}",
			[]string{notCalled + ": found 1, no row", called + ": found 1, no row"}},
		{"call control", "func planted() { authconfig.WarnInvalidOwnedSwitches(l, logger, true, authconfig.EnvA) }", []string{called + ": found 1, no row"}},
		{"declaration control", "func WarnInvalidOwnedSwitches() {}", nil},
		{"method declaration control", "func (s svc) WarnInvalidOwnedSwitches() {}", nil},
		{"keyed field control", "var _ = T{WarnInvalidOwnedSwitches: nil}", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := plantUsersOwnedTree(t, map[string]string{"internal/auth/x/x.go": "package x\n\n" + tc.src + "\n"})
			problems, err := usersOwnedProblems(root, plantedUsersOwnedRules(nil)[:1], matchOwnedSwitchCounter, nil)
			if err != nil {
				t.Fatal(err)
			}
			for i, w := range tc.want {
				tc.want[i] = astcensus.Key("internal/auth/x/x.go", "planted", w[:strings.LastIndex(w, ": found")]) + w[strings.LastIndex(w, ": found"):]
			}
			slices.Sort(tc.want)
			if !slices.Equal(problems, tc.want) && !(len(problems) == 0 && len(tc.want) == 0) {
				t.Fatalf("problems = %q, want exactly %q", problems, tc.want)
			}
		})
	}
}

func TestUsersOwnedCensusesLookThroughParentheses(t *testing.T) {
	const called = callsWarnInvalid + "count=true names=EnvA,EnvB"
	for _, tc := range []struct {
		name, src, kind string
		match           func(*ast.File, []ast.Node) []string
		found           int
	}{
		{"parenthesized session base control", "_ = (session).ErrNotOwned", "", matchNotOwnedName, 0},
		{"doubly parenthesized session base control", "_ = ((session)).ErrNotOwned", "", matchNotOwnedName, 0},
		{"parenthesized other base", "_ = (other).ErrNotOwned", notOwnedName + "ErrNotOwned", matchNotOwnedName, 1},
		{"plain session base control", "_ = session.ErrNotOwned", "", matchNotOwnedName, 0},
		{"parenthesized selector callee", "(authconfig.WarnInvalidOwnedSwitches)(l, logger, true, authconfig.EnvA, authconfig.EnvB)", called,
			matchOwnedSwitchCounter, 1},
		{"parenthesized unqualified callee", "(WarnInvalidOwnedSwitches)(l, logger, true, authconfig.EnvA, authconfig.EnvB)", called,
			matchOwnedSwitchCounter, 1},
		{"parenthesized receiver", "(authconfig).WarnInvalidOwnedSwitches(l, logger, true, authconfig.EnvA, authconfig.EnvB)", called,
			matchOwnedSwitchCounter, 1},
		{"parenthesized count argument", "authconfig.WarnInvalidOwnedSwitches(l, logger, (true), authconfig.EnvA, authconfig.EnvB)", called,
			matchOwnedSwitchCounter, 1},
		{"parenthesized name arguments", "authconfig.WarnInvalidOwnedSwitches(l, logger, true, (authconfig.EnvA), ((authconfig.EnvB)))", called,
			matchOwnedSwitchCounter, 1},
		{"plain call control", "authconfig.WarnInvalidOwnedSwitches(l, logger, true, authconfig.EnvA, authconfig.EnvB)", called,
			matchOwnedSwitchCounter, 1},
		{"parenthesized other callee control", "(authconfig.WarnOther)(l, logger, true, authconfig.EnvA)", "", matchOwnedSwitchCounter, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := plantUsersOwnedTree(t, map[string]string{
				"internal/auth/x/x.go": "package x\n\nfunc planted() {\n\t" + tc.src + "\n}\n",
			})
			problems, err := usersOwnedProblems(root, plantedUsersOwnedRules(nil)[:1], tc.match, nil)
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			if tc.found > 0 {
				want = []string{astcensus.Key("internal/auth/x/x.go", "planted", tc.kind) + ": found " + strconv.Itoa(tc.found) + ", no row"}
			}
			if !slices.Equal(problems, want) {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}
