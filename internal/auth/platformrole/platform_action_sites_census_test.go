package platformrole

import (
	"bufio"
	"go/ast"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
)

const (
	decidesBy    = "decides by "
	readsTheFlag = "a deciding site still reads the superuser flag: "
)

type platformActionSite struct {
	file, function, action, origin string
	count                          int
}

func (s platformActionSite) key() string {
	return astcensus.Key(s.file, s.function, decidesBy+s.action)
}

// readsTheTargetsFlag are mix rows that also read a flag, but the flag of the
// one they act on (a fact about the target), never the caller's power.
var readsTheTargetsFlag = map[string]bool{
	"internal/auth/authapi/provisioning.go\tprovisioningHandlers.targetsRule": true,
}

var actionTakingCalls = map[string]bool{
	"Holds": true, "WrapPlatform": true, "WrapPlatformDeny": true, "WrapAdminOr": true, "BodyFirstPlatform": true, "BodyFirstAdminOr": true,
	"bodyFirstPlatform": true, "bodyFirstAdminOr": true,
	"HoldsPlatform": true,
}

// actionLastCalls name their action in the last argument: policy.HoldsPlatform(ctx, user, action).
var actionLastCalls = map[string]bool{"HoldsPlatform": true}

// matchPlatformAction finds, inside a function, a call that names a platform
// action: x.Holds(<ActionAdmin*|actionAdmin*|rule.ActionAdmin*>). Its kind
// carries the action.
func matchPlatformAction(_ *ast.File, stack []ast.Node) []string {
	call, ok := stack[len(stack)-1].(*ast.CallExpr)
	if !ok || len(call.Args) == 0 {
		return nil
	}
	// A decision names its action in the first argument: a Holds call, or a platform
	// wrap of a route (WrapPlatform, WrapAdminOr and the body-first forms).
	sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !ok || !actionTakingCalls[sel.Sel.Name] || (sel.Sel.Name == "Holds" && len(call.Args) != 1) {
		return nil
	}
	if !slices.ContainsFunc(stack, func(n ast.Node) bool { _, ok := n.(*ast.FuncDecl); return ok }) {
		return nil
	}
	name := ""
	actionArg := call.Args[0]
	if actionLastCalls[sel.Sel.Name] {
		actionArg = call.Args[len(call.Args)-1]
	}
	switch arg := ast.Unparen(actionArg).(type) {
	case *ast.Ident:
		name = arg.Name
	case *ast.SelectorExpr:
		name = arg.Sel.Name
	}
	trimmed := strings.TrimPrefix(strings.TrimPrefix(name, "Action"), "action")
	if trimmed == name || !strings.HasPrefix(trimmed, "Admin") {
		return nil
	}
	return []string{decidesBy + "admin." + strings.ToLower(strings.TrimPrefix(trimmed, "Admin"))}
}

// TestEveryPlatformActionSiteIsListed is the census of the sites that decide
// by an explicit platform action: each is listed with its action and its count
// of calls, every action is a platform action of the catalog, and a site that
// stood in for organization power (a mix row) no longer reads the superuser
// flag.
func TestEveryPlatformActionSiteIsListed(t *testing.T) {
	sites := readPlatformActionSites(t)
	rows := map[string]astcensus.Row{}
	for _, site := range sites {
		rows[site.key()] = astcensus.Row{Count: site.count, Why: site.origin}
	}
	checkSuperuserCensus(t, superuserCensusRule(matchPlatformAction), rows, "update testdata/platform_action_sites.tsv")
	for _, p := range platformActionRowProblems(sites, readSuperuserSites(t)) {
		t.Error(p)
	}
	mixes := map[string]bool{}
	for _, site := range sites {
		if _, err := strconv.Atoi(site.origin); err == nil {
			mixes[site.origin] = true
		}
	}
	for i := 1; i <= 9; i++ {
		if i == 2 {
			// Mix 2, the permission list GET /auth/me sent to web, is retired (CHAOS-13585): no site decides it any more.
			continue
		}
		if !mixes[strconv.Itoa(i)] {
			t.Errorf("mix site %d has no platform action row", i)
		}
	}
}

// platformActionRowProblems lists, sorted, the sites whose action is not a platform action of the catalog and the
// deciding sites that are flagged (read the superuser flag).
func platformActionRowProblems(sites []platformActionSite, flagged map[string]bool) []string {
	var problems []string
	for _, site := range sites {
		if !rule.PlatformOf(site.action).Has(site.action) {
			problems = append(problems, "not a platform action of the catalog: "+site.key())
		}
		if flagged[site.file+"\t"+site.function] && !readsTheTargetsFlag[site.file+"\t"+site.function] {
			problems = append(problems, readsTheFlag+site.key())
		}
	}
	sort.Strings(problems)
	return problems
}

// readPlatformActionSites reads testdata/platform_action_sites.tsv, rows of
// file, function, action, count and origin.
func readPlatformActionSites(t *testing.T) []platformActionSite {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", "platform_action_sites.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	var sites []platformActionSite
	seen := map[string]bool{}
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Split(line, "\t")
		if len(fields) != 5 || fields[4] == "" {
			t.Fatalf("platform_action_sites.tsv: %q is not file, function, action, count, origin", line)
		}
		n, err := strconv.Atoi(fields[3])
		if err != nil || n < 1 {
			t.Fatalf("platform_action_sites.tsv: %q: count must be a positive number", line)
		}
		site := platformActionSite{file: fields[0], function: fields[1], action: fields[2], origin: fields[4], count: n}
		if seen[site.key()] {
			t.Fatalf("platform_action_sites.tsv: %s listed twice", site.key())
		}
		seen[site.key()] = true
		sites = append(sites, site)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return sites
}

// platformActionFound scans root as the census does.
func platformActionFound(t *testing.T, root string) map[string]int {
	t.Helper()
	r := superuserCensusRule(matchPlatformAction)
	r.MinFiles = 0
	found, _, err := astcensus.Scan(root, r)
	if err != nil {
		t.Fatal(err)
	}
	return found
}

// sitesOf is the platform action sites of census keys, as rows that list them would be.
func sitesOf(found map[string]int) []platformActionSite {
	var sites []platformActionSite
	for key, n := range found {
		file, function, kind := splitCensusKey(key)
		sites = append(sites, platformActionSite{file: file, function: function, action: strings.TrimPrefix(kind, decidesBy), origin: "handler", count: n})
	}
	return sites
}

func TestPlatformActionCensusNamesAPlantedSite(t *testing.T) {
	const decides = "\tp.Holds(ActionAdminOrgs)\n"
	const planted = "package x\n\nvar early = p.Holds(ActionAdminOrgs)\n\nfunc (s *svc[K, V]) planted() {\n" + decides +
		"\tp.Holds(rule.ActionAdminBilling)\n\tgo func() { _ = q.WrapPlatform(actionAdminUsers, h) }()\n" +
		"\tpolicy.HoldsPlatform(ctx, u, rule.ActionAdminOrgs)\n\tp.Holds(ActionAdminOrgs, extra)\n\tp.Holds(ActionOrgRead)\n" +
		"\tp.Holds(AdminOrgs)\n\tp.Other(ActionAdminOrgs)\n\tHolds(ActionAdminOrgs)\n\tp.Holds()\n\tp.WrapPlatform(h, ActionAdminOrgs)\n}\n"
	root := plantSuperuserTree(t, map[string]string{
		"internal/x/x.go":          planted,
		"internal/x/testdata/t.go": "package t\n\nfunc plantedData() {\n" + decides + "}\n",
		"internal/x/x_test.go":     "package x\n\nfunc plantedTest() {\n" + decides + "}\n",
		"cmd/c/main.go":            "package main\n\nfunc main() {\n" + decides + decides + "}\n",
		"other/o.go":               "package other\n\nfunc outside() {\n" + decides + "}\n",
	})
	census := superuserCensusRule(matchPlatformAction)
	census.MinFiles = 0
	orgs := decidesBy + "admin.orgs"
	rows := map[string]astcensus.Row{
		astcensus.Key("cmd/c/main.go", "main", orgs): {
			Count: 1, Why: "route",
		},
		astcensus.Key("internal/x/x.go", "svc.planted", decidesBy+"admin.billing"): {
			Count: 1, Why: "handler",
		},
		astcensus.Key("internal/x/gone.go", "gone", orgs): {
			Count: 1, Why: "4",
		},
	}
	problems, err := astcensus.CheckProblems(root, census, rows)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key("cmd/c/main.go", "main", orgs) + ": found 2, row says 1",
		astcensus.Key("internal/x/gone.go", "gone", orgs) + ": row (4) matches no site",
		astcensus.Key("internal/x/testdata/t.go", "plantedData", orgs) + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "svc.planted", orgs) + ": found 2, no row",
		astcensus.Key("internal/x/x.go", "svc.planted", decidesBy+"admin.users") + ": found 1, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

// The cross-check joins a deciding method to its read of the flag whatever the form of its receiver: both censuses
// name it by astcensus.FuncName, so a method of a two-parameter or a parenthesized receiver is reported as one of a
// plain receiver is, and a function that shares its name is not taken for it.
func TestTheCrossCheckJoinsADecidingMethodOfEveryReceiverForm(t *testing.T) {
	const planted = "package x\n\n" +
		"func (s *svc[K, V]) decideTwo(u U) {\n\t_ = u.IsSuperuser\n\tp.Holds(ActionAdminOrgs)\n}\n\n" +
		"func (s (*svc)) decideParen(u U) {\n\t_ = u.IsSuperuser\n\tp.Holds(rule.ActionAdminOrgs)\n}\n\n" +
		"func (s *svc[K]) decideOne(u U) {\n\t_ = u.IsSuperuser\n\tp.Holds(actionAdminOrgs)\n}\n\n" +
		"func (s *svc[K, V]) decideOnly() {\n\tp.Holds(ActionAdminOrgs)\n}\n\n" +
		"func (s (*svc)) readOnly(u U) {\n\t_ = u.IsSuperuser\n}\n\n" +
		"func (s *svc[K, V]) clash() {\n\tp.Holds(ActionAdminOrgs)\n}\n\n" +
		"func clash(u U) {\n\t_ = u.IsSuperuser\n}\n"
	root := plantSuperuserTree(t, map[string]string{"internal/x/x.go": planted, "cmd/c/main.go": "package main\n"})
	flagRule := superuserCensusRule(matchSuperuserRead)
	flagRule.MinFiles = 0
	flagFound, _, err := astcensus.Scan(root, flagRule)
	if err != nil {
		t.Fatal(err)
	}
	got := platformActionRowProblems(sitesOf(platformActionFound(t, root)), siteSet(flagFound))
	want := []string{
		readsTheFlag + astcensus.Key("internal/x/x.go", "svc.decideOne", decidesBy+"admin.orgs"),
		readsTheFlag + astcensus.Key("internal/x/x.go", "svc.decideParen", decidesBy+"admin.orgs"),
		readsTheFlag + astcensus.Key("internal/x/x.go", "svc.decideTwo", decidesBy+"admin.orgs"),
	}
	if !slices.Equal(got, want) {
		t.Fatalf("problems %q, want exactly %q", got, want)
	}
}

func TestPlatformActionCensusLooksThroughParentheses(t *testing.T) {
	orgs := decidesBy + "admin.orgs"
	for _, tc := range []struct {
		name, body, kind string
		found            int
	}{
		{"parenthesized Holds callee", "(p.Holds)(ActionAdminOrgs)", orgs, 1},
		{"parenthesized Holds receiver", "(p).Holds(ActionAdminOrgs)", orgs, 1},
		{"parenthesized action", "p.Holds((ActionAdminOrgs))", orgs, 1},
		{"parenthesized qualified action", "p.Holds((rule.ActionAdminOrgs))", orgs, 1},
		{"parenthesized last action", "policy.HoldsPlatform(ctx, u, (ActionAdminOrgs))", orgs, 1},
		{"parenthesized callee of a last action", "(policy.HoldsPlatform)(ctx, u, ActionAdminOrgs)", orgs, 1},
		{"parenthesized non-admin action control", "p.Holds((ActionOrgRead))", "", 0},
		{"parenthesized other callee control", "(p.Other)(ActionAdminOrgs)", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := plantSuperuserTree(t, map[string]string{
				"internal/x/x.go": "package x\n\nfunc planted() {\n\t" + tc.body + "\n}\n",
			})
			census := superuserCensusRule(matchPlatformAction)
			census.Dirs = []string{"internal"}
			census.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, census, nil)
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
