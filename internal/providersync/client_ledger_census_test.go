package providersync

import (
	"go/ast"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const clientDir = "internal/providersync/"

// A wire request that escapes the unit's request ledger is a request the
// estimate comparison never sees. It escapes when a route holds, builds or
// bypasses an HTTP client other than the unit's own: a second *HTTPClient on a
// handler, a client built with NewHTTPClient or as a literal, or a request sent
// through a client's Doer without HTTPClient.Do. The census lists every such
// place in the providersync sources; a new one fails until it is listed with
// the reason its requests reach the unit's ledger (or why it is not a unit).
// A field counts embedded or named; a type alias or defined type of HTTPClient
// counts as a site of its own, so a new name for the client cannot hide its uses.
// An alias declared outside internal/providersync is outside this rule.
var clientRule = astcensus.Rule{
	Dirs:     []string{"internal/providersync"},
	Skip:     func(rel string) bool { return strings.Contains(strings.TrimPrefix(rel, clientDir), "/") },
	MinFiles: 100,
	Match:    matchClientSite,
}

func clientTypeName(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.Ident:
		return x.Name
	case *ast.SelectorExpr:
		return clientTypeName(x.X) + "." + x.Sel.Name
	case *ast.StarExpr:
		return clientTypeName(x.X)
	case *ast.ParenExpr:
		return clientTypeName(x.X)
	}
	return ""
}

const providerFoundationPath = "github.com/full-chaos/dev-health-ops/internal/providerfoundation"

// isHTTPClientType reads the type under every name the file gives the providerfoundation import, so a renamed
// import, a second import name and a parenthesized type are the client too.
func isHTTPClientType(f *ast.File, e ast.Expr) bool {
	name := clientTypeName(e)
	if name == "HTTPClient" {
		return true
	}
	names, _ := astcensus.ImportNames(f, providerFoundationPath)
	for _, imported := range names {
		if name == imported+".HTTPClient" {
			return true
		}
	}
	return false
}

func matchClientSite(f *ast.File, stack []ast.Node) []string {
	switch x := stack[len(stack)-1].(type) {
	case *ast.TypeSpec:
		structType, ok := x.Type.(*ast.StructType)
		if !ok {
			if isHTTPClientType(f, x.Type) {
				return []string{"alias " + x.Name.Name}
			}
			return nil
		}
		var kinds []string
		for _, field := range structType.Fields.List {
			if !isHTTPClientType(f, field.Type) {
				continue
			}
			if len(field.Names) == 0 {
				kinds = append(kinds, "field "+x.Name.Name+".HTTPClient")
			}
			for _, name := range field.Names {
				kinds = append(kinds, "field "+x.Name.Name+"."+name.Name)
			}
		}
		return kinds
	case *ast.CompositeLit:
		if isHTTPClientType(f, x.Type) {
			return []string{"literal HTTPClient"}
		}
	case *ast.CallExpr:
		name := clientTypeName(x.Fun)
		if strings.HasSuffix(name, "NewHTTPClient") {
			return []string{"call NewHTTPClient"}
		}
		if strings.HasSuffix(name, ".Doer.Do") {
			return []string{"call " + name}
		}
	}
	return nil
}

// Every place providersync holds, builds or bypasses an HTTP client, with the
// reason its requests are in the unit's ledger or why there is no unit.
var listedClientSites = map[string]astcensus.Row{
	astcensus.Key(clientDir+"github_tests_artifact_prefetch.go", "<decl>", "field githubTestsArtifactPrefetcher.base"): {
		Count: 1, Why: "the unit client under the walk's counting doer: the prefetch's own counting doer wraps its Doer on a copy of the unit client that keeps its Ledger and the walk's context (TestGitHubTestsPrefetchEmissionsEqualTheSerialWalk: the unit ledger equals the serial walk's)",
	},
	astcensus.Key(clientDir+"github_tests_artifact_prefetch.go", "<decl>", "field githubTestsArtifactPrefetcher.client"): {
		Count: 1, Why: "the walk's own unit client: the prefetch downloads on a copy of it that keeps its Ledger and the walk's context (TestGitHubTestsPrefetchEmissionsEqualTheSerialWalk: the unit ledger equals the serial walk's)",
	},
	astcensus.Key(clientDir+"github_tests_chunked_route.go", "<decl>", "field githubTestsChunkWalk.baseClient"): {
		Count: 1, Why: "the unit client under the walk's counting doer: the caller's unit client, which only the artifact prefetch uses, under a counting doer of its own (TestGitHubTestsPrefetchEmissionsEqualTheSerialWalk: the unit ledger equals the serial walk's)",
	},
	astcensus.Key(clientDir+"github_tests_chunked_route.go", "<decl>", "field githubTestsChunkWalk.client"): {
		Count: 1, Why: "the unit client under the walk's counting doer: the copy of the unit client, Ledger kept, whose Doer counts every wire attempt of the walk into cursor.Requests (TestGitHubTestsChunkRouteCountsFailedAndRetriedAttempts)",
	},
	astcensus.Key(clientDir+"jira_atlassian_route.go", "<decl>", "field JiraAtlassianRouteHandler.GraphQLClient"): {
		Count: 1, Why: "second client of a unit route: the route gives its copy the unit client's Ledger (TestJiraAtlassianRouteCountsTheGraphQLClientsRequestsInTheUnitLedger)",
	},
	astcensus.Key(clientDir+"github_team_catalog_route.go", "<decl>", "field GitHubTeamCatalogRouteHandler.Client"): {
		Count: 1, Why: "post-sync team import service, not a sync unit: no unit ledger exists",
	},
	astcensus.Key(clientDir+"linear_absence.go", "<decl>", "field LinearAbsenceProver.Client"): {
		Count: 1, Why: "absence lookup of the team import, not a sync unit: no unit ledger exists",
	},
	astcensus.Key(clientDir+"membership_absence.go", "<decl>", "field githubMembershipAbsence.client"): {
		Count: 1, Why: "absence lookup of the team import, not a sync unit: no unit ledger exists",
	},
	astcensus.Key(clientDir+"membership_absence.go", "<decl>", "field gitlabMembershipAbsence.client"): {
		Count: 1, Why: "absence lookup of the team import, not a sync unit: no unit ledger exists",
	},
	astcensus.Key(clientDir+"ownership_absence.go", "<decl>", "field githubRepoGrantAbsence.client"): {
		Count: 1, Why: "absence lookup of the ownership derivation, not a sync unit: no unit ledger exists",
	},
	astcensus.Key(clientDir+"ownership_absence.go", "<decl>", "field githubTeamAbsence.client"): {
		Count: 1, Why: "absence lookup of the ownership derivation, not a sync unit: no unit ledger exists",
	},
	astcensus.Key(clientDir+"ownership_absence.go", "<decl>", "field gitlabGroupProjectAbsence.client"): {
		Count: 1, Why: "absence lookup of the ownership derivation, not a sync unit: no unit ledger exists",
	},
	astcensus.Key(clientDir+"ownership_absence.go", "<decl>", "field gitlabTeamAbsence.client"): {
		Count: 1, Why: "absence lookup of the ownership derivation, not a sync unit: no unit ledger exists",
	},
	astcensus.Key(clientDir+"ownership_absence.go", "<decl>", "field jiraProjectAbsence.client"): {
		Count: 1, Why: "absence lookup of the ownership derivation, not a sync unit: no unit ledger exists",
	},
}

func TestEveryClientAProvidersyncRouteHoldsBuildsOrBypassesIsListed(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, clientRule, listedClientSites)
}

// A second client added to a route without the ledger is a site the census
// reports: the scanner finds each shape, so the listed set above fails on it.
func TestTheCensusFindsASecondClientAClientBuiltByARouteAndADoerBypass(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "internal", "providersync")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	src := `package providersync

import "github.com/full-chaos/dev-health-ops/internal/providerfoundation"

type newRouteHandler struct {
	SecondaryClient *providerfoundation.HTTPClient
	*providerfoundation.HTTPClient
}

type clientAlias = providerfoundation.HTTPClient

type clientDefined providerfoundation.HTTPClient

func (h newRouteHandler) Collect(client *providerfoundation.HTTPClient) {
	own, _ := providerfoundation.NewHTTPClient("x", "https://x.test", nil, nil, providerfoundation.RetryPolicy{}, nil)
	_ = &providerfoundation.HTTPClient{}
	_, _ = client.Doer.Do(nil)
	_ = own
}
`
	if err := os.WriteFile(filepath.Join(dir, "planted.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := clientRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{
		astcensus.Key(clientDir+"planted.go", "newRouteHandler.Collect", "call NewHTTPClient"),
		astcensus.Key(clientDir+"planted.go", "newRouteHandler.Collect", "call client.Doer.Do"),
		astcensus.Key(clientDir+"planted.go", "newRouteHandler.Collect", "literal HTTPClient"),
		astcensus.Key(clientDir+"planted.go", "<decl>", "field newRouteHandler.SecondaryClient"),
		astcensus.Key(clientDir+"planted.go", "<decl>", "field newRouteHandler.HTTPClient"),
		astcensus.Key(clientDir+"planted.go", "<decl>", "alias clientAlias"),
		astcensus.Key(clientDir+"planted.go", "<decl>", "alias clientDefined"),
	}
	if len(problems) != len(keys) {
		t.Fatalf("problems = %q, want exactly %d", problems, len(keys))
	}
	for _, key := range keys {
		found := false
		for _, problem := range problems {
			found = found || strings.Contains(problem, key)
		}
		if !found {
			t.Errorf("no problem names %q in %q", key, problems)
		}
	}
}

// A respelled HTTPClient is still the client: a renamed import of providerfoundation and a parenthesized
// type name each reach every form the census counts (alias, defined type, embedded field, named field).
func TestTheCensusFindsARenamedImportAndAParenthesizedHTTPClient(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "internal", "providersync")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	sources := []struct{ name, src string }{
		{"renamed.go", `package providersync

import pf "github.com/full-chaos/dev-health-ops/internal/providerfoundation"

type renamedAlias = pf.HTTPClient

type renamedDefined pf.HTTPClient

type renamedEmbed struct {
	*pf.HTTPClient
}

type renamedNamed struct {
	Second *pf.HTTPClient
}
`},
		{"parenthesized.go", `package providersync

import "github.com/full-chaos/dev-health-ops/internal/providerfoundation"

type parenAlias = (providerfoundation.HTTPClient)

type parenDefined (*providerfoundation.HTTPClient)

type parenNamed struct {
	Second (*providerfoundation.HTTPClient)
}
`},
	}
	for _, source := range sources {
		if err := os.WriteFile(filepath.Join(dir, source.name), []byte(source.src), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rule := clientRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{
		astcensus.Key(clientDir+"renamed.go", "<decl>", "alias renamedAlias"),
		astcensus.Key(clientDir+"renamed.go", "<decl>", "alias renamedDefined"),
		astcensus.Key(clientDir+"renamed.go", "<decl>", "field renamedEmbed.HTTPClient"),
		astcensus.Key(clientDir+"renamed.go", "<decl>", "field renamedNamed.Second"),
		astcensus.Key(clientDir+"parenthesized.go", "<decl>", "alias parenAlias"),
		astcensus.Key(clientDir+"parenthesized.go", "<decl>", "alias parenDefined"),
		astcensus.Key(clientDir+"parenthesized.go", "<decl>", "field parenNamed.Second"),
	}
	if len(problems) != len(keys) {
		t.Fatalf("problems = %q, want exactly %d", problems, len(keys))
	}
	for _, key := range keys {
		found := false
		for _, problem := range problems {
			found = found || strings.Contains(problem, key)
		}
		if !found {
			t.Errorf("no problem names %q in %q", key, problems)
		}
	}
}

// A second import name of providerfoundation in one file is the client too: a site under the second name counts.
func TestTheCensusFindsAClientUnderASecondImportName(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "internal", "providersync")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	src := `package providersync

import (
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	second "github.com/full-chaos/dev-health-ops/internal/providerfoundation"
)

type secondAlias = second.HTTPClient

type secondNamed struct {
	Client *second.HTTPClient
}

func secondLiteral() {
	_ = &second.HTTPClient{}
	_ = providerfoundation.RetryPolicy{}
}
`
	if err := os.WriteFile(filepath.Join(dir, "second.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := clientRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{
		astcensus.Key(clientDir+"second.go", "<decl>", "alias secondAlias"),
		astcensus.Key(clientDir+"second.go", "<decl>", "field secondNamed.Client"),
		astcensus.Key(clientDir+"second.go", "secondLiteral", "literal HTTPClient"),
	}
	if len(problems) != len(keys) {
		t.Fatalf("problems = %q, want exactly %d", problems, len(keys))
	}
	for _, key := range keys {
		found := false
		for _, problem := range problems {
			found = found || strings.Contains(problem, key)
		}
		if !found {
			t.Errorf("no problem names %q in %q", key, problems)
		}
	}
}
