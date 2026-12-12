package providerfoundation

import (
	"go/ast"
	"go/types"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const foundationDir = "internal/providerfoundation"

// A request sent without HTTPClient.Do or DoUnauthenticated is a wire request
// the unit's request ledger never counts. The census lists every Do call in the
// package's sources and what it is; a new one fails until it is listed.
var doRule = astcensus.Rule{
	Dirs: []string{foundationDir},
	Skip: func(rel string) bool {
		return strings.Contains(strings.TrimPrefix(rel, foundationDir+"/"), "/")
	},
	MinFiles: 25,
	Match:    matchDoCall,
}

func matchDoCall(_ *ast.File, stack []ast.Node) []string {
	call, ok := stack[len(stack)-1].(*ast.CallExpr)
	if !ok {
		return nil
	}
	if sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr); ok && sel.Sel.Name == "Do" {
		return []string{"call " + types.ExprString(ast.Unparen(sel.X)) + ".Do"}
	}
	return nil
}

var listedDoSites = map[string]astcensus.Row{
	astcensus.Key(foundationDir+"/http.go", "HTTPClient.doRequest", "call guarded.Do"): {
		Count: 1, Why: "HTTPClient.Do: counted per attempt, redirect hops counted by the per-call guard",
	},
	astcensus.Key(foundationDir+"/http.go", "HTTPClient.doUnauthenticated", "call counting.Do"): {
		Count: 1, Why: "HTTPClient.DoUnauthenticated: counted, redirect hops counted by the per-call hook",
	},
	astcensus.Key(foundationDir+"/http.go", "HTTPClient.DoRoute", "call c.Do"): {
		Count: 2, Why: "HTTPClient.DoRoute: goes through HTTPClient.Do",
	},
	astcensus.Key(foundationDir+"/budget.go", "valkeyReservation.Release", "call r.once.Do"): {
		Count: 1, Why: "sync.Once, not a request",
	},
	astcensus.Key(foundationDir+"/budget.go", "ValkeyBackoffGate.Wait", "call g.Client.Do"): {
		Count: 1, Why: "Valkey command, not a provider request",
	},
	astcensus.Key(foundationDir+"/clients.go", "GitHubAppAuth.installationToken", "call httpguard.NoRedirectsDoer(a.doer).Do"): {
		Count: 1, Why: "credential exchange (GitHub App installation token): an auth endpoint call outside the unit's route families",
	},
	astcensus.Key(foundationDir+"/clients.go", "PagerDutyClientCredentialsAuth.accessToken", "call httpguard.NoRedirectsDoer(a.doer).Do"): {
		Count: 1, Why: "credential exchange (PagerDuty OAuth client-credentials token): an auth endpoint call outside the unit's route families",
	},
	astcensus.Key(foundationDir+"/pagerduty_oauth.go", "PagerDutyOAuthHydrator.refreshTokens", "call pagerDutyFormClient(h.Doer, 45 * time.Second).Do"): {
		Count: 1, Why: "credential exchange (OAuth) outside the unit's route families",
	},
	astcensus.Key(foundationDir+"/pagerduty_oauth_callback.go", "postPagerDutyTokenForm", "call pagerDutyFormClient(doer, 10 * time.Second).Do"): {
		Count: 1, Why: "credential exchange (OAuth) outside the unit's route families",
	},
	astcensus.Key(foundationDir+"/pagerduty_oauth_revoke.go", "RevokePagerDutyOAuthToken", "call pagerDutyFormClient(doer, 10 * time.Second).Do"): {
		Count: 1, Why: "credential revoke (OAuth) outside the unit's route families",
	},
	astcensus.Key(foundationDir+"/pagerduty_credential_validation.go", "pagerDutyDo", "call client.Do"): {
		Count: 1, Why: "credential validation read of a connection test, not a sync unit",
	},
}

func TestEveryDoCallOfTheProviderFoundationIsListed(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	_, files, err := astcensus.Scan(root, doRule)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("files read: %d", files)
	astcensus.Check(t, root, doRule, listedDoSites)
}

func TestTheDoCensusFindsARequestSentAroundTheClient(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, filepath.FromSlash(foundationDir))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	src := `package providerfoundation

func sendAround(c *HTTPClient) { _, _ = c.Doer.Do(nil); _, _ = c.Do(nil, "GET", "/x", nil) }
`
	if err := os.WriteFile(filepath.Join(dir, "new_path.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := doRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{
		astcensus.Key(foundationDir+"/new_path.go", "sendAround", "call c.Doer.Do"),
		astcensus.Key(foundationDir+"/new_path.go", "sendAround", "call c.Do"),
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

func TestTheDoCensusSeesThroughParentheses(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, filepath.FromSlash(foundationDir))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	src := `package providerfoundation

func parenCallee(c *HTTPClient)   { _, _ = (c.Doer.Do)(nil) }
func parenReceiver(c *HTTPClient) { _, _ = (c.Doer).Do(nil) }
func parenBoth(c *HTTPClient)     { _, _ = ((c.Doer).Do)(nil) }
`
	if err := os.WriteFile(filepath.Join(dir, "new_path.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := doRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, fn := range []string{"parenCallee", "parenReceiver", "parenBoth"} {
		key := astcensus.Key(foundationDir+"/new_path.go", fn, "call c.Doer.Do")
		found := false
		for _, problem := range problems {
			found = found || strings.Contains(problem, key)
		}
		if !found {
			t.Errorf("no problem names %q in %q", key, problems)
		}
	}
}
