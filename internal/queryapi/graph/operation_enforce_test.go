package graph

import (
	"context"
	goast "go/ast"
	"os"
	"path/filepath"
	"testing"

	"github.com/99designs/gqlgen/graphql"
	"github.com/vektah/gqlparser/v2/ast"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/authctx"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/pepgate"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// Each root field runs with the scope decided for its key; a root with no decided scope keeps the request's.
func TestOperationEnforceHandsEachRootItsScope(t *testing.T) {
	scopes := map[string]pepgate.Scope{"Query.home": pepgate.Allowlist("22222222-2222-2222-2222-222222222222", []string{"acme/widgets"})}
	run := func(name string) authctx.Claims {
		ctx := authctx.WithClaims(context.Background(), authctx.Claims{OrgID: "22222222-2222-2222-2222-222222222222"})
		ctx = context.WithValue(ctx, rootScopesKey{}, scopes)
		ctx = graphql.WithOperationContext(ctx, &graphql.OperationContext{Operation: &ast.OperationDefinition{Operation: ast.Query}})
		// As gqlgen builds it: Object is the field's name.
		ctx = graphql.WithRootFieldContext(ctx, &graphql.RootFieldContext{Object: name, Field: graphql.CollectedField{Field: &ast.Field{Name: name}}})
		var seen authctx.Claims
		OperationEnforce{}.InterceptRootField(ctx, func(ctx context.Context) graphql.Marshaler {
			seen, _ = authctx.FromContext(ctx)
			return graphql.Null
		})
		return seen
	}
	if got := run("home"); got.Scope.Kind() != pepgate.KindAllowlist || len(got.Scope.RepoKeys()) != 1 {
		t.Fatalf("Query.home ran with scope kind %v keys %v, want the decided allowlist", got.Scope.Kind(), got.Scope.RepoKeys())
	}
	if got := run("pr"); got.Scope.Kind() != pepgate.KindNone {
		t.Fatalf("Query.pr ran with scope kind %v, want the request's (none)", got.Scope.Kind())
	}
}

// A refusal tells the ingress's RefusalStatus which kind it is, so /graphql and /query answer 503 for unavailable and
// the MCP listener 503 or 403; a deny keeps the guard's form.
func TestOperationEnforceRefusalSetsTheIngressStatus(t *testing.T) {
	for name, tc := range map[string]struct {
		refusal                EnforceRefusal
		code                   string
		unavailable, forbidden bool
	}{
		"deny":        {EnforceRefusal{Forbidden: true, Reason: "role_lacks_action"}, CodeForbidden, false, true},
		"unavailable": {EnforceRefusal{Reason: "pdp_unavailable"}, CodeAuthzUnavailable, true, false},
	} {
		t.Run(name, func(t *testing.T) {
			status := &RefusalStatus{}
			response := refusalResponse(WithRefusalStatus(context.Background(), status), &tc.refusal)
			if len(response.Errors) != 1 || response.Errors[0].Extensions["code"] != tc.code || response.Data != nil {
				t.Fatalf("response %+v, want one %s error and no data", response, tc.code)
			}
			if status.Unavailable() != tc.unavailable || status.Forbidden() != tc.forbidden {
				t.Fatalf("status unavailable=%t forbidden=%t, want %t %t", status.Unavailable(), status.Forbidden(), tc.unavailable, tc.forbidden)
			}
		})
	}
}

const claimsGraphDir = "internal/queryapi/graph"

const claimsOrgWriterKind = "writes the claims OrgID and hands the claims on"

var claimsOrgWriterRule = astcensus.Rule{
	Dirs:     []string{claimsGraphDir},
	SkipDir:  func(rel string) bool { return rel != claimsGraphDir },
	MinFiles: 15,
	Match:    matchClaimsOrgWriter,
}

func matchClaimsOrgWriter(_ *goast.File, stack []goast.Node) []string {
	fn, ok := stack[len(stack)-1].(*goast.FuncDecl)
	if !ok || fn.Body == nil {
		return nil
	}
	writes, hands := false, false
	goast.Inspect(fn.Body, func(n goast.Node) bool {
		switch node := n.(type) {
		case *goast.AssignStmt:
			for _, lhs := range node.Lhs {
				if sel, ok := lhs.(*goast.SelectorExpr); ok && sel.Sel.Name == "OrgID" {
					if base, ok := sel.X.(*goast.Ident); ok && base.Name == "claims" {
						writes = true
					}
				}
			}
		case *goast.CallExpr:
			if sel, ok := node.Fun.(*goast.SelectorExpr); ok && sel.Sel.Name == "WithClaims" {
				if pkg, ok := sel.X.(*goast.Ident); ok && pkg.Name == "authctx" {
					hands = true
				}
			}
		}
		return true
	})
	if writes && hands {
		return []string{claimsOrgWriterKind}
	}
	return nil
}

var claimsOrgWriters = map[string]astcensus.Row{
	astcensus.Key(claimsGraphDir+"/operation_org_guard.go", "OperationOrgGuard.InterceptOperation", claimsOrgWriterKind): {
		Count: 1, Why: "the org guard's superuser rebind: a verified, non-impersonating superuser named another org",
	},
}

// G16: the organization a resolver reads in is the request claims' OrgID. Only the org guard's superuser rebind and
// the decision (the scope's org on an enforced root) write it into the claims a resolver runs with: a function that
// sets a claims OrgID and hands the claims to authctx.WithClaims. A new writer is a new way to serve an org nobody
// decided; listed both ways.
func TestOnlyTheGuardAndTheDecisionWriteTheClaimsOrg(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, claimsOrgWriterRule, claimsOrgWriters)
}

func TestTheClaimsOrgCensusFindsANewWriter(t *testing.T) {
	root := t.TempDir()
	plants := map[string]string{
		"writer.go":         "func rebind(ctx context.Context, claims authctx.Claims) context.Context {\n\tclaims.OrgID = \"other\"\n\treturn authctx.WithClaims(ctx, claims)\n}\n",
		"closure_writer.go": "func rebindLater(ctx context.Context, claims authctx.Claims) context.Context {\n\tset := func() { claims.OrgID = \"other\" }\n\tset()\n\treturn authctx.WithClaims(ctx, claims)\n}\n",
		"write_only.go":     "func rename(claims authctx.Claims) authctx.Claims {\n\tclaims.OrgID = \"other\"\n\treturn claims\n}\n",
		"hand_only.go":      "func pass(ctx context.Context, claims authctx.Claims) context.Context {\n\treturn authctx.WithClaims(ctx, claims)\n}\n",
		"model/x.go":        "func rebind(ctx context.Context, claims authctx.Claims) context.Context {\n\tclaims.OrgID = \"other\"\n\treturn authctx.WithClaims(ctx, claims)\n}\n",
	}
	for name, body := range plants {
		path := filepath.Join(root, filepath.FromSlash(claimsGraphDir+"/"+name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("package graph\n\n"+body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rule := claimsOrgWriterRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{
		astcensus.Key(claimsGraphDir+"/writer.go", "rebind", claimsOrgWriterKind),
		astcensus.Key(claimsGraphDir+"/closure_writer.go", "rebindLater", claimsOrgWriterKind),
	}
	if len(problems) != len(keys) {
		t.Fatalf("problems = %q, want exactly %d", problems, len(keys))
	}
	for _, key := range keys {
		found := false
		for _, problem := range problems {
			found = found || problem == key+": found 1, no row"
		}
		if !found {
			t.Errorf("no problem %q in %q", key+": found 1, no row", problems)
		}
	}
}
