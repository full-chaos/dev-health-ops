package authapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"go/ast"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/auth/session"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// CHAOS-11207 (C3a): every human access token carries a session.v1 sid, so a
// web approver reference (whose sid web takes from that token) exists for every
// session class. The proof has three parts: every sign-in, refresh, org switch,
// delegated and compat path mints through Issuer with a Grant that names its
// session; Issuer refuses a Grant without one; and both minted tokens carry
// the wire form of that session.

// Login, social, enterprise SSO (SAML and OIDC share sso_session.go), refresh, org switch, go-api's session issue, the
// credential flows, delegated sessions and the compat routes build a Grant. A Grant without SessionID has no row, so a
// new mint path fails here until it names its session and gets a row.
const (
	grantCensusDir      = "internal/auth/authapi"
	grantNamesSession   = "builds a Grant with SessionID"
	grantWithoutSession = "builds a Grant without SessionID"
)

var grantRule = astcensus.Rule{
	Dirs:     []string{grantCensusDir},
	SkipDir:  func(rel string) bool { return rel != grantCensusDir },
	MinFiles: 60,
	Match:    matchGrantLiteral,
}

func matchGrantLiteral(_ *ast.File, stack []ast.Node) []string {
	lit, ok := stack[len(stack)-1].(*ast.CompositeLit)
	if !ok {
		return nil
	}
	if ident, ok := grantLiteralType(stack).(*ast.Ident); !ok || ident.Name != "Grant" {
		return nil
	}
	for _, elt := range lit.Elts {
		if kv, ok := elt.(*ast.KeyValueExpr); ok {
			if key, ok := kv.Key.(*ast.Ident); ok && key.Name == "SessionID" {
				return []string{grantNamesSession}
			}
		}
	}
	return []string{grantWithoutSession}
}

// grantLiteralType is the type of the literal at the top of stack; an elided one is the element type of its parent literal.
func grantLiteralType(stack []ast.Node) ast.Expr {
	lit := stack[len(stack)-1].(*ast.CompositeLit)
	if lit.Type != nil {
		return unwrapType(lit.Type, false)
	}
	parent, isKey := len(stack)-2, false
	if kv, ok := stack[parent].(*ast.KeyValueExpr); ok {
		parent, isKey = parent-1, kv.Key == lit
	}
	if _, ok := stack[parent].(*ast.CompositeLit); !ok {
		return nil
	}
	var elem ast.Expr
	switch t := grantLiteralType(stack[:parent+1]).(type) {
	case *ast.ArrayType:
		elem = t.Elt
	case *ast.MapType:
		elem = t.Value
		if isKey {
			elem = t.Key
		}
	}
	return unwrapType(elem, true)
}

// unwrapType is t without the parentheses around it and, for an element type (stars), the pointer: an elided literal of
// a *Grant element is a Grant.
func unwrapType(t ast.Expr, stars bool) ast.Expr {
	for {
		switch n := t.(type) {
		case *ast.ParenExpr:
			t = n.X
		case *ast.StarExpr:
			if !stars {
				return t
			}
			t = n.X
		default:
			return t
		}
	}
}

var grantSites = map[string]astcensus.Row{
	astcensus.Key("internal/auth/authapi/compat.go", "compatHandlers.compatRefresh", grantNamesSession): {
		Count: 1, Why: "compat refresh route mints for the session it rotates",
	},
	astcensus.Key("internal/auth/authapi/credentials.go", "credentialHandlers.changed", grantNamesSession): {
		Count: 1, Why: "credential flows mint for the session they issue",
	},
	astcensus.Key("internal/auth/authapi/delegated.go", "compatHandlers.delegatedTokens", grantNamesSession): {
		Count: 1, Why: "delegated sessions mint for their session record",
	},
	astcensus.Key("internal/auth/authapi/issue.go", "compatHandlers.issueSession", grantNamesSession): {
		Count: 1, Why: "go-api's session issue mints for the session it issues",
	},
	astcensus.Key("internal/auth/authapi/login.go", "compatHandlers.loginSucceeded", grantNamesSession): {
		Count: 1, Why: "local login mints for the session it issues",
	},
	astcensus.Key("internal/auth/authapi/refresh.go", "handlers.refresh", grantNamesSession): {
		Count: 1, Why: "refresh mints for the session it rotates",
	},
	astcensus.Key("internal/auth/authapi/social.go", "compatHandlers.socialSignedIn", grantNamesSession): {
		Count: 1, Why: "social sign-in mints for the session it issues",
	},
	astcensus.Key("internal/auth/authapi/sso_session.go", "SSOSessions.MintOIDC", grantNamesSession): {
		Count: 1, Why: "enterprise OIDC sign-in mints for the session the join stored",
	},
	astcensus.Key("internal/auth/authapi/sso_session.go", "SSOSessions.issue", grantNamesSession): {
		Count: 1, Why: "enterprise SSO sign-in mints for the session it issues",
	},
	astcensus.Key("internal/auth/authapi/switch_org.go", "switchOrgHandler.compatSwitchOrg", grantNamesSession): {
		Count: 1, Why: "org switch mints for the session it switches",
	},
}

func TestEveryProductionGrantNamesItsSession(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, grantRule, grantSites)
}

func TestGrantCensusNamesAPlantedGrant(t *testing.T) {
	root := t.TempDir()
	for rel, source := range map[string]string{
		"internal/auth/authapi/x.go":     "package authapi\n\nfunc plantedMint(id uuid.UUID) Grant {\n\treturn Grant{SessionID: id}\n}\n",
		"internal/auth/authapi/y.go":     "package authapi\n\nfunc plantedSessionless(id uuid.UUID) Grant {\n\treturn Grant{PrincipalID: id}\n}\n",
		"internal/auth/authapi/sub/z.go": "package sub\n\nfunc skipped(id uuid.UUID) Grant {\n\treturn Grant{PrincipalID: id}\n}\n",
	} {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(source), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	rule := grantRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key("internal/auth/authapi/x.go", "plantedMint", grantNamesSession) + ": found 1, no row",
		astcensus.Key("internal/auth/authapi/y.go", "plantedSessionless", grantWithoutSession) + ": found 1, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

func TestGrantCensusNamesAnElidedGrantLiteral(t *testing.T) {
	root := t.TempDir()
	rel := grantCensusDir + "/elided.go"
	path := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	source := `package authapi

func elidedSlice(id uuid.UUID) []Grant { return []Grant{{SessionID: id}, {PrincipalID: id}} }

func elidedArray(id uuid.UUID) [2]Grant { return [2]Grant{{SessionID: id}, {PrincipalID: id}} }

func elidedEllipsis(id uuid.UUID) [2]Grant { return [...]Grant{{SessionID: id}, {PrincipalID: id}} }

func elidedMapValue(id uuid.UUID) map[string]Grant {
	return map[string]Grant{"a": {SessionID: id}, "b": {PrincipalID: id}}
}

func elidedMapKey(id uuid.UUID) map[Grant]int { return map[Grant]int{{SessionID: id}: 1, {PrincipalID: id}: 2} }

func elidedPointer(id uuid.UUID) []*Grant { return []*Grant{{SessionID: id}, {PrincipalID: id}} }

func elidedNested(id uuid.UUID) [][]Grant { return [][]Grant{{{SessionID: id}, {PrincipalID: id}}} }

func otherSlice(id uuid.UUID) []Other { return []Other{{SessionID: id}} }

func otherMapValue(id uuid.UUID) map[Grant]Other { return map[Grant]Other{{PrincipalID: id}: {SessionID: id}} }
`
	if err := os.WriteFile(path, []byte(source), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := grantRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	for _, fn := range []string{
		"elidedSlice", "elidedArray", "elidedEllipsis", "elidedMapValue", "elidedMapKey", "elidedPointer", "elidedNested",
	} {
		want = append(want,
			astcensus.Key(rel, fn, grantNamesSession)+": found 1, no row",
			astcensus.Key(rel, fn, grantWithoutSession)+": found 1, no row",
		)
	}
	// The Grant key of otherMapValue counts; its Other value does not.
	want = append(want, astcensus.Key(rel, "otherMapValue", grantWithoutSession)+": found 1, no row")
	slices.Sort(want)
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

func TestIssuerRefusesAGrantWithoutASession(t *testing.T) {
	signer, _, _ := fileSigner(t)
	issuer := newEdDSAIssuer(t, signer, testAudience)
	if _, err := issuer.Tokens(context.Background(), Grant{PrincipalID: uuid.New()}); err == nil {
		t.Fatal("Tokens minted for a grant without a session")
	}
	if _, err := issuer.AccessContext(context.Background(), Grant{PrincipalID: uuid.New()}); err == nil {
		t.Fatal("AccessContext minted for a grant without a session")
	}
}

func TestBothMintedTokensCarryTheWireSid(t *testing.T) {
	signer, _, _ := fileSigner(t)
	issuer := newEdDSAIssuer(t, signer, testAudience)
	sid := uuid.New()
	tokens, err := issuer.Tokens(context.Background(), Grant{PrincipalID: uuid.New(), SessionID: sid})
	if err != nil {
		t.Fatal(err)
	}
	for name, compact := range map[string]string{"access": tokens.Access, "session": tokens.Session} {
		parts := strings.Split(compact, ".")
		if len(parts) != 3 {
			t.Fatalf("%s token is not compact", name)
		}
		raw, err := base64.RawURLEncoding.DecodeString(parts[1])
		if err != nil {
			t.Fatal(err)
		}
		var claims struct {
			Sid string `json:"sid"`
		}
		if err := json.Unmarshal(raw, &claims); err != nil || claims.Sid != session.WireSessionID(sid) {
			t.Fatalf("%s token sid %q; want %q", name, claims.Sid, session.WireSessionID(sid))
		}
	}
}

func TestGrantCensusLooksThroughParenthesizedTypes(t *testing.T) {
	root := t.TempDir()
	rel := grantCensusDir + "/paren.go"
	path := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	source := `package authapi

func parenSlice(id uuid.UUID) [](Grant) { return [](Grant){{SessionID: id}, {PrincipalID: id}} }

func parenPointer(id uuid.UUID) [](*Grant) { return [](*Grant){{SessionID: id}, {PrincipalID: id}} }

func pointerParen(id uuid.UUID) []*(Grant) { return []*(Grant){{SessionID: id}, {PrincipalID: id}} }

func parenArray(id uuid.UUID) [2](Grant) { return [2](Grant){{SessionID: id}, {PrincipalID: id}} }

func parenMapKey(id uuid.UUID) map[(Grant)]int { return map[(Grant)]int{{SessionID: id}: 1, {PrincipalID: id}: 2} }

func parenMapValue(id uuid.UUID) map[string](Grant) {
	return map[string](Grant){"a": {SessionID: id}, "b": {PrincipalID: id}}
}

func parenNested(id uuid.UUID) []([]Grant) { return []([]Grant){{{SessionID: id}, {PrincipalID: id}}} }

func parenOtherSlice(id uuid.UUID) [](Other) { return [](Other){{SessionID: id}} }
`
	if err := os.WriteFile(path, []byte(source), 0o644); err != nil {
		t.Fatal(err)
	}
	rule := grantRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	for _, fn := range []string{
		"parenSlice", "parenPointer", "pointerParen", "parenArray", "parenMapKey", "parenMapValue", "parenNested",
	} {
		want = append(want,
			astcensus.Key(rel, fn, grantNamesSession)+": found 1, no row",
			astcensus.Key(rel, fn, grantWithoutSession)+": found 1, no row",
		)
	}
	slices.Sort(want)
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}
