package policy

import (
	"go/ast"
	"go/token"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/auth/platformrole/rule"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// noActionPlatformRoute is a WrapPlatform row whose profile row names no action: the guard asks only the wrap's own
// platform question.
const noActionPlatformRoute = "GET /api/v1/admin/platform-question-probe/{probe_id}"

// platformQuestionHandler mounts the rows whose admin-cell answer is the wrap's platform question: the /admin/users
// rows (WrapAdminOr, no profile action) and a WrapPlatform row with no profile action.
func platformQuestionHandler(t *testing.T, enf *Enforcer) http.Handler {
	t.Helper()
	guard := NewGuard(routed(t, legacyStore(false, "member"), &fakeValidator{result: userClaims(nil)}), quiet())
	guard.SetEnforcer(enf)
	mux := http.NewServeMux()
	for pattern, level := range platformAdminGapRoutes {
		if level == Admin {
			mux.Handle(pattern, guard.WrapAdminOr(rule.ActionAdminUsers, echo))
		}
	}
	mux.Handle(noActionPlatformRoute, guard.WrapPlatform(rule.ActionAdminUsers, echo))
	return mux
}

func platformQuestionRoutes(t *testing.T) []string {
	t.Helper()
	rows := productionGoAPIRows(t)
	if _, ok := rows[noActionPlatformRoute]; ok {
		t.Fatalf("%s has a profile row: the probe must be a row with no action", noActionPlatformRoute)
	}
	routes := []string{noActionPlatformRoute}
	for pattern, level := range platformAdminGapRoutes {
		if level == Admin {
			routes = append(routes, pattern)
		}
	}
	return routes
}

// Admin cell on, no decision point client: the platform question has no client to ask. The answer is the no decision
// point 503 with its reason code and no Retry-After, because a retry cannot work until a deploy adds the client.
func TestPlatformQuestionWithNoDecisionPointCarriesTheReasonCode(t *testing.T) {
	unconfigured, err := NewEnforcer(EnforceConfig{Unconfigured: true, Rows: productionGoAPIRows(t), Switch: onFor("admin"), Logger: quiet()})
	if err != nil {
		t.Fatal(err)
	}
	for _, pattern := range platformQuestionRoutes(t) {
		t.Run(pattern, func(t *testing.T) {
			got := serveCell(platformQuestionHandler(t, unconfigured), pattern, cellBearer())
			if got.status != http.StatusServiceUnavailable || got.body != enforceNoDecisionPointBody || got.header.Get("Retry-After") != "" {
				t.Fatalf("no decision point: %d %q Retry-After %q, want 503 %q and no Retry-After",
					got.status, got.body, got.header.Get("Retry-After"), enforceNoDecisionPointBody)
			}
		})
	}
}

// A handler's own platform question (HoldsPlatform, the telemetry report) with no decision point client gives the
// same answer as the guard's.
func TestHandlerPlatformQuestionWithNoDecisionPointCarriesTheReasonCode(t *testing.T) {
	unconfigured, err := NewEnforcer(EnforceConfig{Unconfigured: true, Rows: productionGoAPIRows(t), Switch: onFor("admin"), Logger: quiet()})
	if err != nil {
		t.Fatal(err)
	}
	got := seamServe(seamHandler(t, legacyStore(true, "member"), userClaims(nil), unconfigured), http.MethodPost, "/api/v1/telemetry/opt-in")
	if got.status != http.StatusServiceUnavailable || got.body != enforceNoDecisionPointBody || got.header.Get("Retry-After") != "" {
		t.Fatalf("no decision point: %d %q Retry-After %q, want 503 %q and no Retry-After",
			got.status, got.body, got.header.Get("Retry-After"), enforceNoDecisionPointBody)
	}
}

// Admin cell on, a decision point that does not answer: the platform question keeps the PDP-down answer, a 503 with
// Retry-After, byte for byte.
func TestPlatformQuestionWithADeadDecisionPointKeepsTheRetryAnswer(t *testing.T) {
	for _, pattern := range platformQuestionRoutes(t) {
		t.Run(pattern, func(t *testing.T) {
			dead := newTestPDP(t, allowAll)
			deadEnforcer := productionEnforcer(t, dead, "admin")
			dead.kill()
			got := serveCell(platformQuestionHandler(t, deadEnforcer), pattern, cellBearer())
			if got.status != http.StatusServiceUnavailable || got.body != enforceUnavailableBody || got.header.Get("Retry-After") != enforceRetryAfter {
				t.Fatalf("dead PDP: %d %q Retry-After %q, want 503 %q Retry-After %s",
					got.status, got.body, got.header.Get("Retry-After"), enforceUnavailableBody, enforceRetryAfter)
			}
		})
	}
	dead := newTestPDP(t, allowAll)
	deadEnforcer := productionEnforcer(t, dead, "admin")
	dead.kill()
	got := seamServe(seamHandler(t, legacyStore(true, "member"), userClaims(nil), deadEnforcer), http.MethodPost, "/api/v1/telemetry/opt-in")
	if got.status != http.StatusServiceUnavailable || got.body != enforceUnavailableBody || got.header.Get("Retry-After") != enforceRetryAfter {
		t.Fatalf("handler question, dead PDP: %d %q Retry-After %q, want 503 %q Retry-After %s",
			got.status, got.body, got.header.Get("Retry-After"), enforceUnavailableBody, enforceRetryAfter)
	}
}

const noDecisionPointDir = "internal/api/policy"

const (
	noDecisionPointCopyKind = "copies the no decision point reason"
	noDecisionPointReadKind = "reads enforceNoDecisionPointReason"
)

var noDecisionPointReasonRule = astcensus.Rule{
	Dirs:     []string{noDecisionPointDir},
	SkipDir:  func(rel string) bool { return rel != noDecisionPointDir },
	MinFiles: 28,
	Match:    matchNoDecisionPointReason,
}

func matchNoDecisionPointReason(file *ast.File, stack []ast.Node) []string {
	switch n := stack[len(stack)-1].(type) {
	case *ast.BasicLit:
		if n.Kind != token.STRING {
			return nil
		}
		if text, err := strconv.Unquote(n.Value); err != nil || text != enforceNoDecisionPointReason {
			return nil
		}
		for i, outer := range stack {
			spec, ok := outer.(*ast.ValueSpec)
			if ok && specDeclares(spec, "enforceNoDecisionPointReason") && i >= 2 && stack[i-2] == ast.Node(file) {
				return nil
			}
		}
		return []string{noDecisionPointCopyKind}
	case *ast.Ident:
		if n.Name != "enforceNoDecisionPointReason" {
			return nil
		}
		if spec, ok := stack[len(stack)-2].(*ast.ValueSpec); ok && slices.Contains(spec.Names, n) {
			return nil
		}
		return []string{noDecisionPointReadKind}
	}
	return nil
}

func specDeclares(spec *ast.ValueSpec, name string) bool {
	for _, id := range spec.Names {
		if id.Name == name {
			return true
		}
	}
	return false
}

var noDecisionPointReasonSites = map[string]astcensus.Row{
	astcensus.Key(noDecisionPointDir+"/enforce.go", "writeEnforceRefusal", noDecisionPointReadKind): {
		Count: 1, Why: "the no decision point 503 sets the reason code from the constant",
	},
}

// The no decision point reason has one writer: the literal is only the constant, and only writeEnforceRefusal reads
// the constant.
func TestTheNoDecisionPointReasonHasOneWriter(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, noDecisionPointReasonRule, noDecisionPointReasonSites)
}

func TestTheNoDecisionPointReasonCensusFindsACopyAndASecondReader(t *testing.T) {
	literal := strconv.Quote(enforceNoDecisionPointReason)
	raw := "`" + enforceNoDecisionPointReason + "`"
	escaped := "\"\\x61" + enforceNoDecisionPointReason[1:] + "\""
	decl := "const enforceNoDecisionPointReason = " + literal + "\n"
	cases := []struct {
		name  string
		plant map[string]string
		keys  []string
	}{
		{
			name: "a copy and a second reader",
			plant: map[string]string{
				"reason.go": decl,
				"copy.go":   "func copyReason() string { return " + literal + " }\n",
				"reader.go": "func readReason() string { return enforceNoDecisionPointReason }\n",
			},
			keys: []string{
				astcensus.Key(noDecisionPointDir+"/copy.go", "copyReason", noDecisionPointCopyKind),
				astcensus.Key(noDecisionPointDir+"/reader.go", "readReason", noDecisionPointReadKind),
			},
		},
		{
			name: "a raw string copy",
			plant: map[string]string{
				"reason.go": decl,
				"copy.go":   "func copyReason() string { return " + raw + " }\n",
			},
			keys: []string{astcensus.Key(noDecisionPointDir+"/copy.go", "copyReason", noDecisionPointCopyKind)},
		},
		{
			name: "an escaped copy",
			plant: map[string]string{
				"reason.go": decl,
				"copy.go":   "func copyReason() string { return " + escaped + " }\n",
			},
			keys: []string{astcensus.Key(noDecisionPointDir+"/copy.go", "copyReason", noDecisionPointCopyKind)},
		},
		{
			name: "a local const of the name holding the text",
			plant: map[string]string{
				"reason.go": decl,
				"local.go":  "func localReason() string {\n\tconst enforceNoDecisionPointReason = " + literal + "\n\treturn \"\"\n}\n",
			},
			keys: []string{astcensus.Key(noDecisionPointDir+"/local.go", "localReason", noDecisionPointCopyKind)},
		},
		{
			name: "a package read beside a local const",
			plant: map[string]string{
				"reason.go": decl,
				"local.go":  "func localReason() string {\n\tconst enforceNoDecisionPointReason = \"local\"\n\treturn \"\"\n}\n",
				"reader.go": "func readReason() string { return enforceNoDecisionPointReason }\n",
			},
			keys: []string{astcensus.Key(noDecisionPointDir+"/reader.go", "readReason", noDecisionPointReadKind)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, filepath.FromSlash(noDecisionPointDir))
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			for name, body := range tc.plant {
				if err := os.WriteFile(filepath.Join(dir, name), []byte("package policy\n\n"+body), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			rule := noDecisionPointReasonRule
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			if len(problems) != len(tc.keys) {
				t.Fatalf("problems = %q, want exactly %d", problems, len(tc.keys))
			}
			for _, key := range tc.keys {
				if !slices.Contains(problems, key+": found 1, no row") {
					t.Errorf("no problem %q in %q", key+": found 1, no row", problems)
				}
			}
		})
	}
}
