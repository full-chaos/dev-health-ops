package authruntime

import (
	"go/ast"
	"path"
	"slices"
	"strconv"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

const (
	auditImportPath         = "github.com/full-chaos/dev-health-ops/internal/audit"
	auditEventWithRequestID = "builds an AuditEvent with RequestID"
	auditEventNoRequestID   = "builds an AuditEvent without RequestID"
)

var auditRequestIDDirs = []string{"internal/auth/session", "internal/auth/authapi"}

var auditRequestIDRule = astcensus.Rule{
	Dirs:     auditRequestIDDirs,
	SkipDir:  func(rel string) bool { return !slices.Contains(auditRequestIDDirs, rel) },
	MinFiles: 80,
	Match:    matchAuditEventLiteral,
}

func matchAuditEventLiteral(f *ast.File, stack []ast.Node) []string {
	literal, ok := stack[len(stack)-1].(*ast.CompositeLit)
	if !ok {
		return nil
	}
	selector, ok := literal.Type.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "AuditEvent" {
		return nil
	}
	if pkg, ok := ast.Unparen(selector.X).(*ast.Ident); !ok || !slices.Contains(auditImportNames(f), pkg.Name) {
		return nil
	}
	for _, element := range literal.Elts {
		if kv, ok := element.(*ast.KeyValueExpr); ok {
			if key, ok := kv.Key.(*ast.Ident); ok && key.Name == "RequestID" {
				return []string{auditEventWithRequestID}
			}
		}
	}
	return []string{auditEventNoRequestID}
}

// auditImportNames is every name the file can call the audit package by (not "_" or ".").
func auditImportNames(f *ast.File) []string {
	var names []string
	for _, spec := range f.Imports {
		if got, err := strconv.Unquote(spec.Path.Value); err != nil || got != auditImportPath {
			continue
		}
		switch {
		case spec.Name == nil:
			names = append(names, path.Base(auditImportPath))
		case spec.Name.Name != "_" && spec.Name.Name != ".":
			names = append(names, spec.Name.Name)
		}
	}
	return names
}

var auditRequestIDSites = map[string]astcensus.Row{
	astcensus.Key("internal/auth/authapi/authorize_audit.go", "authorizeAuditEvent", auditEventWithRequestID): {
		Count: 1, Why: "authapi audit row carries the request id",
	},
	astcensus.Key("internal/auth/authapi/issue.go", "issuedEvent", auditEventWithRequestID): {
		Count: 1, Why: "authapi audit row carries the request id",
	},
	astcensus.Key("internal/auth/authapi/login.go", "compatHandlers.auditSignInFailed", auditEventWithRequestID): {
		Count: 1, Why: "authapi audit row carries the request id",
	},
	astcensus.Key("internal/auth/authapi/login.go", "loginSucceeded", auditEventWithRequestID): {
		Count: 1, Why: "authapi audit row carries the request id",
	},
	astcensus.Key("internal/auth/authapi/switch_org.go", "switchEvent", auditEventWithRequestID): {
		Count: 1, Why: "authapi audit row carries the request id",
	},
	astcensus.Key("internal/auth/session/auditrows.go", "delegationStartedEvent", auditEventWithRequestID): {
		Count: 1, Why: "session audit row carries the request id",
	},
	astcensus.Key("internal/auth/session/auditrows.go", "reuseRevokedEvent", auditEventWithRequestID): {
		Count: 1, Why: "session audit row carries the request id",
	},
	astcensus.Key("internal/auth/session/auditrows.go", "revisionBumpedEvent", auditEventWithRequestID): {
		Count: 1, Why: "session audit row carries the request id",
	},
	astcensus.Key("internal/auth/session/auditrows.go", "revokedAllEvent", auditEventWithRequestID): {
		Count: 1, Why: "session audit row carries the request id",
	},
	astcensus.Key("internal/auth/session/auditrows.go", "revokedEvent", auditEventWithRequestID): {
		Count: 1, Why: "session audit row carries the request id",
	},
	astcensus.Key("internal/auth/session/auditrows.go", "supersededEvent", auditEventWithRequestID): {
		Count: 1, Why: "session audit row carries the request id",
	},
	astcensus.Key("internal/auth/session/auditrows.go", "unpinnedRevokedEvent", auditEventWithRequestID): {
		Count: 1, Why: "session audit row carries the request id",
	},
	astcensus.Key("internal/auth/session/publicrow.go", "refreshedEvent", auditEventWithRequestID): {
		Count: 1, Why: "session audit row carries the request id",
	},
	astcensus.Key("internal/auth/session/store.go", "createdEvent", auditEventWithRequestID): {
		Count: 1, Why: "session audit row carries the request id",
	},
	astcensus.Key("internal/auth/session/supersede_guarded.go", "Store.CreateSupersedingGuarded", auditEventWithRequestID): {
		Count: 1, Why: "session audit row carries the request id",
	},
}

// TestEveryAuditEventTheSessionRoutesReachSetsARequestID is the source half of
// the request-id class (the behavioural half drives each route in
// TestEveryAuditRowARouteWritesCarriesItsRequestID): every audit.AuditEvent
// literal in the packages the session routes reach names a RequestID, so a new
// audit write cannot be added without one.
func TestEveryAuditEventTheSessionRoutesReachSetsARequestID(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, auditRequestIDRule, auditRequestIDSites)
}

func TestAuditRequestIDCensusNamesAPlantedEvent(t *testing.T) {
	const imports = "import (\n\t\"github.com/full-chaos/dev-health-ops/internal/audit\"\n\tother \"example.com/audit\"\n)\n\n"
	const aliased = "import a \"github.com/full-chaos/dev-health-ops/internal/audit\"\n\n"
	const blankFirst = "import (\n\t_ \"github.com/full-chaos/dev-health-ops/internal/audit\"\n\t\"github.com/full-chaos/dev-health-ops/internal/audit\"\n)\n\n"
	root := plantCensusTree(t, map[string]string{
		"internal/auth/session/w.go":      "package session\n\n" + blankFirst + "func plantedBlankFirst() any {\n\treturn audit.AuditEvent{Action: a}\n}\n",
		"internal/auth/session/x.go":      "package session\n\n" + imports + "func plantedWith() any {\n\treturn audit.AuditEvent{RequestID: r}\n}\n\nfunc plantedWithout() any {\n\treturn audit.AuditEvent{Action: a}\n}\n",
		"internal/auth/authapi/y.go":      "package authapi\n\n" + aliased + "func plantedAlias() any {\n\treturn a.AuditEvent{Action: x}\n}\n",
		"internal/auth/authapi/z.go":      "package authapi\n\n" + imports + "func plantedOther() any {\n\treturn []any{other.AuditEvent{}, audit.Event{}, []audit.AuditEvent{}}\n}\n",
		"internal/auth/authapi/x_test.go": "package authapi\n\n" + imports + "func plantedTest() any {\n\treturn audit.AuditEvent{}\n}\n",
		"internal/auth/authapi/sub/s.go":  "package sub\n\n" + imports + "func skipped() any {\n\treturn audit.AuditEvent{}\n}\n",
		"internal/auth/identity/i.go":     "package identity\n\n" + imports + "func skipped() any {\n\treturn audit.AuditEvent{}\n}\n",
	})
	rule := auditRequestIDRule
	rule.MinFiles = 0
	problems, err := astcensus.CheckProblems(root, rule, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key("internal/auth/authapi/y.go", "plantedAlias", auditEventNoRequestID) + ": found 1, no row",
		astcensus.Key("internal/auth/session/w.go", "plantedBlankFirst", auditEventNoRequestID) + ": found 1, no row",
		astcensus.Key("internal/auth/session/x.go", "plantedWithout", auditEventNoRequestID) + ": found 1, no row",
		astcensus.Key("internal/auth/session/x.go", "plantedWith", auditEventWithRequestID) + ": found 1, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
}

func TestAuditRequestIDCensusLooksThroughParentheses(t *testing.T) {
	const imports = "import (\n\t\"github.com/full-chaos/dev-health-ops/internal/audit\"\n\tother \"example.com/audit\"\n)\n\n"
	for _, tc := range []struct {
		name, body, kind string
		found            int
	}{
		{"parenthesized package with RequestID", "return (audit).AuditEvent{RequestID: r}", auditEventWithRequestID, 1},
		{"parenthesized package without RequestID", "return (audit).AuditEvent{Action: a}", auditEventNoRequestID, 1},
		{"doubly parenthesized package", "return ((audit)).AuditEvent{}", auditEventNoRequestID, 1},
		{"plain package control", "return audit.AuditEvent{}", auditEventNoRequestID, 1},
		{"parenthesized other package control", "return (other).AuditEvent{}", "", 0},
		{"parenthesized other type control", "return (audit).Event{}", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := plantCensusTree(t, map[string]string{
				"internal/auth/session/x.go": "package session\n\n" + imports + "func planted() any {\n\t" + tc.body + "\n}\n",
			})
			rule := auditRequestIDRule
			rule.Dirs = []string{"internal/auth/session"}
			rule.MinFiles = 0
			problems, err := astcensus.CheckProblems(root, rule, nil)
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			if tc.found > 0 {
				want = []string{astcensus.Key("internal/auth/session/x.go", "planted", tc.kind) + ": found " + strconv.Itoa(tc.found) + ", no row"}
			}
			if !slices.Equal(problems, want) {
				t.Fatalf("problems = %q, want exactly %q", problems, want)
			}
		})
	}
}
