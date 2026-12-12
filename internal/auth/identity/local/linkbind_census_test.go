package local

import (
	"go/ast"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/passwordwriters"
)

// The reset-link binding holds only while every write of public.users.password_hash
// also raises token_version. This census reads the public.users sites of the shared
// password-writer census (internal/testsupport/passwordwriters): each UPDATE of the
// go-api users table that sets password_hash must set token_version in the same
// statement, and the writers, and the INSERTs that create a row with a password, are
// pinned by function so a new writer is reviewed here first.
var setsToken = regexp.MustCompile(`(?i)\btoken_version\s*=`)

var setClause = regexp.MustCompile(`(?is)\bSET\b(.*?)(?:\bWHERE\b|\bRETURNING\b|$)`)

func raisesTokenVersion(sql string) bool {
	judged := false
	for _, stmt := range strings.Split(sql, ";") {
		if table, kind, ok := passwordwriters.Match(stmt); !ok || table != passwordwriters.Public || kind != passwordwriters.Update {
			continue
		}
		judged = true
		m := setClause.FindStringSubmatch(stmt)
		if m == nil || !setsToken.MatchString(m[1]) {
			return false
		}
	}
	return judged
}

const (
	updateRaisesTokenVersion  = "public update raises token_version"
	updateWithoutTokenVersion = "public update without token_version"
	insertsPassword           = "public insert"
)

// passwordWriteRule reads every non-test Go file of the module but dot dirs, node_modules, vendor and testdata.
var passwordWriteRule = astcensus.Rule{
	Dirs:     []string{"."},
	SkipDir:  skipPasswordWriteDir,
	MinFiles: 2500,
	Match:    matchPasswordWrite,
}

func skipPasswordWriteDir(rel string) bool {
	base := path.Base(rel)
	return rel != "." && (strings.HasPrefix(base, ".") || base == "node_modules" || base == "vendor")
}

func matchPasswordWrite(_ *ast.File, stack []ast.Node) []string {
	site, ok := passwordwriters.SiteAt(stack)
	if !ok {
		return nil
	}
	if kind, ok := passwordWriteKind(site); ok {
		return []string{kind}
	}
	return nil
}

// passwordWriteKind is the census kind of a public.users site; an auth.users site has none.
func passwordWriteKind(site passwordwriters.Site) (string, bool) {
	switch {
	case site.Table != passwordwriters.Public:
		return "", false
	case site.Kind == passwordwriters.Insert:
		return insertsPassword, true
	case raisesTokenVersion(site.SQL):
		return updateRaisesTokenVersion, true
	}
	return updateWithoutTokenVersion, true
}

// passwordWriteSites are the writers of public.users.password_hash. An UPDATE raises token_version in the same
// statement: no row of updateWithoutTokenVersion is ever accepted. An INSERT creates a new row: no link can be bound to
// a principal that did not exist when the link was issued.
var passwordWriteSites = map[string]astcensus.Row{
	astcensus.Key("internal/auth/identity/adminusers.go", "applyAdminCreate", insertsPassword): {
		Count: 1, Why: "the admin create inserts the public.users row of a new principal",
	},
	astcensus.Key("internal/auth/identity/publicusers.go", "insertPublicUser", insertsPassword): {
		Count: 1, Why: "sign-up and provisioning insert the public.users row of a new principal",
	},
	astcensus.Key("internal/auth/identity/publicusers.go", "updatePublicPassword", updateRaisesTokenVersion): {
		Count: 1, Why: "the one password change of public.users, token_version raised in the same statement",
	},
	astcensus.Key("internal/testsupport/sessionscenario/sessionscenario.go", "Seed", insertsPassword): {
		Count: 1, Why: "the sessions scenario seeds new users into an empty database",
	},
}

func TestEveryPasswordWriteOfPublicUsersRaisesTokenVersion(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	astcensus.Check(t, root, passwordWriteRule, passwordWriteSites)
	for _, problem := range passwordWriteRowProblems(passwordWriteSites) {
		t.Error(problem)
	}
}

// passwordWriteRowProblems lists, sorted, the rows that no tree can make right: an UPDATE of password_hash without
// token_version is never listed.
func passwordWriteRowProblems(rows map[string]astcensus.Row) []string {
	var problems []string
	for key := range rows {
		if strings.HasSuffix(key, "|"+updateWithoutTokenVersion) {
			problems = append(problems, key+": an UPDATE of password_hash without token_version is never listed")
		}
	}
	slices.Sort(problems)
	return problems
}

func TestPasswordWriteCensusNamesAPlantedWriter(t *testing.T) {
	const raises = "\t_ = \"UPDATE users SET password_hash = $2, \" + " +
		"\"token_version = token_version + 1 WHERE id = $1\"\n"
	const unread = "package u\n\nfunc planted() {\n" + raises + "\t_ = \"UPDATE users SET password_hash = $2\"\n}\n"
	root := plantPasswordWriteTree(t, map[string]string{
		"cmd/c/main.go": "package main\n\nfunc main() {\n" + raises + "}\n",
		"internal/x/x.go": "package x\n\nvar split = \"UPDATE users SET \" + \"password_hash = $2\"\n\n" +
			"func (s *store[K]) change() {\n" + raises +
			"\t_ = prefix + \"UPDATE users SET password_hash = $2 WHERE id = $1\"\n" +
			"\t_ = \"UPDATE auth.users SET password_hash = $1\"\n}\n\n" +
			"func create() {\n\t_ = \"INSERT INTO users (password_hash, \" + \"email) VALUES ($1, $2)\"\n" +
			"\t_ = \"INSERT INTO public.users (password_hash) VALUES ($1)\"\n}\n",
		"internal/x/x_test.go":     unread,
		"internal/x/testdata/t.go": unread,
		"internal/x/vendor/v.go":   unread,
		"web/node_modules/n.go":    unread,
		".hidden/h.go":             unread,
	})
	rule := passwordWriteRule
	rule.MinFiles = 0
	rows := map[string]astcensus.Row{
		astcensus.Key("cmd/c/main.go", "main", updateRaisesTokenVersion): {
			Count: 1, Why: "planted and listed",
		},
		astcensus.Key("internal/x/x.go", "create", insertsPassword): {
			Count: 1, Why: "planted, listed with another count",
		},
		astcensus.Key("internal/x/gone.go", "gone", updateRaisesTokenVersion): {
			Count: 1, Why: "a writer that went away",
		},
	}
	problems, err := astcensus.CheckProblems(root, rule, rows)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		astcensus.Key("internal/x/gone.go", "gone", updateRaisesTokenVersion) +
			": row (a writer that went away) matches no site",
		astcensus.Key("internal/x/x.go", "<decl>", updateWithoutTokenVersion) + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "create", insertsPassword) + ": found 2, row says 1",
		astcensus.Key("internal/x/x.go", "store.change", updateRaisesTokenVersion) + ": found 1, no row",
		astcensus.Key("internal/x/x.go", "store.change", updateWithoutTokenVersion) + ": found 1, no row",
	}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want exactly %q", problems, want)
	}
	listed := astcensus.Key("internal/x/x.go", "<decl>", updateWithoutTokenVersion)
	rows[listed] = astcensus.Row{Count: 1, Why: "listed by mistake"}
	wantRows := []string{listed + ": an UPDATE of password_hash without token_version is never listed"}
	if got := passwordWriteRowProblems(rows); !slices.Equal(got, wantRows) {
		t.Errorf("row problems %q, want exactly %q", got, wantRows)
	}
}

func plantPasswordWriteTree(t *testing.T, files map[string]string) string {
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
