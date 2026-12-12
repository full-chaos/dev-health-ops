package local

import (
	"go/parser"
	"go/token"
	"maps"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/astcensus"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/passwordwriters"
)

func TestRaisesTokenVersionReadsTheSetClauseOnly(t *testing.T) {
	cases := []struct {
		name string
		sql  string
		want bool
	}{
		{"set raises", "UPDATE users SET password_hash = $2, token_version = token_version + 1 WHERE id = $1", true},
		{"set raises, no where", "UPDATE users SET password_hash = $2, token_version = token_version + 1", true},
		{"token_version only in where", "UPDATE users SET password_hash = $2 WHERE id = $1 AND token_version = $3", false},
		{"token_version only in returning", "UPDATE users SET password_hash = $2 WHERE id = $1 RETURNING token_version = 1", false},
		{"two statements, second lacks it", "UPDATE users SET password_hash=$1, token_version=token_version+1 WHERE id=$2; UPDATE users SET password_hash=$3 WHERE id=$4", false},
		{"two statements, both raise it", "UPDATE users SET password_hash=$1, token_version=token_version+1 WHERE id=$2; UPDATE users SET password_hash=$3, token_version=token_version+1 WHERE id=$4", true},
		{"no token_version", "UPDATE users SET password_hash = $2 WHERE id = $1", false},
	}
	for _, c := range cases {
		if got := raisesTokenVersion(c.sql); got != c.want {
			t.Errorf("%s: raisesTokenVersion(%q) = %v, want %v", c.name, c.sql, got, c.want)
		}
	}
}

// The split and runtime-prefixed literals read alike through FileSites and through the census's stack-form match.
func TestCensusReadsASplitLiteralAsOneStatement(t *testing.T) {
	const src = "package x\n" +
		"var a = \"UPDATE users SET \" + \"password_hash = $2\"\n" +
		"var b = \"UPDATE users SET password_hash = $2, \" + \"token_version = token_version + 1 WHERE id = $1\"\n" +
		"var c = prefix + \"UPDATE users SET password_hash = $2 WHERE id = $1\"\n"
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "x.go", src, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	sites := passwordwriters.FileSites(fset, file, "x.go")
	if len(sites) != 3 {
		t.Fatalf("sites = %d, want 3: %+v", len(sites), sites)
	}
	if raisesTokenVersion(sites[0].SQL) {
		t.Errorf("split literal without token_version passed: %q", sites[0].SQL)
	}
	if !raisesTokenVersion(sites[1].SQL) {
		t.Errorf("split literal with token_version in SET failed: %q", sites[1].SQL)
	}
	if raisesTokenVersion(sites[2].SQL) {
		t.Errorf("runtime-prefixed writer without token_version passed: %q", sites[2].SQL)
	}

	fromFileSites := map[string]int{}
	for _, site := range sites {
		if kind, ok := passwordWriteKind(site); ok {
			fromFileSites[astcensus.Key("x.go", "<decl>", kind)]++
		}
	}
	rule := passwordWriteRule
	rule.MinFiles = 0
	found, _, err := astcensus.Scan(plantPasswordWriteTree(t, map[string]string{"x.go": src}), rule)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int{
		astcensus.Key("x.go", "<decl>", updateWithoutTokenVersion): 2,
		astcensus.Key("x.go", "<decl>", updateRaisesTokenVersion):  1,
	}
	if !maps.Equal(fromFileSites, want) || !maps.Equal(found, want) {
		t.Errorf("FileSites kinds %v, stack-form census %v, want both %v", fromFileSites, found, want)
	}
}
