package contracts

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/routescan"
)

const byIDAnchorsMessage = "fewer than three anchors"

// A by-id text may cite its three anchors by symbol; a cite counts only when it resolves at the inventory's source_commit.
func TestAdminFieldsCountResolvingSymbolCitesAsAnchors(t *testing.T) {
	root := testRoot(t)
	scopes := catalogScopes(t)
	commit, _ := loadGoAPIDocument(t)["source_commit"].(string)
	const id = "GET /api/v1/admin/teams/{team_id} [dev-health-ops-api @api]"
	base := rowsByID(t, []string{id})[id]
	if got := adminFieldViolations(cloneRow(t, base), scopes, root); len(got) != 0 {
		t.Fatalf("the unmodified row has violations: %v", got)
	}
	if text, _ := base["disclosure_behavior"].(string); !strings.HasPrefix(text, byIDPrefix) {
		t.Fatalf("%s: want a by-id disclosure text, got %q", id, text)
	}
	resolving := []symbolCite{
		{"internal/api/teamsidentity/teamsidentity.go", "handlers.getTeam", "Team not found"},
		{"internal/api/teamsidentity/store.go", "Store.queryTeams", "FROM teams FINAL WHERE org_id"},
		{"internal/api/policy/guard.go", "Guard.wrap", "Admin access required"},
	}
	unresolving := []symbolCite{
		{"internal/api/teamsidentity/teamsidentity.go", "handlers.noSuchHandler", ""},
		{"internal/api/teamsidentity/store.go", "Store.noSuchQuery", "x"},
		{"internal/api/policy/guard.go", "Guard.noSuchMethod", "x"},
	}
	resolveAtCommit := func(c symbolCite) error {
		source, err := gitOut(root, "show", commit+":"+c.file)
		if err != nil {
			t.Fatalf("%s does not exist at source_commit %s: %s", c.file, commit, source)
		}
		_, err = routescan.ResolveSymbol([]byte(source), c.file, c.symbol, c.anchor)
		return err
	}
	for _, c := range resolving {
		if err := resolveAtCommit(c); err != nil {
			t.Fatalf("the control cite %s does not resolve at source_commit %s: %v", c, commit, err)
		}
	}
	for _, c := range unresolving {
		if err := resolveAtCommit(c); err == nil {
			t.Fatalf("the planted cite %s resolves at source_commit %s", c, commit)
		}
	}
	withCites := func(cites []symbolCite) map[string]any {
		row := cloneRow(t, base)
		row["disclosure_behavior"] = byIDPrefix + " a team of another organization answers 404 (" + cites[0].String() + "; " +
			cites[1].String() + "); a caller without the admin role answers 403 (" + cites[2].String() + ")"
		return row
	}
	if got := adminFieldViolations(withCites(resolving), scopes, root); len(got) != 0 {
		t.Errorf("three symbol cites that resolve at source_commit %s were not counted as anchors: %v", commit, got)
	}
	if got := adminFieldViolations(withCites(unresolving), scopes, root); !violationsContain(got, byIDAnchorsMessage) {
		t.Errorf("three symbol cites that do not resolve were counted as anchors: %v", got)
	}
}

// A symbol cite after a URL is a fragment the gate never reads, so it is no anchor even when the symbol resolves.
func TestAdminAnchorCountSkipsASymbolCiteAfterAURL(t *testing.T) {
	cite := symbolCite{"internal/api/policy/guard.go", "Guard.wrap", "Admin access required"}
	if !symbolResolvesAtSourceCommit(cite) {
		t.Fatalf("the control cite %s does not resolve at source_commit", cite)
	}
	if got := anchorCount("a caller without the admin role answers 403 (" + cite.String() + ")"); got != 1 {
		t.Fatalf("the bare control cite %s counts %d anchors, want 1", cite, got)
	}
	text := "a caller without the admin role answers 403 (file:///" + cite.String() + ")"
	symbols, refused := map[symbolCite]bool{}, map[string]string{}
	takeSymbolCites(text, symbols, refused)
	if len(symbols) != 0 || len(refused) != 0 {
		t.Fatalf("the gate reads the URL fragment in %q as a cite: symbols %v, refused %v", text, symbols, refused)
	}
	if got := anchorCount(text); got != 0 {
		t.Errorf("anchorCount(%q) = %d, want 0: the gate skips a symbol cite after a URL", text, got)
	}
}

// A symbol that resolves in the tree but not at source_commit is no anchor.
func TestAdminAnchorCountNeedsTheSymbolAtSourceCommit(t *testing.T) {
	root := testRoot(t)
	commit, _ := loadGoAPIDocument(t)["source_commit"].(string)
	cite := symbolCite{"internal/api/wiretime/wiretime.go", "UTCZ", `stamp(at) + "Z"`}
	raw, err := os.ReadFile(filepath.Join(root, cite.file))
	if err != nil {
		t.Fatalf("%s is not in the tree: %v", cite.file, err)
	}
	if _, err := routescan.ResolveSymbol(raw, cite.file, cite.symbol, cite.anchor); err != nil {
		t.Fatalf("the cite %s does not resolve in the tree: %v", cite, err)
	}
	if out, err := gitOut(root, "show", commit+":"+cite.file); err == nil {
		if _, err := routescan.ResolveSymbol([]byte(out), cite.file, cite.symbol, cite.anchor); err == nil {
			t.Fatalf("the cite %s resolves at source_commit %s", cite, commit)
		}
	}
	text := "the answer writes its timestamp (" + cite.String() + ")"
	if got := anchorCount(text); got != 0 {
		t.Errorf("anchorCount(%q) = %d, want 0: %s resolves in the tree but not at source_commit %s", text, got, cite, commit)
	}
}

// A line-cite shape inside a symbol cite's anchor is part of that cite, not a second anchor.
func TestAdminAnchorCountDoesNotCountALineCiteInsideASymbolAnchor(t *testing.T) {
	cite := symbolCite{"internal/storage/clickhouse/worker_posture.go", "WorkerPosture", "internal/jobs/workgraph/edges/clickhouse.go:44"}
	if !symbolResolvesAtSourceCommit(cite) {
		t.Fatalf("the control cite %s does not resolve at source_commit", cite)
	}
	if n := len(anchorPattern.FindAllString(cite.anchor, -1)); n != 1 {
		t.Fatalf("the anchor %q holds %d line-cite shapes, want 1", cite.anchor, n)
	}
	text := "the worker reads the edges (" + cite.String() + ")"
	lines, symbols, refused := map[lineAnchor]bool{}, map[symbolCite]bool{}, map[string]string{}
	collectFreeTextCites(text, lines, symbols, refused)
	if len(symbols) != 1 || len(lines) != 0 || len(refused) != 0 {
		t.Fatalf("the gate reads %q as symbols %v, line cites %v, refused %v; want the one symbol cite only", text, symbols, lines, refused)
	}
	if got := anchorCount(text); got != 1 {
		t.Errorf("anchorCount(%q) = %d, want 1: the gate cuts the symbol cite out before it reads line cites", text, got)
	}
}
