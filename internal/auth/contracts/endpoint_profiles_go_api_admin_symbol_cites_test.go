package contracts

import (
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
	text, _ := base["disclosure_behavior"].(string)
	lineCites := anchorPattern.FindAllString(text, -1)
	if !strings.HasPrefix(text, byIDPrefix) || len(lineCites) != 3 {
		t.Fatalf("%s: want a by-id text with three line cites, got %q", id, text)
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
		out := text
		for i, cite := range lineCites {
			out = strings.Replace(out, cite, cites[i].String(), 1)
		}
		if anchorPattern.MatchString(out) {
			t.Fatalf("a line cite survived the swap: %q", out)
		}
		row["disclosure_behavior"] = out
		return row
	}
	if got := adminFieldViolations(withCites(resolving), scopes, root); len(got) != 0 {
		t.Errorf("three symbol cites that resolve at source_commit %s were not counted as anchors: %v", commit, got)
	}
	if got := adminFieldViolations(withCites(unresolving), scopes, root); !violationsContain(got, byIDAnchorsMessage) {
		t.Errorf("three symbol cites that do not resolve were counted as anchors: %v", got)
	}
}
