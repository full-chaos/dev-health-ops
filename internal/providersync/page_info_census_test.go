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

const (
	plainBoolKind = "plain bool page end"
	pageInfoDir   = "internal/providersync/"
)

// pageInfoRule counts the page-end fields decoded into a plain bool and the PageInfo field type of every payload struct, in
// the top directory of internal/providersync.
var pageInfoRule = astcensus.Rule{
	Dirs:     []string{"internal/providersync"},
	Skip:     func(rel string) bool { return strings.Contains(strings.TrimPrefix(rel, pageInfoDir), "/") },
	MinFiles: 100,
	Match:    matchPageEnd,
}

func matchPageEnd(_ *ast.File, stack []ast.Node) []string {
	var kinds []string
	switch typed := stack[len(stack)-1].(type) {
	case *ast.TypeSpec:
		structType, ok := typed.Type.(*ast.StructType)
		if !ok {
			return nil
		}
		for _, field := range structType.Fields.List {
			for _, name := range field.Names {
				if name.Name == "PageInfo" {
					kinds = append(kinds, "PageInfo of "+typed.Name.Name+" is "+exprText(field.Type))
				}
			}
		}
	case *ast.Field:
		ident, ok := typed.Type.(*ast.Ident)
		if !ok || ident.Name != "bool" {
			return nil
		}
		for _, name := range typed.Names {
			if name.Name == "HasNextPage" || name.Name == "IsLast" {
				kinds = append(kinds, plainBoolKind)
			}
		}
	}
	return kinds
}

// plainBoolPageEnds are the production struct fields in internal/providersync that decode a page-end signal (hasNextPage /
// isLast) into a plain bool. A plain bool reads an absent field as "no more pages", which is an end nobody proved. Every one
// listed feeds NO ownership snapshot (work-item and pull-request fetches, where a missing page end is a limit of the data,
// not a fact closed by a snapshot). A path that feeds a snapshot decodes into a pointer (a stated end) or a typed end
// (linearReferencePageEnd).
var plainBoolPageEnds = map[string]astcensus.Row{
	astcensus.Key(pageInfoDir+"linear_work_items_route.go", "<decl>", plainBoolKind): {
		Count: 1, Why: "Linear work-item connections: no ownership snapshot reads them",
	},
	astcensus.Key(pageInfoDir+"github_work_items_social_fetch.go", "<decl>", plainBoolKind): {
		Count: 1, Why: "GitHub pull-request social fetch: no ownership snapshot",
	},
	astcensus.Key(pageInfoDir+"github_pr_reviews_fetch.go", "<decl>", plainBoolKind): {
		Count: 1, Why: "GitHub review fetch: no ownership snapshot",
	},
	astcensus.Key(pageInfoDir+"jira_atlassian_route.go", "collectJiraGraphQLWorklogs", plainBoolKind): {
		Count: 1, Why: "Jira work-item route: no ownership snapshot",
	},
}

// snapshotPageInfoFields are the PageInfo fields of the Linear catalog payloads that feed ownership and membership
// snapshots. Each must be a linearReferencePageEnd.
var snapshotPageInfoFields = []struct{ file, typeName string }{
	{"linear_reference_catalog.go", "linearReferenceProjectTeamsPayload"},
	{"linear_reference_catalog.go", "linearReferenceCatalogTeamMembersPayload"},
	{"linear_reference_catalog.go", "linearReferenceCatalogTeamPagePayload"},
}

// pageEndProblems compares the plain-bool page ends in found with rows; the PageInfo kinds are not rows and are left out.
func pageEndProblems(found map[string]int, rows map[string]astcensus.Row) []string {
	plain := map[string]int{}
	for key, n := range found {
		if !strings.Contains(key, "|PageInfo of ") {
			plain[key] = n
		}
	}
	return astcensus.Problems(plain, rows)
}

func TestPageInfoDecodeCensus(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	found, files, err := astcensus.Scan(root, pageInfoRule)
	if err != nil {
		t.Fatal(err)
	}
	if files < pageInfoRule.MinFiles {
		t.Fatalf("the scan read %d files, want at least %d: it measured nothing", files, pageInfoRule.MinFiles)
	}
	for _, problem := range pageEndProblems(found, plainBoolPageEnds) {
		t.Error(problem)
	}
	for _, field := range snapshotPageInfoFields {
		key := astcensus.Key(pageInfoDir+field.file, "<decl>", "PageInfo of "+field.typeName+" is linearReferencePageEnd")
		if found[key] != 1 {
			t.Errorf("%s: want one PageInfo field of type linearReferencePageEnd (a stated end), found %d: the type is stale or not a stated end", key, found[key])
		}
	}
}

func TestPageInfoCensusNamesAPlantedSite(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "internal", "providersync"), 0o755); err != nil {
		t.Fatal(err)
	}
	src := "package providersync\n\ntype P struct {\n\tHasNextPage bool\n\tPageInfo    linearReferencePageEnd\n}\n"
	if err := os.WriteFile(filepath.Join(root, "internal", "providersync", "planted.go"), []byte(src), 0o644); err != nil {
		t.Fatal(err)
	}
	found, _, err := astcensus.Scan(root, pageInfoRule)
	if err != nil {
		t.Fatal(err)
	}
	problems := pageEndProblems(found, nil)
	key := astcensus.Key(pageInfoDir+"planted.go", "<decl>", plainBoolKind)
	if len(problems) != 1 || !strings.Contains(problems[0], key) {
		t.Fatalf("problems = %q, want exactly one naming %q", problems, key)
	}
}
