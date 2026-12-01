package providersync

import (
	"strings"
	"testing"
	"time"
)

const (
	commitSHAOrg   = "org-synthetic"
	commitSHARepo  = "00000000-0000-4000-8000-000000000001"
	commitSHAValue = "0123456789abcdef0123456789abcdef01234567"
)

func commitSHAClaim() Claim {
	return Claim{OrgID: commitSHAOrg, Provider: "github", Dataset: "deployments"}
}

func TestDeploymentRowsCarryCommitSHA(t *testing.T) {
	at := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	created := at.Format(time.RFC3339)
	padded := "  " + commitSHAValue + " "
	empty := ""
	cells := []struct {
		name string
		got  func() deploymentRow
		want string
	}{
		{"github states a sha", func() deploymentRow {
			sha := commitSHAValue
			row, _, _ := normalizeGitHubDeployment(commitSHAClaim(), commitSHARepo, gitHubDeploymentPayload{ID: "11", CreatedAt: &created, SHA: &sha}, nil, at)
			return row
		}, commitSHAValue},
		{"github trims a padded sha", func() deploymentRow {
			row, _, _ := normalizeGitHubDeployment(commitSHAClaim(), commitSHARepo, gitHubDeploymentPayload{ID: "12", CreatedAt: &created, SHA: &padded}, nil, at)
			return row
		}, commitSHAValue},
		{"github no sha reads empty", func() deploymentRow {
			row, _, _ := normalizeGitHubDeployment(commitSHAClaim(), commitSHARepo, gitHubDeploymentPayload{ID: "13", CreatedAt: &created}, nil, at)
			return row
		}, ""},
		{"github blank sha reads empty", func() deploymentRow {
			row, _, _ := normalizeGitHubDeployment(commitSHAClaim(), commitSHARepo, gitHubDeploymentPayload{ID: "14", CreatedAt: &created, SHA: &empty}, nil, at)
			return row
		}, ""},
		{"gitlab states a sha", func() deploymentRow {
			row, _, _, err := normalizeGitLabDeployment(commitSHAClaim(), commitSHARepo, map[string]any{"id": "21", "created_at": created, "sha": commitSHAValue}, nil, at)
			if err != nil {
				t.Fatal(err)
			}
			return row
		}, commitSHAValue},
		{"gitlab no sha reads empty", func() deploymentRow {
			row, _, _, err := normalizeGitLabDeployment(commitSHAClaim(), commitSHARepo, map[string]any{"id": "22", "created_at": created}, nil, at)
			if err != nil {
				t.Fatal(err)
			}
			return row
		}, ""},
	}
	for _, cell := range cells {
		row := cell.got()
		if row.CommitSHA != cell.want {
			t.Errorf("%s: row commit_sha %q, want %q", cell.name, row.CommitSHA, cell.want)
		}
		values := deploymentValues(row)
		columns := strings.Split(strings.TrimSuffix(strings.TrimSpace(deploymentsInsert[strings.Index(deploymentsInsert, "(")+1:]), ")"), ",")
		if len(values) != len(columns) {
			t.Fatalf("%s: %d values for %d insert columns", cell.name, len(values), len(columns))
		}
		inserted := false
		for index, column := range columns {
			if strings.TrimSpace(column) == "commit_sha" {
				inserted = true
				if values[index] != cell.want {
					t.Errorf("%s: inserted commit_sha %v, want %q", cell.name, values[index], cell.want)
				}
			}
		}
		if !inserted {
			t.Errorf("%s: commit_sha is not in the deployments insert list", cell.name)
		}
	}
}
