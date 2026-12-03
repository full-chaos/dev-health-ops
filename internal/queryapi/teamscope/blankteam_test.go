package teamscope

import (
	"context"
	"strings"
	"testing"
)

var blankOnlyLists = map[string][]string{
	"empty string":         {""},
	"two empty strings":    {"", ""},
	"space":                {" "},
	"tab and newline":      {"\t\n"},
	"empty and whitespace": {"", "  "},
}

// A list that names teams but holds only blank ids never widens to the whole organization: it matches no repository.
func TestRepoConditionBlankOnlyListMatchesNothing(t *testing.T) {
	for name, ids := range blankOnlyLists {
		condition, bindings := RepoCondition("org-1", "repo_id", ids, asOf)
		if strings.TrimSpace(condition) != "1 = 0" || bindings != nil {
			t.Errorf("%s: RepoCondition(%q) = (%q, %v), want (\"1 = 0\", nil)", name, ids, condition, bindings)
		}
	}
}

// A blank id beside a real id drops out; the real id still scopes.
func TestRepoConditionBlankBesideAnIDDropsOut(t *testing.T) {
	condition, bindings := RepoCondition("org-1", "repo_id", []string{" ", "team-a", ""}, asOf)
	if !strings.Contains(condition, Marker) {
		t.Fatalf("no ownership condition:\n%s", condition)
	}
	for _, b := range bindings {
		if b.Name == BindingTeamIDs {
			if got := strings.Join(b.Value.([]string), ","); got != "team-a" {
				t.Errorf("team ids = %q, want team-a", got)
			}
			return
		}
	}
	t.Fatal("no team id binding")
}

func TestRepoShareBlankOnlyListWeighsZero(t *testing.T) {
	for name, ids := range blankOnlyLists {
		expr, bindings := RepoShare("org-1", "repo_id", ids, asOf)
		if expr != "0.0" || bindings != nil {
			t.Errorf("%s: RepoShare(%q) = (%q, %v), want (\"0.0\", nil)", name, ids, expr, bindings)
		}
	}
}

func TestOwnerSharesBlankOnlyListReadsNoTeam(t *testing.T) {
	for name, ids := range blankOnlyLists {
		source, _ := OwnerShares("org-1", ids, asOf)
		if !strings.Contains(source, "\nWHERE 1 = 0\n") {
			t.Errorf("%s: OwnerShares(%q) does not narrow to nothing:\n%s", name, ids, source)
		}
	}
	source, _ := OwnerShares("org-1", nil, asOf)
	if strings.Contains(source, "1 = 0") {
		t.Errorf("no team ids must stay every owning team:\n%s", source)
	}
}

func TestTeamOwnsNoRepositoryBlankOnlyListOwnsNothingWithoutAStatement(t *testing.T) {
	for name, ids := range blankOnlyLists {
		client := &ownedCountClient{owned: 5}
		got, err := TeamOwnsNoRepository(context.Background(), client, "org-1", ids, asOf)
		if err != nil || got == nil || *got != ReasonTeamOwnsNoRepository || len(client.statements) != 0 {
			t.Errorf("%s: %v, %v, %d statements; want team_owns_no_repository, nil, 0", name, deref(got), err, len(client.statements))
		}
	}
}
