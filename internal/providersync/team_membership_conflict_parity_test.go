package providersync

import "testing"

type membershipConflictParityCase struct {
	name              string
	memberID          string
	teamID            string
	rawProviderUserID *string
	rawEmail          *string
	identityFacets    []string
	manual            map[string]map[string]struct{}
	fallback          map[string]map[string]struct{}
	want              bool
}

func parityPtr(value string) *string {
	return &value
}

// parityMap builds a one-key team-set map: key -> {teamIDs...}.
func parityMap(key string, teamIDs ...string) map[string]map[string]struct{} {
	set := make(map[string]struct{}, len(teamIDs))
	for _, teamID := range teamIDs {
		set[teamID] = struct{}{}
	}
	return map[string]map[string]struct{}{key: set}
}

// membershipConflictParityCases is the one case table every provider's
// conflict check must answer the same way. Columns: name, MemberID, TeamID,
// RawProviderUserID, RawEmail, IdentityFacets, manual map, fallback map, want.
func membershipConflictParityCases() []membershipConflictParityCase {
	return []membershipConflictParityCase{
		{"manual member absent", "member-1", "team-a", nil, nil, nil, parityMap("member-9", "team-b"), nil, false},
		{"manual same team only", "member-1", "team-a", nil, nil, nil, parityMap("member-1", "team-a"), nil, false},
		{"manual other team only", "member-1", "team-a", nil, nil, nil, parityMap("member-1", "team-b"), nil, true},
		{"manual same and other team", "member-1", "team-a", nil, nil, nil, parityMap("member-1", "team-a", "team-b"), nil, true},
		{"fallback nil", "member-1", "team-a", parityPtr("user-1"), nil, nil, nil, nil, false},
		{"fallback empty map", "member-1", "team-a", parityPtr("user-1"), nil, nil, nil, map[string]map[string]struct{}{}, false},
		{"fallback identity absent", "member-1", "team-a", parityPtr("user-1"), nil, nil, nil, parityMap("user-9", "team-b"), false},
		{"fallback same team", "member-1", "team-a", parityPtr("user-1"), nil, nil, nil, parityMap("user-1", "team-a"), false},
		{"fallback other team", "member-1", "team-a", parityPtr("user-1"), nil, nil, nil, parityMap("user-1", "team-b"), true},
		{"fallback same and other team", "member-1", "team-a", parityPtr("user-1"), nil, nil, nil, parityMap("user-1", "team-a", "team-b"), true},
		{"nil provider user id and nil email", "member-1", "team-a", nil, nil, nil, nil, parityMap("user-1", "team-b"), false},
		{"empty facets", "member-1", "team-a", nil, parityPtr("nobody@example.test"), []string{}, nil, parityMap("facet-1", "team-b"), false},
		{"candidates that normalize to empty", "member-1", "team-a", parityPtr("   "), parityPtr(""), []string{" ", "\t"}, nil, parityMap("", "team-b"), false},
		{"provider user id case and space variant", "member-1", "team-a", parityPtr("  User-1 "), nil, nil, nil, parityMap("user-1", "team-b"), true},
		{"email case and space variant", "member-1", "team-a", nil, parityPtr(" Person@Example.TEST  "), nil, nil, parityMap("person@example.test", "team-b"), true},
		{"match only through a facet", "member-1", "team-a", parityPtr("user-1"), parityPtr("person@example.test"), []string{"other-facet", " Facet-1 "}, nil, parityMap("facet-1", "team-b"), true},
		{"manual decides before an absent fallback", "member-1", "team-a", nil, nil, nil, parityMap("member-1", "team-b"), nil, true},
		{"manual same team but fallback other team", "member-1", "team-a", parityPtr("user-1"), nil, nil, parityMap("member-1", "team-a"), parityMap("user-1", "team-b"), true},
		{"manual and fallback both confirm the same team", "member-1", "team-a", parityPtr("user-1"), nil, nil, parityMap("member-1", "team-a"), parityMap("user-1", "team-a"), false},
	}
}

func TestMembershipConflictCheckIsTheSameForEveryProvider(t *testing.T) {
	t.Parallel()
	for _, tc := range membershipConflictParityCases() {
		linear := linearReferenceMembershipRow{
			TeamID: tc.teamID, MemberID: tc.memberID,
			RawProviderUserID: tc.rawProviderUserID, RawEmail: tc.rawEmail, IdentityFacets: tc.identityFacets,
		}
		github := githubMembershipRow{
			TeamID: tc.teamID, MemberID: tc.memberID,
			RawProviderUserID: tc.rawProviderUserID, RawEmail: tc.rawEmail, IdentityFacets: tc.identityFacets,
		}
		gitlab := gitlabTeamCatalogMembershipRow{
			TeamID: tc.teamID, MemberID: tc.memberID,
			RawProviderUserID: tc.rawProviderUserID, RawEmail: tc.rawEmail, IdentityFacets: tc.identityFacets,
		}
		jira := jiraTeamCatalogMembershipRow{
			TeamID: tc.teamID, MemberID: tc.memberID,
			RawProviderUserID: tc.rawProviderUserID, RawEmail: tc.rawEmail, IdentityFacets: tc.identityFacets,
		}
		view := teamDriftMembershipView{
			TeamID: tc.teamID, MemberID: tc.memberID,
			RawProviderUserID: tc.rawProviderUserID, RawEmail: tc.rawEmail, IdentityFacets: tc.identityFacets,
		}
		results := []struct {
			provider string
			got      bool
		}{
			{"linear", teamDriftMembershipViewConflictsWithManualState(linearMembershipRowToDriftView(linear), tc.manual, tc.fallback)},
			{"github", teamDriftMembershipViewConflictsWithManualState(githubMembershipRowToDriftView(github), tc.manual, tc.fallback)},
			{"gitlab", teamDriftMembershipViewConflictsWithManualState(gitlabMembershipRowToDriftView(gitlab), tc.manual, tc.fallback)},
			{"jira", teamDriftMembershipViewConflictsWithManualState(jiraMembershipRowToDriftView(jira), tc.manual, tc.fallback)},
			{"view", teamDriftMembershipViewConflictsWithManualState(view, tc.manual, tc.fallback)},
		}
		for _, result := range results {
			if result.got != tc.want {
				t.Errorf("case %q provider %s: conflict = %v, want %v", tc.name, result.provider, result.got, tc.want)
			}
		}
	}
}
