// Package teamattribution implements the provider-neutral team-attribution
// cascade shared by GitHub, GitLab, Jira and Linear work items: the
// precedence resolver (Resolve), its ClickHouse fact loaders
// (ClickHouseFactSource), and the linked-issue donor index
// (BuildLinkedIssueIndex).
//
// Extracted from internal/providersync/github_work_items_derivation_context.go
// (CHAOS-3092 PR-A) as a pure mechanical move: identifiers keep their
// original (github-prefixed) names, only capitalized where a providersync
// caller needs them. A follow-up cosmetic pass may drop the redundant
// "GithubWorkItem" prefix; that rename is deliberately out of scope here to
// keep this extraction diff reviewable and byte-identical in behavior.
package teamattribution

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/full-chaos/dev-health-ops/internal/jobs/metrics/querybound"
	"github.com/full-chaos/dev-health-ops/internal/jobs/workgraph/linktier"
	"github.com/full-chaos/dev-health-ops/internal/ownershipwindow"
	"github.com/full-chaos/dev-health-ops/internal/providerfoundation"
	"github.com/full-chaos/dev-health-ops/internal/teamactive"
	"github.com/full-chaos/dev-health-ops/internal/teamid"
)

// ErrEffectRecoveryUnsafe is providerfoundation's sentinel, aliased under this
// package's original (providersync-era) name so the moved loader code below
// is unchanged. providersync's own ErrEffectRecoveryUnsafe (lease.go) is
// aliased to the SAME providerfoundation value, so errors.Is comparisons
// against either name see the same identity.
var ErrEffectRecoveryUnsafe = providerfoundation.ErrRecoveryUnsafe

const GithubWorkItemDerivationContextLimit = 100_000

var GithubWorkItemIssueKeyPattern = regexp.MustCompile(`^([A-Za-z]{2,})-\d+$`)

var GithubWorkItemDerivationInheritableRelationships = map[string]bool{
	"relates_to": true, "relates": true, "duplicates": true, "external_issue_key": true,
}

type GithubWorkItemDerivationCandidate struct {
	Source      string    `json:"source"`
	TeamID      *string   `json:"team_id"`
	TeamName    *string   `json:"team_name"`
	Confidence  string    `json:"confidence"`
	Evidence    string    `json:"evidence"`
	IsPrimary   int       `json:"is_primary"`
	Specificity int       `json:"specificity"`
	Priority    int       `json:"priority"`
	UpdatedAt   time.Time `json:"updated_at"`
	// OwnershipReason is CHAOS-4320's ownership_checked telemetry payload
	// for an assignee_membership/author_membership candidate: "owned" when
	// teamOwnsSubjectRepo found an explicit team_repo_ownership row for this
	// team, or MembershipOwnershipReasonUnknown when it passed through
	// because the repo has no ownership row at all (R74). Set ONLY on
	// candidates that passed the gate (a gated-out candidate never becomes
	// a row at all, so there is nothing to carry for it). `json:"-"`: not
	// part of the byte-identical Python-oracle contract (Python has no
	// equivalent gate, codex round 1 finding F1) and not persisted --
	// carried the SAME way candidate.Priority already is (see
	// githubWorkItemTeamAttributionRow.Priority's doc comment) so
	// WriteGitHubWorkItemEffect, the actual metrics-capable write boundary,
	// can derive the telemetry label without threading a
	// *providerfoundation.Metrics through the pure build*/resolve chain.
	OwnershipReason string `json:"-"`
	// OwnershipEvidence is the ";ownership=<reason>" suffix of a membership row kept with no
	// ownership proof. It is appended to Evidence after ranking and dedup, so it never changes
	// which of two tied rows a last-wins writer keeps.
	OwnershipEvidence string `json:"-"`
	// TeamProvider and TeamResolved are the identity of the team the
	// candidate names. Teams are (provider, id), and one id can name teams of
	// several providers, so the team is bound where the candidate is made
	// (bindCandidateTeam, or the key holder itself); the team name and the
	// active-team rule read this identity, never the id alone. TeamProvider is
	// "" for an admin team and for an id that no catalog row has.
	// TeamNeutral marks a provider-neutral record that no active team of the
	// item's provider and no active admin team holds: it names the bare id,
	// and the active-team rule reads the id alone (inactiveTeamIDs). Not
	// persisted.
	TeamProvider string `json:"-"`
	TeamResolved bool   `json:"-"`
	TeamNeutral  bool   `json:"-"`
}

type GithubWorkItemDerivationSubject struct {
	WorkItemID string
	Provider   string
	// Type is the item's own native kind (e.g. "pr", "merge_request", "bug",
	// "issue"). Consulted by Resolve() to gate author_membership: only a
	// PR/MR-shaped item (per GithubWorkItemDerivationIsPullOrMergeRequestType,
	// which checks Provider+Type, never WorkItemID shape -- codex round-5,
	// 2026-08-25) is eligible for the author (Reporter) membership signal.
	// CHAOS-4321 (chris, 08:30 PT) restored this path after an earlier round
	// of the same ticket removed it; also kept for callers outside this file
	// (e.g. persisted work_items rows).
	Type          string
	RepoID        *string
	NativeTeamKey *string
	ProjectKey    *string
	ProjectID     *string
	ProjectName   *string
	Assignees     []string
	// Reporter is the item's author (e.g. a PR's opener). CHAOS-4244 added an
	// author_membership path (rank 6, below linked_issue) fed through the
	// same ResolveMembership two-layer lookup as assignee_membership; an
	// earlier round of CHAOS-4321 removed it, then chris's 08:30 PT ruling
	// restored it, gated on the SAME two-layer admin/provider resolution
	// (see the CHAOS-4321 comment above Resolve()'s reporter block) --
	// Resolve() DOES read Reporter for team attribution. See
	// docs/contribute/architecture/team-attribution.md §0.
	Reporter *string
	OrgID    string
	// GitLabPaths are the paths the item's GitLab repos row answers to: its
	// current path (repos.repo) and its minted path (repos.identity_path). Set
	// by AnchorGitLabSubjectProjects; empty for every other provider.
	GitLabPaths []string
}

type GithubWorkItemDerivationTeamFact struct {
	Provider    string
	TeamID      string
	TeamName    string
	ProjectKeys []string
	// NativeTeamKey is the provider's own key of the team (teams.
	// native_team_key). A provider team id carries a provider prefix
	// (teamid.Of), so a work item's native team key matches this key, not
	// the id.
	NativeTeamKey string
	UpdatedAt     time.Time
	// Inactive: the newest row of this team has is_active = 0. The team stays
	// KNOWN to the cascade (null-carrying rules behave as for any team) but it
	// is never the result of a resolution (see inactiveTeams).
	Inactive bool
}

type GithubWorkItemDerivationProjectFact struct {
	Provider    string
	TeamID      string
	TeamName    string
	ProjectID   string
	ProjectKey  *string
	IsPrimary   int
	Specificity int
	Priority    int
	UpdatedAt   time.Time
	// Unjoinable marks a GitLab grant keyed by a path two projects have used: it
	// still counts as the team's ownership but joins no item.
	Unjoinable bool
}

type GithubWorkItemDerivationRepoFact struct {
	Provider     string
	TeamID       string
	TeamName     string
	RepoID       *string
	RepoFullName string
	IsPrimary    int
	Specificity  int
	Priority     int
	UpdatedAt    time.Time
	// NameKey, when set, is the key a name-keyed GitLab grant joins items by
	// (the catalog id of the one project its path names) instead of RepoFullName.
	NameKey string
	// Unjoinable marks a name-keyed GitLab grant whose path two projects have
	// used: it still counts as the team's ownership but joins no item by name.
	Unjoinable bool
	// LinkedRepoID is, for a name-keyed GitHub grant (repo_id NULL), the id of
	// the one repos row of the same organization whose name is the grant's
	// name (ResolveGitHubRepoNameFacts). An issue's linked pull request names
	// its repository by id, so this is the id the grant reaches the issue by.
	LinkedRepoID string
}

type GithubWorkItemDerivationMemberFact struct {
	Provider          string
	TeamID            string
	TeamName          string
	MemberID          string
	RawProviderUserID *string
	RawEmail          *string
	IdentityFacets    []string
	IsPrimary         int
	Specificity       int
	Priority          int
	UpdatedAt         time.Time
}

type GithubWorkItemDerivationManualFallback struct {
	Provider  string
	ScopeType string
	ScopeID   string
	TeamID    string
	TeamName  string
	Reason    string
	Priority  int
}

// GithubWorkItemDerivationUntypedMemberFact is one `teams.manual_members` facet
// entry with no backing `identities` row (CHAOS-4321, team-lead correction):
// adding a member directly on `/org/admin/teams/[id]/edit` is one of the two
// admin surfaces chris named, so this must still Resolve a team even absent
// an identities row. Untyped (no Provider field) -- `teams.manual_members` carries
// no provider column, so it is matched against an item's assignee/reporter
// facet by normalized equality alone, regardless of provider.
type GithubWorkItemDerivationUntypedMemberFact struct {
	TeamID    string
	TeamName  string
	Facet     string
	UpdatedAt time.Time
}

type GithubWorkItemDerivationFacts struct {
	Teams    []GithubWorkItemDerivationTeamFact
	Projects []GithubWorkItemDerivationProjectFact
	Repos    []GithubWorkItemDerivationRepoFact
	// Members is the ADMIN layer (CHAOS-4321): sourced from the
	// `identities`/`teams` catalog, provider-scoped via
	// `identities.provider_identities`. Authoritative -- consulted first,
	// and an ambiguous match here does NOT fall through to ProviderMembers.
	Members []GithubWorkItemDerivationMemberFact
	// UntypedMembers is ALSO the admin layer: bare `teams.manual_members`
	// facets with no backing `identities` row, matched without a provider
	// tag.
	UntypedMembers []GithubWorkItemDerivationUntypedMemberFact
	// ProviderMembers is the FALLBACK layer (chris, 2026-08-26 08:30 PT:
	// "manual is override -- if the override exists, use it, else use
	// attribution from providers"): sourced from provider auto-import
	// `team_memberships`, consulted ONLY when the admin layer (Members ∪
	// UntypedMembers) has ZERO candidates for a given identity.
	ProviderMembers []GithubWorkItemDerivationMemberFact
	ManualFallbacks []GithubWorkItemDerivationManualFallback
	DonorItems      []GithubWorkItemDerivationSubject
	// DonorRows is the stored own primary attribution row of each donor item
	// (ClickHouseFactSource.LoadDonorRows), the team a linked item copies.
	DonorRows map[string]GithubWorkItemDerivationDonorRow
}

type GithubWorkItemDerivationLoadRequest struct {
	AsOf             time.Time
	DonorWorkItemIDs []string
	DonorIssueKeys   []string
}

// GithubWorkItemStoredEdgeMergeObservation is the ledger-side record of what
// the stored-edge union did on one unit. providersync is a pure effect-ledger
// package with no logger and no metrics registry, so this travels out through
// the route's existing `Result["observations"]` map and lands on the unit's
// persisted payload (providerunit.Handler), which is where an operator can see
// the CHAOS-3978 population recovering after deploy.
type GithubWorkItemStoredEdgeMergeObservation struct {
	// StoredEdgesMerged counts stored edges unioned into this run's fresh set
	// (CHAOS-4112's decay fix, ported here).
	StoredEdgesMerged int `json:"stored_edges_merged"`
	// DonorRescues counts items whose inherited team came from an edge that
	// was ONLY in the store -- i.e. attributions that would have been rebuilt
	// `unassigned` without this union.
	DonorRescues int `json:"donor_rescues"`
	// CrossProviderRescues is the CHAOS-3978 subset of DonorRescues: the donor
	// item belongs to a DIFFERENT provider than the claim being derived, which
	// is exactly the population no per-provider fresh edge set can see.
	CrossProviderRescues int `json:"cross_provider_rescues"`
}

// ClickHouseFactSource loads the provider-neutral team-attribution facts
// (teams/projects/repos/members/manual fallbacks) from ClickHouse. It does
// NOT load donor items or stored inheritable edges: those stay
// provider-scoped in providersync (githubWorkItemClickHouseDerivationContextSource),
// which composes this loader with its own loadDonors/LoadStoredInheritableEdges.
type ClickHouseFactSource struct {
	Conn  driver.Conn
	Lease providerfoundation.LeaseGuard
	// OnLegacyGitLabOwnership, when set, is told how many path-keyed GitLab
	// ownership rows LoadProjects moved to their catalog id and how many it
	// dropped because their path names more than one project.
	OnLegacyGitLabOwnership func(ctx context.Context, remapped, ambiguousDropped int)
}

type GithubWorkItemDerivationContext struct {
	// projectKeyTeams: every ACTIVE team that holds a key, in catalog order
	// (provider, id), of any provider. Readers go through keyHoldersOfProvider
	// (the teams of the item's provider, else the teams with no provider): a
	// native team key takes the first holder, and IssueProjectCandidates takes
	// every holder.
	projectKeyTeams map[string][]GithubWorkItemDerivationTeamFact
	projectByID     map[string][]GithubWorkItemDerivationCandidate
	projectByKey    map[string][]GithubWorkItemDerivationCandidate
	repoByID        map[string][]GithubWorkItemDerivationCandidate
	repoByName      map[string][]GithubWorkItemDerivationCandidate
	// repoByLinkedID: repo id -> the candidates of the name-keyed grants that
	// name it (LinkedRepoID); read by an issue's linked pull requests only.
	repoByLinkedID map[string][]GithubWorkItemDerivationCandidate
	// repoProvidersByID: repo id -> the providers of its ownership facts, so an
	// item of another provider (an issue) reaches repoByID by the id alone.
	repoProvidersByID map[string][]string
	// memberByID (admin layer, provider-scoped) and memberByUntypedFacet
	// (admin layer, no provider tag) together form the AUTHORITATIVE
	// membership layer; providerMemberByID (auto-import team_memberships)
	// is the FALLBACK layer, consulted only when the admin layer has
	// nothing for an identity (CHAOS-4321, chris 08:30 PT).
	memberByID           map[string][]GithubWorkItemDerivationCandidate
	memberByUntypedFacet map[string][]GithubWorkItemDerivationCandidate
	providerMemberByID   map[string][]GithubWorkItemDerivationCandidate
	manualFallbacks      []GithubWorkItemDerivationManualFallback
	// LinkedIssue: item id -> the donor's primary team (id, name, provider).
	LinkedIssue map[string][3]string
	// LinkedIssueEvidence: item id -> the evidence of its linked_issue row,
	// naming the donor (team-attribution.md section 0, row 5: dependency_type,
	// donor_work_item_id, donor_provider) and the source of the donor row it
	// copies. An item with no entry keeps the reference evidence
	// "linked_issue=<item id>".
	LinkedIssueEvidence map[string]string
	// LinkTiers: the provenance tier of the work_graph_issue_pr link of record
	// of each (pull request, issue) pair. BuildLinkedIssueIndexFromRows reads
	// it for an item whose source is a pull or merge request.
	LinkTiers map[LinkPair]string
	// LinkedPullRequests: issue id -> its work_graph_issue_pr rows, of every
	// tier (linkedPullRequestRepoCandidates keeps the issue's best tier).
	LinkedPullRequests map[string][]GithubWorkItemDerivationLinkedPullRequest
	StoredEdgeMerge    GithubWorkItemStoredEdgeMergeObservation
	// GitLabPathsByWorkItem: item id -> the paths its GitLab repos row answers to
	// (AnchorGitLabSubjectProjects), for a subject built from a freshly written
	// row, which carries none. resolve fills them in when the subject has none.
	GitLabPathsByWorkItem map[string][]string
	// teamsWithOwnership and teamsKnownFromCatalog together answer CHAOS-
	// 5649's (R179 rule 2, chris 2026-09-12) null-carrying-team question.
	// teamsWithOwnership: every team_id that owns at least one repo
	// (facts.Repos -- repo_ownership, repo_patterns already expanded to
	// concrete repos before this package sees them), owns at least one
	// project (facts.Projects -- project_ownership, and issue ownership,
	// which is attributed via the SAME Projects fact), or carries at least
	// one project_key (facts.Teams with len(ProjectKeys) > 0). Deliberately
	// NOT built from projectKeyTeams -- every team self-registers there
	// under its own team_id (native_team_key lookup), which would mark
	// every team "owning" and defeat the check.
	// teamsKnownFromCatalog: every team_id LoadTeams returned for the org
	// (the `teams` table has no ownership filter -- a team with empty
	// project_keys/repo_patterns still has a row). A team_id must be in
	// teamsKnownFromCatalog AND absent from teamsWithOwnership to count as
	// null-carrying -- a team_id this context never saw a Teams catalog row
	// for at all (e.g. a members-only test fixture, or any other gap in
	// what this run happened to load) is UNKNOWN, not proven null-carrying,
	// and R74's existing ownership-unknown pass-through governs it
	// unchanged. This is what keeps R179 rule 2 from re-litigating R74:
	// R74 is "no evidence either way, don't gate"; R179 rule 2 is "positive
	// evidence of zero ownership, do gate" -- two different questions that
	// happen to look identical from ONE repo's ownership row alone.
	teamsWithOwnership    map[string]struct{}
	teamsKnownFromCatalog map[string]struct{}
	// inactiveTeams: teams, by AttributionMapKey(provider, id), whose newest
	// catalog row is inactive. They are in teamsKnownFromCatalog (so R74 /
	// null-carrying behave as for any team), and resolve() drops every
	// candidate that names one -- ONE filter, after all paths have produced
	// their candidates (dropInactiveTeamCandidates), by the candidate's bound
	// team. inactiveTeamIDs: the ids that an inactive team of any provider
	// has; a TeamNeutral candidate is dropped by its id alone. catalogTeamsByID
	// gives the teams of one id, from which bindCandidateTeam binds the one the
	// item means.
	inactiveTeams    map[string]struct{}
	inactiveTeamIDs  map[string]struct{}
	catalogTeamsByID map[string][]GithubWorkItemDerivationTeamFact
}

// GithubWorkItemDerivationEdgeKey is the identity a fresh edge is authoritative
// for. It is deliberately the ClickHouse sorting key of work_item_dependencies
// (source, target, relationship_type), matching Python's merged_deps key in
// job_work_items.py. Exported: providersync's mergeStoredInheritableWorkItemEdges
// (STAYS, operates on the full providersync dependency-row type) constructs
// this key and BuildLinkedIssueIndex (MOVES) reads it, so the type must be
// visible from both packages.
type GithubWorkItemDerivationEdgeKey struct {
	Source, Target, RelationshipType string
}

// GithubWorkItemDerivationDependencyEdge is the narrow, provider-neutral shape
// BuildLinkedIssueIndex and LatestGitHubWorkItemDerivationDependencies need
// from a dependency row. providersync's canonical githubWorkItemDependencyRow
// stays in providersync (it is used far beyond the attribution cascade --
// extraction and storage), so the STAYS-side callers here
// (mergeStoredInheritableWorkItemEdges, githubWorkItemDerivationDonorTargets,
// loadWorkItemDerivationContextForProvider) convert to this shape at the call
// boundary.
// LinkPair names one pull request (or merge request) work item and one issue
// work item: the grain of a work_graph_issue_pr link of record.
type LinkPair struct{ PullRequest, Issue string }

type GithubWorkItemDerivationDependencyEdge struct {
	SourceWorkItemID string
	TargetWorkItemID string
	RelationshipType string
	LastSynced       time.Time
	// OrgID is carried for test-literal compatibility with the providersync
	// dependency row this type narrows; BuildLinkedIssueIndex and
	// LatestGitHubWorkItemDerivationDependencies do not read it (scoping is
	// enforced by the STAYS-side caller before conversion).
	OrgID string
}

// LatestDependencyEdgeWins reports whether a dependency row replaces the held
// row of the same (source, target): the newer last_synced wins, so a retyped
// link replaces the old row. On an equal last_synced an inheritable
// relationship wins (one sync can write a native relates_to and a text
// "Blocks #11" for the same pair), then the lower relationship. The frozen
// Python kept the lower relationship alone. Every collapse of dependency edges
// by (source, target) decides with this function.
func LatestDependencyEdgeWins(candidateSynced time.Time, candidateType string, heldSynced time.Time, heldType string) bool {
	if !candidateSynced.Equal(heldSynced) {
		return candidateSynced.After(heldSynced)
	}
	candidateInherits := GithubWorkItemDerivationInheritableRelationships[candidateType]
	if candidateInherits != GithubWorkItemDerivationInheritableRelationships[heldType] {
		return candidateInherits
	}
	return candidateType < heldType
}

// LatestGitHubWorkItemDerivationDependencies keeps one edge per (source,
// target), chosen by LatestDependencyEdgeWins.
func LatestGitHubWorkItemDerivationDependencies(
	dependencies []GithubWorkItemDerivationDependencyEdge,
) map[struct{ source, target string }]GithubWorkItemDerivationDependencyEdge {
	type edgeKey struct{ source, target string }
	latest := map[edgeKey]GithubWorkItemDerivationDependencyEdge{}
	for _, dependency := range dependencies {
		key := edgeKey{dependency.SourceWorkItemID, dependency.TargetWorkItemID}
		current, exists := latest[key]
		if !exists || LatestDependencyEdgeWins(dependency.LastSynced, dependency.RelationshipType, current.LastSynced, current.RelationshipType) {
			latest[key] = dependency
		}
	}
	result := make(map[struct{ source, target string }]GithubWorkItemDerivationDependencyEdge, len(latest))
	for key, dependency := range latest {
		result[struct{ source, target string }{key.source, key.target}] = dependency
	}
	return result
}

func NewGitHubWorkItemDerivationContext(
	facts GithubWorkItemDerivationFacts,
) GithubWorkItemDerivationContext {
	result := GithubWorkItemDerivationContext{
		projectKeyTeams:       map[string][]GithubWorkItemDerivationTeamFact{},
		projectByID:           map[string][]GithubWorkItemDerivationCandidate{},
		projectByKey:          map[string][]GithubWorkItemDerivationCandidate{},
		repoByID:              map[string][]GithubWorkItemDerivationCandidate{},
		repoByName:            map[string][]GithubWorkItemDerivationCandidate{},
		repoByLinkedID:        map[string][]GithubWorkItemDerivationCandidate{},
		repoProvidersByID:     map[string][]string{},
		memberByID:            map[string][]GithubWorkItemDerivationCandidate{},
		memberByUntypedFacet:  map[string][]GithubWorkItemDerivationCandidate{},
		providerMemberByID:    map[string][]GithubWorkItemDerivationCandidate{},
		manualFallbacks:       append([]GithubWorkItemDerivationManualFallback(nil), facts.ManualFallbacks...),
		LinkedIssue:           map[string][3]string{},
		LinkedPullRequests:    map[string][]GithubWorkItemDerivationLinkedPullRequest{},
		teamsWithOwnership:    map[string]struct{}{},
		teamsKnownFromCatalog: map[string]struct{}{},
		inactiveTeams:         map[string]struct{}{},
		inactiveTeamIDs:       map[string]struct{}{},
		catalogTeamsByID:      map[string][]GithubWorkItemDerivationTeamFact{},
	}
	// CHAOS-5649 (R179 rule 2): populate the null-carrying-team sets from
	// the raw ownership facts directly -- see teamsWithOwnership's doc
	// comment for why this is not derived from projectKeyTeams.
	for _, fact := range facts.Repos {
		if teamID := strings.TrimSpace(fact.TeamID); teamID != "" {
			result.teamsWithOwnership[teamID] = struct{}{}
		}
	}
	for _, fact := range facts.Projects {
		if teamID := strings.TrimSpace(fact.TeamID); teamID != "" {
			result.teamsWithOwnership[teamID] = struct{}{}
		}
	}
	for _, team := range facts.Teams {
		if teamID := strings.TrimSpace(team.TeamID); teamID != "" {
			result.teamsKnownFromCatalog[teamID] = struct{}{}
			result.catalogTeamsByID[teamID] = append(result.catalogTeamsByID[teamID], team)
			if team.Inactive {
				result.inactiveTeams[AttributionMapKey(team.Provider, teamID)] = struct{}{}
				result.inactiveTeamIDs[teamID] = struct{}{}
			}
			if len(team.ProjectKeys) > 0 {
				result.teamsWithOwnership[teamID] = struct{}{}
			}
		}
	}
	for _, team := range facts.Teams {
		// ACTIVE teams only: an inactive team (a retired project-as-team row
		// has id = the project key) must not take or shadow a key.
		// dropInactiveTeamCandidates stays the safety net.
		if team.Inactive {
			continue
		}
		keys := append(append([]string(nil), team.ProjectKeys...), team.TeamID)
		// A team id that holds another provider's key has no native key of
		// the team's provider, so its native_team_key indexes nothing.
		if _, own := teamid.NativeKey(team.Provider, team.TeamID); own {
			keys = append(keys, team.NativeTeamKey)
		}
		for _, rawKey := range keys {
			key := strings.TrimSpace(rawKey)
			if key == "" {
				continue
			}
			held := false
			for _, holder := range result.projectKeyTeams[key] {
				if holder.TeamID == team.TeamID && strings.TrimSpace(holder.Provider) == strings.TrimSpace(team.Provider) {
					held = true
					break
				}
			}
			if !held {
				result.projectKeyTeams[key] = append(result.projectKeyTeams[key], team)
			}
		}
	}
	for _, fact := range facts.Projects {
		if fact.Unjoinable {
			continue
		}
		joinID := fact.ProjectID
		candidate := GithubWorkItemDerivationCandidateFromFact(
			"project_ownership", fact.TeamID, fact.TeamName,
			fmt.Sprintf("project_ownership=%s", GithubWorkItemDerivationFirstNonEmpty(joinID, GithubWorkItemDerivationStringValue(fact.ProjectKey))),
			fact.IsPrimary, fact.Specificity, fact.Priority, fact.UpdatedAt,
		)
		if joinID != "" {
			AppendDerivationCandidate(result.projectByID, AttributionMapKey(fact.Provider, joinID), candidate)
		}
		// A GitLab project is joined by its numeric-id catalog id only: a path
		// key would hand a stale item at a reused path to the path's new owner.
		if fact.Provider != "gitlab" && fact.ProjectKey != nil && strings.TrimSpace(*fact.ProjectKey) != "" {
			AppendDerivationCandidate(result.projectByKey, AttributionMapKey(fact.Provider, *fact.ProjectKey), candidate)
		}
	}
	for _, fact := range facts.Repos {
		candidate := GithubWorkItemDerivationCandidateFromFact(
			"repo_ownership", fact.TeamID, fact.TeamName,
			fmt.Sprintf("repo_ownership=%s", GithubWorkItemDerivationFirstNonEmpty(GithubWorkItemDerivationStringValue(fact.RepoID), fact.RepoFullName)),
			fact.IsPrimary, fact.Specificity, fact.Priority, fact.UpdatedAt,
		)
		linkedID := ""
		if fact.RepoID != nil && strings.TrimSpace(*fact.RepoID) != "" {
			AppendDerivationCandidate(result.repoByID, AttributionMapKey(fact.Provider, *fact.RepoID), candidate)
			linkedID = strings.TrimSpace(*fact.RepoID)
		} else if strings.TrimSpace(fact.LinkedRepoID) != "" {
			AppendDerivationCandidate(result.repoByLinkedID, AttributionMapKey(fact.Provider, fact.LinkedRepoID), candidate)
			linkedID = strings.TrimSpace(fact.LinkedRepoID)
		}
		if linkedID != "" {
			provider := strings.TrimSpace(fact.Provider)
			known := false
			for _, existing := range result.repoProvidersByID[linkedID] {
				known = known || existing == provider
			}
			if !known {
				result.repoProvidersByID[linkedID] = append(result.repoProvidersByID[linkedID], provider)
			}
		}
		if nameKey := GithubWorkItemDerivationFirstNonEmpty(fact.NameKey, fact.RepoFullName); nameKey != "" && !fact.Unjoinable {
			AppendDerivationCandidate(result.repoByName, AttributionMapKey(fact.Provider, nameKey), candidate)
		}
	}
	// CHAOS-4321: team_name for a membership candidate is now resolved from
	// the admin-authored `teams` catalog (ONE canonical name per team_id),
	// not carried per-row on the old `team_memberships` fact -- the Python
	// loader's `admin_teams` dict has exactly one name per team_id (first
	// FROM-teams-FINAL row wins; ClickHouse `teams` is itself
	// ReplacingMergeTree-deduped to one row per id). Mirror that here with a
	// first-fixture-order-wins map so two Members facts naming the SAME
	// team_id with DIFFERENT TeamName strings (a shape that could exist
	// under the old per-row team_memberships.team_name column) collapse to
	// ONE name, exactly as the live pipeline (LoadMembers -> NewGitHubWorkItemDerivationContext)
	// now guarantees -- not two divergent provenance rows for the same team.
	memberTeamNames := map[string]string{}
	for _, fact := range facts.Members {
		teamID := strings.TrimSpace(fact.TeamID)
		if teamID == "" {
			continue
		}
		if _, exists := memberTeamNames[teamID]; !exists {
			memberTeamNames[teamID] = GithubWorkItemDerivationFirstNonEmpty(fact.TeamName, teamID)
		}
	}
	for _, fact := range facts.Members {
		// CHAOS-4321: IsPrimary/Specificity are no longer per-row auto-import
		// data (the old `team_memberships.is_primary`/`.specificity` columns,
		// provider-supplied); they are a fixed protocol constant now that
		// membership comes from the admin-authored `identities`/`teams`
		// catalog, which carries no such per-membership signal.
		// `LoadMembers` already stamps every fact IsPrimary=1/Specificity=60
		// (matching the Python loader's load_team_attribution_context
		// exactly), so this is belt-and-suspenders for the real pipeline --
		// but it is load-bearing for tests that construct `Facts.Members`
		// directly (bypassing LoadMembers): fact.IsPrimary/fact.Specificity/
		// fact.TeamName are deliberately ignored here (TeamName resolved via
		// memberTeamNames above) so such a fixture can't silently diverge
		// from the value production actually emits.
		candidate := GithubWorkItemDerivationCandidateFromFact(
			"assignee_membership", fact.TeamID, memberTeamNames[strings.TrimSpace(fact.TeamID)],
			fmt.Sprintf("assignee_membership=%s", GithubWorkItemDerivationFirstNonEmpty(fact.MemberID, GithubWorkItemDerivationStringValue(fact.RawEmail))),
			1, 60, fact.Priority, fact.UpdatedAt,
		)
		identities := []string{fact.MemberID, GithubWorkItemDerivationStringValue(fact.RawProviderUserID), GithubWorkItemDerivationStringValue(fact.RawEmail)}
		identities = append(identities, fact.IdentityFacets...)
		seen := map[string]struct{}{}
		for _, identity := range identities {
			key := NormalizeDerivationIdentity(identity)
			if key == "" {
				continue
			}
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}
			AppendDerivationCandidate(result.memberByID, AttributionMapKey(fact.Provider, key), candidate)
		}
	}
	// CHAOS-4321 (team-lead correction): a `teams.manual_members` facet with no
	// backing `identities` row is STILL an admin mapping -- adding a member
	// directly on `/org/admin/teams/[id]/edit` is one of the two admin
	// surfaces chris named. Matched WITHOUT a provider tag, unlike
	// memberByID above (`teams.manual_members` carries no provider column).
	for _, fact := range facts.UntypedMembers {
		facet := NormalizeDerivationIdentity(fact.Facet)
		if facet == "" {
			continue
		}
		teamID := strings.TrimSpace(fact.TeamID)
		if teamID == "" {
			continue
		}
		candidate := GithubWorkItemDerivationCandidateFromFact(
			"assignee_membership", teamID, GithubWorkItemDerivationFirstNonEmpty(fact.TeamName, teamID),
			fmt.Sprintf("assignee_membership=%s", fact.Facet),
			1, 60, 0, fact.UpdatedAt,
		)
		result.memberByUntypedFacet[facet] = append(result.memberByUntypedFacet[facet], candidate)
	}
	// CHAOS-4321 (chris, 08:30 PT): provider auto-import fallback layer --
	// unchanged shape from before this ticket (fact.IsPrimary/.Specificity
	// ARE real per-row auto-import data here, unlike the admin layer above,
	// so they are used as-is, not overridden).
	for _, fact := range facts.ProviderMembers {
		candidate := GithubWorkItemDerivationCandidateFromFact(
			"assignee_membership", fact.TeamID, fact.TeamName,
			fmt.Sprintf("assignee_membership=%s", GithubWorkItemDerivationFirstNonEmpty(fact.MemberID, GithubWorkItemDerivationStringValue(fact.RawEmail))),
			fact.IsPrimary, fact.Specificity, fact.Priority, fact.UpdatedAt,
		)
		identities := []string{fact.MemberID, GithubWorkItemDerivationStringValue(fact.RawProviderUserID), GithubWorkItemDerivationStringValue(fact.RawEmail)}
		identities = append(identities, fact.IdentityFacets...)
		seen := map[string]struct{}{}
		for _, identity := range identities {
			key := NormalizeDerivationIdentity(identity)
			if key == "" {
				continue
			}
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}
			AppendDerivationCandidate(result.providerMemberByID, AttributionMapKey(fact.Provider, key), candidate)
		}
	}
	// A fact of one provider names the team of that provider (the map key
	// carries it); bind each candidate now, so nothing reads its id alone.
	for _, byKey := range []map[string][]GithubWorkItemDerivationCandidate{
		result.projectByID, result.projectByKey, result.repoByID, result.repoByName, result.repoByLinkedID,
		result.memberByID, result.providerMemberByID,
	} {
		for key, candidates := range byKey {
			provider, _, _ := strings.Cut(key, "\x00")
			for index := range candidates {
				candidates[index] = result.bindCandidateTeam(candidates[index], provider, bindProviderFact)
			}
		}
	}
	return result
}

// teamBinding says how a candidate's team id is bound for an item.
type teamBinding int

const (
	// bindProviderFact: the candidate comes from a fact of the item's
	// provider (ownership, membership) or a provider-neutral roster. When
	// the catalog has the id only for teams of other providers, the id can
	// only mean one of them.
	bindProviderFact teamBinding = iota
	// bindProviderNeutral: a provider-neutral admin record
	// (manual_fallback). Its row stores a bare team id, and it applies to
	// items of every provider: when no team of the item's provider and no
	// admin team with the id is active, it stays TeamNeutral, with its own
	// id and name, and is dropped when any team with the id is inactive.
	bindProviderNeutral
)

// bindCandidateTeam binds a candidate to the team its id names for an item of
// one provider, in the order of teamsForItemProvider: the ACTIVE team of the
// item's provider with that id, else the ACTIVE admin team with that id. When
// neither is active, the id means the inactive team of the item's provider (or
// the inactive admin team), and dropInactiveTeamCandidates drops it. When the
// catalog has the id only for teams of other providers, a fact binds to the
// first active one of them (else to an inactive one, dropped). A
// provider-neutral record (bindProviderNeutral) with no active team of the
// item's provider and no active admin team binds to no team: it stays
// TeamNeutral with its own name. An id that no catalog row has is kept as
// named: the team is unknown, not inactive. A bound team gives the candidate
// its name.
func (derived GithubWorkItemDerivationContext) bindCandidateTeam(
	candidate GithubWorkItemDerivationCandidate, provider string, binding teamBinding,
) GithubWorkItemDerivationCandidate {
	if candidate.TeamResolved || candidate.TeamID == nil {
		return candidate
	}
	teamID := strings.TrimSpace(*candidate.TeamID)
	rows := derived.catalogTeamsByID[teamID]
	if len(rows) == 0 {
		candidate.TeamResolved = true
		return candidate
	}
	var active []GithubWorkItemDerivationTeamFact
	for _, team := range rows {
		if !team.Inactive {
			active = append(active, team)
		}
	}
	picked := teamsForItemProvider(active, provider)
	if len(picked) == 0 {
		if binding == bindProviderNeutral {
			candidate.TeamResolved, candidate.TeamNeutral = true, true
			return candidate
		}
		picked = teamsForItemProvider(rows, provider)
		if len(picked) == 0 {
			picked = append(active, rows...)
		}
	}
	team := picked[0]
	candidate.TeamProvider = strings.TrimSpace(team.Provider)
	candidate.TeamResolved = true
	candidate.TeamName = GithubWorkItemDerivationStringPointer(GithubWorkItemDerivationFirstNonEmpty(
		team.TeamName, GithubWorkItemDerivationStringValue(candidate.TeamName), teamID))
	return candidate
}

func GithubWorkItemDerivationCandidateFromFact(
	source, teamID, teamName, evidence string,
	isPrimary, specificity, priority int,
	updatedAt time.Time,
) GithubWorkItemDerivationCandidate {
	if teamName == "" {
		teamName = teamID
	}
	// An ownership row's team_id is passed through RAW by Python, so a blank
	// team id persists as "" on work_item_team_attributions -- NOT as NULL.
	// GithubWorkItemDerivationStringPointer maps "" to nil, which made Go write
	// NULL where Python writes "", and in a Nullable(String) column those are
	// different values. The two daily rollups normalise both to "unassigned",
	// so the attribution table is the only surface that can see it. Pinned by
	// the empty_string_team_id_is_not_null oracle case.
	//
	// Only this FACT-derived path is corrected, because only it is measured.
	// The native_team, issue_project, manual_fallback and linked_issue
	// candidates still route through the nil-on-empty helper: a blank team id
	// is not reachable there from any oracle case in this PR, and changing
	// them would be an unmeasured claim.
	return GithubWorkItemDerivationCandidate{
		Source: source, TeamID: &teamID, TeamName: &teamName,
		Confidence: ConfidenceForPrimary(isPrimary), Evidence: evidence,
		IsPrimary: isPrimary, Specificity: specificity, Priority: priority,
		UpdatedAt: NormalizedDerivationTime(updatedAt),
	}
}

func ConfidenceForPrimary(primary int) string {
	if primary == AttributionPrimary {
		return "high"
	}
	return "medium"
}

func AppendDerivationCandidate(
	target map[string][]GithubWorkItemDerivationCandidate,
	key string,
	candidate GithubWorkItemDerivationCandidate,
) {
	target[key] = append(target[key], candidate)
}

func AttributionMapKey(provider, key string) string {
	return strings.TrimSpace(provider) + "\x00" + strings.TrimSpace(key)
}

func NormalizeDerivationIdentity(value string) string {
	return strings.ToLower(strings.Join(strings.Fields(value), " "))
}

func NormalizedDerivationTime(value time.Time) time.Time {
	if value.IsZero() {
		return time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	return value.UTC()
}

// GithubWorkItemDerivationRejectedMembership is one repo-ownership-gate
// REJECTION event (CHAOS-4320 round 4, P1): Source is "assignee_membership"
// or "author_membership", Reason is teamOwnsSubjectRepo's raw reason for
// the rejection -- currently always MembershipOwnershipReasonNotOwned in
// practice, since ownershipUnknownBlocksMembership is R74-decided false
// (kept generic, not hardcoded, so a future policy flip stays correct with
// no change here). A rejected candidate never becomes part of Resolve()'s
// returned candidate list -- it falls through the cascade exactly like a
// non-member would -- so without carrying this out separately, the gate
// actually firing is completely unobservable: no row, no counter sample,
// nothing. Carried as DATA ONLY: teamattribution stays pure here, same
// discipline as OwnershipReason on GithubWorkItemDerivationCandidate --
// RecordTeamAttributionOwnershipChecked is called from
// WriteGitHubWorkItemEffect, never from this package.
type GithubWorkItemDerivationRejectedMembership struct {
	// WorkItemID and RepoID are carried so a caller can dedupe rejection
	// events by the SAME (repo, work item, team, source) identity a real
	// candidate row's sorting key already uses (CHAOS-4320 round 5, P1:
	// without this, two rejections for the identical resolution counted as
	// two ownership_checked samples instead of one).
	WorkItemID string
	Provider   string
	RepoID     *string
	Source     string
	Reason     string
	TeamID     *string
	TeamName   *string
}

func (derived GithubWorkItemDerivationContext) Resolve(
	subject GithubWorkItemDerivationSubject,
) (*string, *string, []GithubWorkItemDerivationCandidate) {
	teamID, teamName, candidates, _ := derived.resolve(subject)
	return teamID, teamName, candidates
}

// ResolveWithMembershipRejections is Resolve, plus every repo-ownership-gate
// rejection event this resolution produced (CHAOS-4320 round 4, P1). Used
// ONLY by buildGitHubWorkItemTeamAttributions, which carries these OUT as
// data on EffectBatch.MembershipRejections (round 6: never mixed into the
// row slice -- round 4/5's marker-row mechanism did that and it broke
// recovery readback); every other caller of Resolve() has no use for them
// and stays on the 3-value form.
func (derived GithubWorkItemDerivationContext) ResolveWithMembershipRejections(
	subject GithubWorkItemDerivationSubject,
) (*string, *string, []GithubWorkItemDerivationCandidate, []GithubWorkItemDerivationRejectedMembership) {
	return derived.resolve(subject)
}

func (derived GithubWorkItemDerivationContext) resolve(
	subject GithubWorkItemDerivationSubject,
) (*string, *string, []GithubWorkItemDerivationCandidate, []GithubWorkItemDerivationRejectedMembership) {
	if len(subject.GitLabPaths) == 0 {
		if paths, ok := derived.GitLabPathsByWorkItem[subject.WorkItemID]; ok {
			subject.GitLabPaths = paths
		}
	}
	bySource := map[string][]GithubWorkItemDerivationCandidate{}
	rejections := []GithubWorkItemDerivationRejectedMembership{}
	if candidate := derived.NativeTeamCandidate(subject); candidate != nil {
		bySource[candidate.Source] = append(bySource[candidate.Source], *candidate)
	}
	if inherited, exists := derived.LinkedIssue[subject.WorkItemID]; exists {
		bySource["linked_issue"] = append(bySource["linked_issue"], GithubWorkItemDerivationCandidate{
			Source: "linked_issue", TeamID: GithubWorkItemDerivationStringPointer(inherited[0]), TeamName: GithubWorkItemDerivationStringPointer(inherited[1]),
			TeamProvider: inherited[2], TeamResolved: true,
			Confidence: "medium", Evidence: derived.linkedIssueEvidence(subject.WorkItemID),
			IsPrimary: 1, Specificity: 90, UpdatedAt: NormalizedDerivationTime(time.Time{}),
		})
	}
	issueProjectTeams := map[string]struct{}{}
	for _, candidate := range derived.IssueProjectCandidates(subject) {
		bySource[candidate.Source] = append(bySource[candidate.Source], candidate)
		if candidate.TeamID != nil {
			issueProjectTeams[*candidate.TeamID] = struct{}{}
		}
	}
	bySource["project_ownership"] = append(
		bySource["project_ownership"],
		derived.projectByID[AttributionMapKey(subject.Provider, GithubWorkItemDerivationStringValue(subject.ProjectID))]...,
	)
	for _, candidate := range derived.projectByKey[AttributionMapKey(subject.Provider, GithubWorkItemDerivationStringValue(subject.ProjectKey))] {
		if candidate.TeamID != nil {
			if _, duplicate := issueProjectTeams[*candidate.TeamID]; duplicate {
				continue
			}
		}
		bySource["project_ownership"] = append(bySource["project_ownership"], candidate)
	}
	// An issue takes no team from its own repository field (entity tree: its
	// repositories are those of its linked pull requests). Only a pull / merge
	// request takes repo_ownership from its own repo_id; an issue takes it from
	// the repositories of its linked pull requests (work_graph_issue_pr).
	if GithubWorkItemDerivationIsPullOrMergeRequestType(subject.Provider, subject.Type) {
		bySource["repo_ownership"] = append(
			bySource["repo_ownership"],
			derived.repoByID[AttributionMapKey(subject.Provider, GithubWorkItemDerivationStringValue(subject.RepoID))]...,
		)
		bySource["repo_ownership"] = append(
			bySource["repo_ownership"],
			derived.repoByNames(subject)...,
		)
	} else {
		bySource["repo_ownership"] = append(bySource["repo_ownership"], derived.linkedPullRequestRepoCandidates(subject)...)
	}
	// CHAOS-4321 (chris's ruling, 2026-08-26, refined 08:30 PT): membership-
	// based attribution -- assignee AND author alike -- is a TWO-LAYER
	// resolution via ResolveMembership: layer 1 (admin: memberByID ∪
	// memberByUntypedFacet, from identities/teams) is authoritative,
	// including when ambiguous (no fallthrough on admin ambiguity); layer 2
	// (providerMemberByID, from auto-import team_memberships) is consulted
	// only when layer 1 has zero candidates for that identity ("manual is
	// override -- if the override exists, use it, else use attribution
	// from providers"). Both layers apply the SAME exactly-one-team gate --
	// previously this gate applied ONLY to the reporter/author path
	// (CHAOS-4110); assignee had none and let RankDerivationCandidates's
	// specificity/priority ordering silently pick an arbitrary winner among
	// an ambiguous member's teams -- exactly the defect this ticket removes.
	membershipSkipReasons := map[string]struct{}{}
	for _, assignee := range subject.Assignees {
		assigneeCandidates, reason := derived.ResolveMembership(subject.Provider, assignee)
		if len(assigneeCandidates) > 0 {
			// CHAOS-4320: a resolved assignee still needs their team to
			// OWN this repo, or the signal is laundering "any team this
			// person belongs to" into an attribution the repo-ownership
			// tier itself would never grant. A gated-out candidate falls
			// through the cascade exactly like a non-member would --
			// recorded as a skip reason, not appended to bySource.
			ownershipReason, owns := derived.teamOwnsSubjectRepo(
				subject, GithubWorkItemDerivationStringValue(assigneeCandidates[0].TeamID),
			)
			if owns {
				for index := range assigneeCandidates {
					assigneeCandidates[index].OwnershipReason = GithubWorkItemDerivationOwnershipCheckedLabel(ownershipReason)
					assigneeCandidates[index].OwnershipEvidence = ownershipEvidenceSuffix(ownershipReason)
				}
				bySource["assignee_membership"] = append(bySource["assignee_membership"], assigneeCandidates...)
			} else {
				membershipSkipReasons[ownershipReason] = struct{}{}
				rejections = append(rejections, GithubWorkItemDerivationRejectedMembership{
					WorkItemID: subject.WorkItemID, Provider: subject.Provider, RepoID: subject.RepoID,
					Source: "assignee_membership", Reason: ownershipReason,
					TeamID: assigneeCandidates[0].TeamID, TeamName: assigneeCandidates[0].TeamName,
				})
			}
		} else if reason != "" {
			membershipSkipReasons[reason] = struct{}{}
		}
	}
	// CHAOS-4244/CHAOS-4321: mirrors compute_work_items.py's
	// resolve_team_attribution -- the reporter (author) is a membership
	// signal GitHub's "assignee" field never carries. Stamps its OWN
	// source/rank (author_membership, rank 6 below linked_issue -- chris's
	// ruling, 2026-08-24: an author is a PERSON signal, "at best a
	// low-precedence fallback"). Restored by the 07:09 PT ruling above:
	// author_membership is NOT removed, only gated on the SAME two-layer
	// ResolveMembership the assignee loop above now uses -- CHAOS-4321 did
	// not change the bot filter or the PR/MR type gate, both unchanged from
	// CHAOS-4244.
	var reporterSkipReason string
	if GithubWorkItemDerivationIsPullOrMergeRequestType(subject.Provider, subject.Type) &&
		subject.Reporter != nil && strings.TrimSpace(*subject.Reporter) != "" {
		if GithubWorkItemDerivationIsBotIdentity(*subject.Reporter) {
			reporterSkipReason = "bot_author"
		} else {
			reporterCandidates, reason := derived.ResolveMembership(subject.Provider, *subject.Reporter)
			if len(reporterCandidates) > 0 {
				// CHAOS-4320: the SAME repo-ownership gate the assignee
				// loop applies above, on the author path -- an author's
				// membership is no more trustworthy a repo signal than an
				// assignee's, and the ticket explicitly covers both paths.
				ownershipReason, owns := derived.teamOwnsSubjectRepo(
					subject, GithubWorkItemDerivationStringValue(reporterCandidates[0].TeamID),
				)
				if !owns {
					membershipSkipReasons[ownershipReason] = struct{}{}
					rejections = append(rejections, GithubWorkItemDerivationRejectedMembership{
						WorkItemID: subject.WorkItemID, Provider: subject.Provider, RepoID: subject.RepoID,
						Source: "author_membership", Reason: ownershipReason,
						TeamID: reporterCandidates[0].TeamID, TeamName: reporterCandidates[0].TeamName,
					})
				} else {
					// Source AND Evidence are rewritten (not passed through
					// verbatim): reporterCandidates come from the SAME
					// ResolveMembership the assignee loop above uses,
					// pre-stamped Source "assignee_membership" at fact-load
					// time, so the override must happen here, at the point of
					// use.
					relabeled := make([]GithubWorkItemDerivationCandidate, len(reporterCandidates))
					for index, candidate := range reporterCandidates {
						candidate.Source = "author_membership"
						candidate.Evidence = "reporter=" + *subject.Reporter
						candidate.OwnershipEvidence = ownershipEvidenceSuffix(ownershipReason)
						candidate.OwnershipReason = GithubWorkItemDerivationOwnershipCheckedLabel(ownershipReason)
						relabeled[index] = candidate
					}
					bySource["author_membership"] = append(bySource["author_membership"], relabeled...)
				}
			} else if reason != "" {
				membershipSkipReasons[reason] = struct{}{}
			}
		}
	}
	bySource["manual_fallback"] = append(
		bySource["manual_fallback"], derived.ManualCandidates(subject)...,
	)

	// The provider-neutral rosters (untyped membership) are bound here, for
	// the item. manual_fallback is bound where it is made, with its own
	// order.
	for source, candidates := range bySource {
		if source == "manual_fallback" {
			continue
		}
		for index := range candidates {
			candidates[index] = derived.bindCandidateTeam(candidates[index], subject.Provider, bindProviderFact)
		}
	}
	derived.dropInactiveTeamCandidates(bySource)

	order := []string{
		"native_team", "issue_project", "project_ownership", "repo_ownership",
		"assignee_membership", "linked_issue", "author_membership",
		"manual_fallback", "unassigned",
	}
	// CHAOS-14209: on a pull or merge request, an admin team's key (a team
	// with no provider) is a manual mapping: a GitHub pull request's project
	// id is its repository's name. It never outranks a native owner or a
	// linked issue's donor, so it ranks after linked_issue. It stays before
	// author_membership, so CHAOS-5649 rule 1 still holds when it wins.
	if issueProject := bySource["issue_project"]; len(issueProject) > 0 && issueProject[0].TeamProvider == "" &&
		GithubWorkItemDerivationIsPullOrMergeRequestType(subject.Provider, subject.Type) {
		order = []string{
			"native_team", "project_ownership", "repo_ownership",
			"assignee_membership", "linked_issue", "issue_project", "author_membership",
			"manual_fallback", "unassigned",
		}
	}
	var primary *GithubWorkItemDerivationCandidate
	var coOwners []GithubWorkItemDerivationCandidate
	all := make([]GithubWorkItemDerivationCandidate, 0)
	for _, source := range order {
		// No team_id collapse here, deliberately (unlike the Python mirror):
		// this route's write path already dedupes by the EXACT ClickHouse
		// sorting key -- (repo_id, work_item_id, team_id, source), evidence
		// excluded -- via githubWorkItemDerivedSortingKeyDedupe in
		// WriteGitHubWorkItemEffect, with a deterministic last-wins tie-break
		// on computed_at. Collapsing here too would be redundant AND wrong:
		// it would also erase legitimate SEPARATE-team-name-same-team_id or
		// same-team-different-rule candidates (e.g. two manual_fallback
		// rules naming the same team) that the provenance contract still
		// wants recorded pre-write. Python has no such write-time dedup
		// (sinks/clickhouse/core.py inserts verbatim), which is why
		// _collapse_by_team_id lives THERE instead.
		candidates := RankDerivationCandidates(DedupeDerivationCandidates(bySource[source]))
		// CHAOS-5649 (R179 rule 1, chris 2026-09-12): author_membership is
		// the lowest-ranked person signal in `order` (rank 6, 0-indexed --
		// only manual_fallback/unassigned rank below it). Once an
		// earlier-ranked source already produced a primary attribution for
		// this work item, author_membership must never add a SECOND
		// (different) team on top of it -- that was a straight double
		// count in the table (834 such rows measured on prod 2026-09-12,
		// see .remember memory project_ops_team_null_carrying.md). A
		// candidate naming the SAME team as the existing primary is kept
		// (not a second team, and CHAOS-4244's own regression coverage --
		// TestGitHubWorkItemDerivationReporterAndAssigneeSamePersonSameTeamStayDistinctProvenance
		// -- deliberately wants that row for provenance: distinct source,
		// distinct ClickHouse storage key, same team). No other source in
		// `order` gets this treatment: the provenance contract still wants
		// every OTHER source's non-primary candidates recorded (see the
		// no-team_id-collapse comment above); this ticket's ruling names
		// author_membership specifically.
		if source == "author_membership" && primary != nil {
			sameTeamOnly := candidates[:0:0]
			for _, candidate := range candidates {
				if GithubWorkItemDerivationStringValue(candidate.TeamID) == GithubWorkItemDerivationStringValue(primary.TeamID) {
					sameTeamOnly = append(sameTeamOnly, candidate)
				}
			}
			candidates = sameTeamOnly
		}
		// CHAOS-9414 (D7; AGENTS.md: team = ownership of repositories and
		// projects only, membership is provenance only): the membership
		// tiers never produce the primary team. Their candidates stay in
		// `all` as is_primary = 0 provenance rows; an item whose only
		// signal is a member's team falls through to unassigned.
		membershipTier := source == "assignee_membership" || source == "author_membership"
		// A team is reached through ownership only: another issue's team
		// reaches an item only when the item is a pull or merge request (the
		// tree edge pull request -> issue -> project), and a member-scope
		// fallback rule names a person. Both stay is_primary = 0 rows.
		linkedToAnIssueOnly := source == "linked_issue" && !GithubWorkItemDerivationIsPullOrMergeRequestType(subject.Provider, subject.Type)
		if primary == nil && !membershipTier && !linkedToAnIssueOnly {
			// CHAOS-9409: a co-owner fact (is_primary = 2: an owner beside the
			// main owner) is never the primary; it is a co-owner row of the
			// item when another owner of the same source is the primary.
			for index, candidate := range candidates {
				if candidate.IsPrimary == AttributionCoOwner || isMemberFallbackCandidate(candidate) {
					continue
				}
				value := candidate
				primary = &value
				coOwners = projectCoOwners(value, append(append([]GithubWorkItemDerivationCandidate(nil), candidates[:index]...), candidates[index+1:]...))
				break
			}
		}
		all = append(all, candidates...)
	}
	if primary == nil {
		// CHAOS-4321 (ticket step 4/6, telemetry; refined 08:30 PT): mirrors
		// compute_work_items.py's final evidence composition exactly --
		// several reasons can coexist (e.g. an ambiguous admin-mapped
		// assignee AND a reporter with no mapping anywhere), so pick the
		// single most actionable one. `ambiguous_admin_membership` names a
		// fixable problem in the AUTHORITATIVE layer and wins over
		// everything, including a provider-layer ambiguity (a lower-
		// priority problem the admin mapping, once added, would settle).
		// `bot_author` is a definitive "this can never Resolve" answer.
		// `ambiguous_provider_membership` is next. `no_membership` is the
		// least specific (nobody involved has any mapping in either layer)
		// and loses to all of the above. This exact precedence and string
		// set must stay byte-identical to Python's membership_reason
		// composition or the frozen Python golden
		// fails -- see AGENTS.md "Anything cross-implementation needs a
		// differential oracle."
		//
		// CHAOS-4320 (R74, chris via team-lead 2026-09-09): MembershipOwnershipReasonUnknown
		// is DELIBERATELY NOT part of the byte-identical contract above --
		// Python's compute_work_items.py has no repo-ownership gate at all
		// (the CHAOS-4320 baseline_defect), so it can never produce this
		// reason. Slotted at the same tier of actionability as
		// no_membership (a data-completeness gap, not a fixable mapping) --
		// it does not collide with a name Python's own composition ever
		// emits, so this is additive to the existing contract, not a change
		// to it.
		//
		// MembershipOwnershipReasonNotOwned has NO slot here, deliberately:
		// teamOwnsSubjectRepo reads the EXACT SAME repoByID/repoByName
		// lookups the repo_ownership tier above already reads, so whenever
		// that reason is possible (the repo HAS an ownership row, just not
		// for the resolved team), bySource["repo_ownership"] is ALSO
		// non-empty and repo_ownership -- ranked ahead of
		// assignee_membership/author_membership in `order` -- already set
		// `primary` before this block is ever reached. Handling it here
		// would be dead code; the case it names is real, it just never
		// reaches "unassigned".
		if reporterSkipReason != "" {
			membershipSkipReasons[reporterSkipReason] = struct{}{}
		}
		membershipReason := GithubWorkItemDerivationReasonWithPrefix(membershipSkipReasons, "ambiguous_admin_membership")
		if membershipReason == "" {
			if GithubWorkItemDerivationHasReason(membershipSkipReasons, "bot_author") {
				membershipReason = "bot_author"
			} else {
				membershipReason = GithubWorkItemDerivationReasonWithPrefix(membershipSkipReasons, "ambiguous_provider_membership")
			}
		}
		// codex round 2, P3: this branch is ALSO currently unreachable given
		// ownershipUnknownBlocksMembership's DECIDED value (R74, false) --
		// same class as MembershipOwnershipReasonNotOwned's unreachability
		// noted above, for a different structural reason: teamOwnsSubjectRepo
		// only returns owns=false for MembershipOwnershipReasonUnknown when
		// ownershipUnknownBlocksMembership is true, so with it pinned false a
		// membership candidate is NEVER rejected for this reason, and
		// membershipSkipReasons can never contain it. Kept (not removed,
		// unlike deleting NotOwned's handling would be) because R74 sets the
		// CONSTANT's value, not this composition's correctness -- if that
		// constant's value is ever revisited, this branch becomes reachable
		// again with no further code change needed.
		// CHAOS-5649 (R179 rule 2): team_null_carrying is a definitive,
		// actionable reason (the resolved team was deliberately excluded,
		// not merely unmapped) -- ranked ahead of ownership_unknown/
		// no_membership for the same "most actionable wins" reason
		// ambiguous_admin_membership is ranked first above.
		if membershipReason == "" && GithubWorkItemDerivationHasReason(membershipSkipReasons, MembershipOwnershipReasonTeamNullCarrying) {
			membershipReason = MembershipOwnershipReasonTeamNullCarrying
		}
		if membershipReason == "" && GithubWorkItemDerivationHasReason(membershipSkipReasons, MembershipOwnershipReasonUnknown) {
			membershipReason = MembershipOwnershipReasonUnknown
		}
		if membershipReason == "" && GithubWorkItemDerivationHasReason(membershipSkipReasons, "no_membership") {
			membershipReason = "no_membership"
		}
		evidence := "no_candidate"
		if membershipReason != "" {
			evidence = "no_candidate:" + membershipReason
		}
		value := GithubWorkItemDerivationCandidate{
			Source: "unassigned", Confidence: "none", Evidence: evidence,
			IsPrimary: 1, UpdatedAt: NormalizedDerivationTime(time.Time{}),
		}
		primary = &value
		all = append(all, value)
	}
	marked := make([]GithubWorkItemDerivationCandidate, len(all))
	coOwnerMarked := make([]bool, len(coOwners))
	for index, candidate := range all {
		candidate.IsPrimary = AttributionNotPrimary
		if SameDerivationCandidate(candidate, *primary) {
			candidate.IsPrimary = AttributionPrimary
			primary = &candidate
		} else {
			for coOwnerIndex, coOwner := range coOwners {
				if !coOwnerMarked[coOwnerIndex] && SameDerivationCandidate(candidate, coOwner) {
					candidate.IsPrimary = AttributionCoOwner
					coOwnerMarked[coOwnerIndex] = true
					break
				}
			}
		}
		candidate.Evidence += candidate.OwnershipEvidence
		candidate.OwnershipEvidence = ""
		marked[index] = candidate
	}
	return primary.TeamID, primary.TeamName, marked, rejections
}

// The values of work_item_team_attributions.is_primary.
//
// AttributionPrimary is the ONE row per item that the daily rollups and every
// organization-level reader count, so an item counts once in an org total.
// AttributionCoOwner is each OTHER team that owns the item's project or
// repository, at any rank: the item is also that team's work. A team-scoped reader reads
// is_primary IN (1, 2) and filters by its team; every other reader reads
// is_primary = 1. The census test TestWorkItemTeamAttributionIsPrimaryPredicateCensus
// holds every reader to those two forms.
const (
	AttributionNotPrimary = 0
	AttributionPrimary    = 1
	AttributionCoOwner    = 2
)

// AttributionRowPreference orders rows of one item that share a sort key
// (repo, item, team, source) and one version: the primary row, then a
// co-owner row, then a provenance row. Every write-time dedupe of these rows
// breaks an equal-version tie with it: the table is a ReplacingMergeTree that
// keeps one row per key, and a team that holds the project through two facts
// gets one 2 row and one 0 row under the same key.
func AttributionRowPreference(isPrimary int) int {
	switch isPrimary {
	case AttributionPrimary:
		return 2
	case AttributionCoOwner:
		return 1
	default:
		return 0
	}
}

// GithubWorkItemDerivationLinkedPullRequest is one work_graph_issue_pr row of an
// issue: the repository and number of the linked pull request, and the link's
// tier (provenance).
type GithubWorkItemDerivationLinkedPullRequest struct {
	RepoID   string
	PRNumber uint32
	Tier     string
}

// BestTierLinkedPullRequests keeps the links of the issue's best tier
// (linktier.Rank), once each, sorted by repository and number. A link of an
// unknown tier never counts, and a lower tier never counts when a higher one
// is present, even when the higher tier names no owner.
func BestTierLinkedPullRequests(
	links []GithubWorkItemDerivationLinkedPullRequest,
) []GithubWorkItemDerivationLinkedPullRequest {
	best := 0
	for _, link := range links {
		if rank := linktier.Rank(link.Tier); rank > best && strings.TrimSpace(link.RepoID) != "" {
			best = rank
		}
	}
	if best == 0 {
		return nil
	}
	type linkKey struct {
		repoID   string
		prNumber uint32
	}
	seen := map[linkKey]bool{}
	var kept []GithubWorkItemDerivationLinkedPullRequest
	for _, link := range links {
		link.RepoID = strings.TrimSpace(link.RepoID)
		key := linkKey{link.RepoID, link.PRNumber}
		if link.RepoID == "" || linktier.Rank(link.Tier) != best || seen[key] {
			continue
		}
		seen[key] = true
		kept = append(kept, link)
	}
	sort.Slice(kept, func(left, right int) bool {
		if kept[left].RepoID != kept[right].RepoID {
			return kept[left].RepoID < kept[right].RepoID
		}
		return kept[left].PRNumber < kept[right].PRNumber
	})
	return kept
}

// LinkedPullRequestRepoEvidence is the evidence of an issue's repo_ownership
// row taken from a linked pull request: the link's repository, number and tier.
func LinkedPullRequestRepoEvidence(link GithubWorkItemDerivationLinkedPullRequest) string {
	return fmt.Sprintf("repo_ownership=%s;work_graph_issue_pr=%d;tier=%s", link.RepoID, link.PRNumber, link.Tier)
}

// ParseLinkedPullRequestRepoEvidence reads back the link named by
// LinkedPullRequestRepoEvidence; ok is false for any other evidence.
func ParseLinkedPullRequestRepoEvidence(evidence string) (GithubWorkItemDerivationLinkedPullRequest, bool) {
	parts := strings.Split(evidence, ";")
	if len(parts) != 3 {
		return GithubWorkItemDerivationLinkedPullRequest{}, false
	}
	repoID, okRepo := strings.CutPrefix(parts[0], "repo_ownership=")
	number, okNumber := strings.CutPrefix(parts[1], "work_graph_issue_pr=")
	tier, okTier := strings.CutPrefix(parts[2], "tier=")
	if !okRepo || !okNumber || !okTier || repoID == "" || tier == "" {
		return GithubWorkItemDerivationLinkedPullRequest{}, false
	}
	prNumber, err := strconv.ParseUint(number, 10, 32)
	if err != nil {
		return GithubWorkItemDerivationLinkedPullRequest{}, false
	}
	return GithubWorkItemDerivationLinkedPullRequest{RepoID: repoID, PRNumber: uint32(prNumber), Tier: tier}, true
}

// linkTierConfidence is the confidence of a repository owner reached through a
// link of tier: the owner fact's own for a native link, one step lower on the
// scale high > medium > low for explicit_text, and low for heuristic. A lower
// tier is never as confident as a native link.
func linkTierConfidence(confidence, tier string) string {
	switch tier {
	case linktier.Native:
		return confidence
	case linktier.ExplicitText:
		if confidence == "high" {
			return "medium"
		}
		return "low"
	default:
		return "low"
	}
}

// linkedPullRequestRepoCandidates gives an issue the repo_ownership candidates
// of the repositories of its linked pull requests, at the issue's best link
// tier only (team-attribution.md section 0.1). Each link counts once for the
// team the repo_ownership tier gives a pull request of its repository (its
// first ranked active fact that is not a co-owner fact). The team with the
// most links is the main owner, a tie going to RankDerivationCandidates, then
// the lowest team id; every other team of those repositories' facts is a
// co-owner (section 0.4d). A team's candidate is its best ranked fact, and its
// evidence names the repository, the pull request and the tier of that fact's
// link; its confidence is lowered for a link below the native tier
// (linkTierConfidence). With no main owner no candidate can be the primary.
func (derived GithubWorkItemDerivationContext) linkedPullRequestRepoCandidates(
	subject GithubWorkItemDerivationSubject,
) []GithubWorkItemDerivationCandidate {
	byTeam := map[string][]GithubWorkItemDerivationCandidate{}
	linkCounts := map[string]int{}
	for _, link := range BestTierLinkedPullRequests(derived.LinkedPullRequests[subject.WorkItemID]) {
		var facts []GithubWorkItemDerivationCandidate
		for _, provider := range derived.repoProvidersByID[link.RepoID] {
			key := AttributionMapKey(provider, link.RepoID)
			for _, candidate := range append(append([]GithubWorkItemDerivationCandidate(nil), derived.repoByID[key]...), derived.repoByLinkedID[key]...) {
				if GithubWorkItemDerivationStringValue(candidate.TeamID) == "" || derived.candidateNamesInactiveTeam(candidate) {
					continue
				}
				candidate.Evidence = LinkedPullRequestRepoEvidence(link)
				candidate.Confidence = linkTierConfidence(candidate.Confidence, link.Tier)
				facts = append(facts, candidate)
			}
		}
		ranked := RankDerivationCandidates(facts)
		for _, candidate := range ranked {
			if candidate.IsPrimary != AttributionCoOwner {
				linkCounts[*candidate.TeamID]++
				break
			}
		}
		for _, candidate := range ranked {
			byTeam[*candidate.TeamID] = append(byTeam[*candidate.TeamID], candidate)
		}
	}
	if len(byTeam) == 0 {
		return nil
	}
	teams := make([]string, 0, len(byTeam))
	for team := range byTeam {
		teams = append(teams, team)
	}
	sort.Strings(teams)
	most := 0
	for _, count := range linkCounts {
		most = max(most, count)
	}
	result := make([]GithubWorkItemDerivationCandidate, 0, len(teams))
	var tied []GithubWorkItemDerivationCandidate
	for _, team := range teams {
		best := RankDerivationCandidates(byTeam[team])[0]
		result = append(result, best)
		if most > 0 && linkCounts[team] == most {
			tied = append(tied, best)
		}
	}
	mainTeam := ""
	if len(tied) > 0 {
		mainTeam = GithubWorkItemDerivationStringValue(RankDerivationCandidates(tied)[0].TeamID)
	}
	for index := range result {
		result[index].IsPrimary = AttributionCoOwner
		if GithubWorkItemDerivationStringValue(result[index].TeamID) == mainTeam {
			result[index].IsPrimary = AttributionPrimary
		}
	}
	return result
}

// projectCoOwners returns, for a primary that came from the item's project
// (issue_project, project_ownership) or repository (repo_ownership), the
// candidates of the same source that name another team, at any rank: one per
// team, in rank order (CHAOS-9409, D5988: every owning team of the project or
// repository is attributed the item, each with its own row; the rank still
// decides which ONE is the primary row). Other sources have no co-owners.
func projectCoOwners(
	primary GithubWorkItemDerivationCandidate, ranked []GithubWorkItemDerivationCandidate,
) []GithubWorkItemDerivationCandidate {
	if primary.Source != "issue_project" && primary.Source != "project_ownership" && primary.Source != "repo_ownership" {
		return nil
	}
	seen := map[string]struct{}{GithubWorkItemDerivationStringValue(primary.TeamID): {}}
	var result []GithubWorkItemDerivationCandidate
	for _, candidate := range ranked {
		teamID := GithubWorkItemDerivationStringValue(candidate.TeamID)
		if strings.TrimSpace(teamID) == "" {
			continue
		}
		if _, duplicate := seen[teamID]; duplicate {
			continue
		}
		seen[teamID] = struct{}{}
		result = append(result, candidate)
	}
	return result
}

func (derived GithubWorkItemDerivationContext) NativeTeamCandidate(
	subject GithubWorkItemDerivationSubject,
) *GithubWorkItemDerivationCandidate {
	if subject.NativeTeamKey == nil {
		return nil
	}
	teams := derived.keyHoldersOfProvider(*subject.NativeTeamKey, subject.Provider)
	if len(teams) == 0 {
		return nil
	}
	team := teams[0]
	return &GithubWorkItemDerivationCandidate{
		Source: "native_team", TeamID: GithubWorkItemDerivationStringPointer(team.TeamID), TeamName: GithubWorkItemDerivationStringPointer(GithubWorkItemDerivationFirstNonEmpty(team.TeamName, team.TeamID)),
		TeamProvider: strings.TrimSpace(team.Provider), TeamResolved: true,
		Confidence: "high", Evidence: "native_team_key=" + *subject.NativeTeamKey,
		IsPrimary: 1, Specificity: 100, UpdatedAt: NormalizedDerivationTime(time.Time{}),
	}
}

// keyHoldersOfProvider returns the active teams that hold a key for an item
// of one provider, in catalog order (see teamsForItemProvider).
func (derived GithubWorkItemDerivationContext) keyHoldersOfProvider(
	key, provider string,
) []GithubWorkItemDerivationTeamFact {
	return teamsForItemProvider(derived.projectKeyTeams[strings.TrimSpace(key)], provider)
}

// teamsForItemProvider picks, from teams that share a key or an id, the teams
// that an item of one provider takes, in their order: the teams of the item's
// provider; when there is none, the teams with no provider (the admin teams:
// admin create and admin import write provider ""). A team of another
// provider is never taken: a key string or a team id is not a link across
// providers. Providers compare trimmed, as AttributionMapKey does.
func teamsForItemProvider(
	teams []GithubWorkItemDerivationTeamFact, provider string,
) []GithubWorkItemDerivationTeamFact {
	provider = strings.TrimSpace(provider)
	var own, providerless []GithubWorkItemDerivationTeamFact
	for _, team := range teams {
		switch strings.TrimSpace(team.Provider) {
		case provider:
			own = append(own, team)
		case "":
			providerless = append(providerless, team)
		}
	}
	if len(own) > 0 {
		return own
	}
	return providerless
}

// IssueProjectCandidates gives one issue_project candidate for each holder of
// the item's project key (keyHoldersOfProvider: the active teams of the item's
// provider, else the active teams with no provider), in catalog order, for the
// first key that has a holder. The first is the primary and the others are
// co-owners. A team of another provider that holds the same key gives no
// candidate. When a key has no holder, the lookup goes on to the next key, and
// after the last key the cascade goes on to its next source.
func (derived GithubWorkItemDerivationContext) IssueProjectCandidates(
	subject GithubWorkItemDerivationSubject,
) []GithubWorkItemDerivationCandidate {
	keys := []string{WorkItemDerivationScope(subject)}
	if subject.ProjectKey != nil && *subject.ProjectKey != keys[0] {
		keys = append(keys, *subject.ProjectKey)
	}
	if subject.Provider == "gitlab" && (len(subject.GitLabPaths) > 0 || gitLabSubjectNamedByKey(subject)) {
		keys = gitLabIssueProjectKeys(subject)
	}
	for _, key := range keys {
		// Python looks the key up STRIPPED (providers/teams.py:88,
		// `work_scope_id.strip()`) but reports the RAW key in its evidence, so
		// the trim belongs on the lookup alone. Trimming the evidence too
		// would swap one divergence for another; both halves are pinned by the
		// issue_project_scope_needs_trimming oracle case.
		var result []GithubWorkItemDerivationCandidate
		for _, team := range derived.keyHoldersOfProvider(key, subject.Provider) {
			result = append(result, GithubWorkItemDerivationCandidate{
				Source: "issue_project", TeamID: GithubWorkItemDerivationStringPointer(team.TeamID), TeamName: GithubWorkItemDerivationStringPointer(GithubWorkItemDerivationFirstNonEmpty(team.TeamName, team.TeamID)),
				TeamProvider: strings.TrimSpace(team.Provider), TeamResolved: true,
				Confidence: "high", Evidence: "issue_project_key=" + key,
				IsPrimary: 1, Specificity: 50, UpdatedAt: NormalizedDerivationTime(time.Time{}),
			})
		}
		if len(result) > 0 {
			return result
		}
	}
	return nil
}

func WorkItemDerivationScope(subject GithubWorkItemDerivationSubject) string {
	if subject.Provider == "jira" && subject.ProjectKey != nil {
		return *subject.ProjectKey
	}
	if gitLabSubjectNamedByKey(subject) {
		return *subject.ProjectKey
	}
	for _, value := range []*string{subject.ProjectID, subject.ProjectName, subject.NativeTeamKey, subject.ProjectKey} {
		if value != nil && *value != "" {
			return *value
		}
	}
	return ""
}

// memberFallbackEvidencePrefix starts the evidence of a manual_fallback
// candidate made by a rule of scope_type "member" (ManualCandidates).
const memberFallbackEvidencePrefix = "manual_fallback:member="

func isMemberFallbackCandidate(candidate GithubWorkItemDerivationCandidate) bool {
	return candidate.Source == "manual_fallback" && strings.HasPrefix(candidate.Evidence, memberFallbackEvidencePrefix)
}

func (derived GithubWorkItemDerivationContext) ManualCandidates(
	subject GithubWorkItemDerivationSubject,
) []GithubWorkItemDerivationCandidate {
	result := []GithubWorkItemDerivationCandidate{}
	for _, rule := range derived.manualFallbacks {
		if rule.Provider != "" && rule.Provider != subject.Provider && rule.ScopeType != "issue_key_prefix" {
			continue
		}
		scopeID := strings.TrimSpace(rule.ScopeID)
		matched := false
		switch rule.ScopeType {
		case "repo":
			// Python compares against a SET built by dropping falsy values
			// (compute_work_items.py:304-309), so a blank scope_id matches
			// nothing. Comparing directly against stringValue(nil) == ""
			// instead made a blank rule match EVERY item with a null repo --
			// one empty config row silently attributing the whole tenant to
			// one team. GithubWorkItemDerivationScopeMatch reproduces the set
			// semantics: empty candidates are dropped and an empty scope_id
			// can never match.
			// Only a pull / merge request matches a repo rule through its own repo: an
			// issue has no repository field of its own (its repositories are its linked
			// pull requests').
			matched = GithubWorkItemDerivationIsPullOrMergeRequestType(subject.Provider, subject.Type) &&
				GithubWorkItemDerivationScopeMatch(scopeID,
					append([]string{GithubWorkItemDerivationStringValue(subject.RepoID)}, GitLabProjectNames(subject)...)...)
		case "project":
			candidates := []string{
				GithubWorkItemDerivationStringValue(subject.ProjectID),
				GithubWorkItemDerivationStringValue(subject.ProjectKey),
				WorkItemDerivationScope(subject),
			}
			if len(subject.GitLabPaths) > 0 || gitLabSubjectNamedByCatalogID(subject) {
				candidates = append([]string{GithubWorkItemDerivationStringValue(subject.ProjectID)}, GitLabProjectNames(subject)...)
			}
			matched = GithubWorkItemDerivationScopeMatch(scopeID, candidates...)
		case "member":
			for _, assignee := range subject.Assignees {
				// Python's member_ids drops falsy assignees, so a blank
				// assignee cannot be matched by a blank rule either.
				if scopeID == "" || assignee == "" {
					continue
				}
				matched = matched || NormalizeDerivationIdentity(scopeID) == NormalizeDerivationIdentity(assignee)
			}
		case "issue_key_prefix":
			prefix := GithubWorkItemIssueKeyPrefix(subject.WorkItemID)
			matched = prefix != "" && prefix == strings.ToUpper(scopeID)
		}
		if !matched {
			continue
		}
		evidence := fmt.Sprintf("manual_fallback:%s=%s", rule.ScopeType, rule.ScopeID)
		if rule.Reason != "" {
			evidence += " (" + rule.Reason + ")"
		}
		result = append(result, derived.bindCandidateTeam(GithubWorkItemDerivationCandidate{
			Source: "manual_fallback", TeamID: GithubWorkItemDerivationStringPointer(rule.TeamID), TeamName: GithubWorkItemDerivationStringPointer(GithubWorkItemDerivationFirstNonEmpty(rule.TeamName, rule.TeamID)),
			Confidence: "manual", Evidence: evidence, IsPrimary: 1,
			Priority: rule.Priority, UpdatedAt: NormalizedDerivationTime(time.Time{}),
		}, subject.Provider, bindProviderNeutral))
	}
	return result
}

// GithubWorkItemDerivationScopeMatch mirrors Python's `scope_id in {...}`
// where the set is built by dropping falsy values: an empty scope_id matches
// nothing, and an empty candidate is not a member.
func GithubWorkItemDerivationScopeMatch(scopeID string, candidates ...string) bool {
	if scopeID == "" {
		return false
	}
	for _, candidate := range candidates {
		if candidate != "" && strings.TrimSpace(candidate) == scopeID {
			return true
		}
	}
	return false
}

func GithubWorkItemIssueKeyPrefix(workItemID string) string {
	_, suffix, found := strings.Cut(workItemID, ":")
	if !found {
		return ""
	}
	match := GithubWorkItemIssueKeyPattern.FindStringSubmatch(strings.TrimSpace(suffix))
	if len(match) != 2 {
		return ""
	}
	return strings.ToUpper(match[1])
}

func RankDerivationCandidates(
	candidates []GithubWorkItemDerivationCandidate,
) []GithubWorkItemDerivationCandidate {
	sort.SliceStable(candidates, func(left, right int) bool {
		a, b := candidates[left], candidates[right]
		// Only is_primary = 1 ranks first: a co-owner fact (2) ranks with
		// the facts that are not primary.
		if aMain, bMain := a.IsPrimary == AttributionPrimary, b.IsPrimary == AttributionPrimary; aMain != bMain {
			return aMain
		}
		if a.Specificity != b.Specificity {
			return a.Specificity > b.Specificity
		}
		if a.Priority != b.Priority {
			return a.Priority < b.Priority
		}
		if !a.UpdatedAt.Equal(b.UpdatedAt) {
			return a.UpdatedAt.After(b.UpdatedAt)
		}
		if leftTeamID, rightTeamID := GithubWorkItemDerivationStringValue(a.TeamID), GithubWorkItemDerivationStringValue(b.TeamID); leftTeamID != rightTeamID {
			return leftTeamID < rightTeamID
		}
		if leftTeamName, rightTeamName := GithubWorkItemDerivationStringValue(a.TeamName), GithubWorkItemDerivationStringValue(b.TeamName); leftTeamName != rightTeamName {
			return leftTeamName < rightTeamName
		}
		if a.Confidence != b.Confidence {
			return a.Confidence < b.Confidence
		}
		if a.Evidence != b.Evidence {
			return a.Evidence < b.Evidence
		}
		return a.Source < b.Source
	})
	return candidates
}

func DedupeDerivationCandidates(
	candidates []GithubWorkItemDerivationCandidate,
) []GithubWorkItemDerivationCandidate {
	result := make([]GithubWorkItemDerivationCandidate, 0, len(candidates))
	seen := map[string]struct{}{}
	for _, candidate := range candidates {
		key := fmt.Sprintf("%s\x00%s\x00%s\x00%s\x00%s\x00%d\x00%d\x00%d\x00%s",
			candidate.Source, GithubWorkItemDerivationStringValue(candidate.TeamID), GithubWorkItemDerivationStringValue(candidate.TeamName),
			candidate.Confidence, candidate.Evidence, candidate.IsPrimary,
			candidate.Specificity, candidate.Priority, candidate.UpdatedAt.UTC().Format(time.RFC3339Nano))
		if _, duplicate := seen[key]; duplicate {
			continue
		}
		seen[key] = struct{}{}
		result = append(result, candidate)
	}
	return result
}

func SameDerivationCandidate(left, right GithubWorkItemDerivationCandidate) bool {
	return left.Source == right.Source && GithubWorkItemDerivationStringValue(left.TeamID) == GithubWorkItemDerivationStringValue(right.TeamID) &&
		GithubWorkItemDerivationStringValue(left.TeamName) == GithubWorkItemDerivationStringValue(right.TeamName) && left.Confidence == right.Confidence &&
		left.Evidence == right.Evidence && left.Specificity == right.Specificity &&
		left.Priority == right.Priority && left.UpdatedAt.Equal(right.UpdatedAt)
}

// GithubWorkItemDerivationDonorRow is a donor item's own primary attribution
// row: the team (and its source) an item copies through a linked issue
// (team-attribution.md section 0: PR/MR attribution comes from an actual
// linked issue donor row, CHAOS-9460). A row this context resolves carries the
// team's identity as resolved (TeamResolved, with its provider: empty for an
// admin team); a row read from work_item_team_attributions, which does not
// record the team's provider, is bound when it is used.
type GithubWorkItemDerivationDonorRow struct {
	TeamID, TeamName, TeamProvider, Source string
	TeamResolved                           bool
}

// linkedIssueDonorSources are the sources of a row that gives its team to a
// linked item: a team the item holds on its own, never an inherited,
// membership, fallback or unassigned row. An issue's repo_ownership row is
// not one: it is the owner of a linked pull request's repository, and a pull
// request linked to the issue would take it over a second hop.
var linkedIssueDonorSources = map[string]bool{
	"native_team": true, "issue_project": true, "project_ownership": true,
}

// IsLinkedIssueDonorSource reports whether a row of this source gives its team
// to a linked item (linkedIssueDonorSources).
func IsLinkedIssueDonorSource(source string) bool {
	return linkedIssueDonorSources[source]
}

// Reasons a donor row is refused as a linked_issue donor (LinkedIssueDonorRefusal).
const (
	LinkedIssueDonorRefusedPullKind  = "pr_kind"
	LinkedIssueDonorRefusedEmptyType = "empty_type"
	LinkedIssueDonorRefusedUnknown   = "unknown"
)

// LinkedIssueDonorRefusal is the one test of "the donor of a linked_issue row must be an issue" (CHAOS-14013),
// used by the cascade (BuildLinkedIssueIndexFromRows) and by the donor-change backstop. It returns "" when
// the donor is an issue, else the reason: the donor is a pull or merge request of its provider
// (pr_kind), its Type is empty (empty_type: a writer gap is never read as an issue), or it is not among the
// known subjects (unknown). One predicate for every provider: the edge pull request -> pull request is not
// an edge of the Repository <> Pull request <> Issue <> Project tree.
func LinkedIssueDonorRefusal(subject GithubWorkItemDerivationSubject, known bool) string {
	if !known {
		return LinkedIssueDonorRefusedUnknown
	}
	itemType := strings.TrimSpace(subject.Type)
	if itemType == "" {
		return LinkedIssueDonorRefusedEmptyType
	}
	if GithubWorkItemDerivationIsPullOrMergeRequestType(strings.TrimSpace(subject.Provider), itemType) {
		return LinkedIssueDonorRefusedPullKind
	}
	return ""
}

// OwnDonorRows is the primary row this context gives each item of ids on its
// own (without a linked issue): the row a run that writes those items in this
// context writes for them.
func (derived GithubWorkItemDerivationContext) OwnDonorRows(
	subjects map[string]GithubWorkItemDerivationSubject, ids map[string]struct{},
) map[string]GithubWorkItemDerivationDonorRow {
	rows := map[string]GithubWorkItemDerivationDonorRow{}
	for id := range ids {
		subject, ok := subjects[id]
		if !ok {
			continue
		}
		teamID, teamName, candidates := derived.ResolveWithoutLinked(subject)
		if teamID == nil {
			continue
		}
		for _, candidate := range candidates {
			if candidate.IsPrimary == 1 {
				rows[id] = GithubWorkItemDerivationDonorRow{
					TeamID: *teamID, TeamName: GithubWorkItemDerivationFirstNonEmpty(GithubWorkItemDerivationStringValue(teamName), *teamID),
					TeamProvider: candidate.TeamProvider, Source: candidate.Source,
					TeamResolved: true,
				}
				break
			}
		}
	}
	return rows
}

// bindStoredDonorTeam binds the team of a stored donor row, which records the
// team's id and name but not its provider: the catalog team with that id and
// that name (an admin team and a provider team can share an id), the one of
// the donor's provider first, an active one before an inactive one; with no
// team of that name, the team the id names for an item of the donor's
// provider, as an ownership fact of the donor would bind it. The row's own
// name is kept.
func (derived GithubWorkItemDerivationContext) bindStoredDonorTeam(
	candidate GithubWorkItemDerivationCandidate, storedName, donorProvider string,
) GithubWorkItemDerivationCandidate {
	var named, activeNamed []GithubWorkItemDerivationTeamFact
	for _, team := range derived.catalogTeamsByID[strings.TrimSpace(GithubWorkItemDerivationStringValue(candidate.TeamID))] {
		if storedName == "" || strings.TrimSpace(team.TeamName) != strings.TrimSpace(storedName) {
			continue
		}
		named = append(named, team)
		if !team.Inactive {
			activeNamed = append(activeNamed, team)
		}
	}
	for _, teams := range [][]GithubWorkItemDerivationTeamFact{activeNamed, named} {
		if len(teams) == 0 {
			continue
		}
		picked := teams[0]
		if own := teamsForItemProvider(teams, donorProvider); len(own) > 0 {
			picked = own[0]
		}
		candidate.TeamProvider, candidate.TeamResolved = strings.TrimSpace(picked.Provider), true
		return candidate
	}
	return derived.bindCandidateTeam(candidate, donorProvider, bindProviderFact)
}

// BuildLinkedIssueIndex resolves each team-less item to the team of a linked,
// first-class-attributed donor, every subject's row taken as this context
// gives it (OwnDonorRows). It is the reference shape the frozen oracles run;
// a writer uses BuildLinkedIssueIndexFromRows with the donor rows it holds.
func (derived GithubWorkItemDerivationContext) BuildLinkedIssueIndex(
	provider string,
	subjects map[string]GithubWorkItemDerivationSubject,
	dependencies []GithubWorkItemDerivationDependencyEdge,
	storedOnly map[GithubWorkItemDerivationEdgeKey]bool,
) (map[string][3]string, int, int) {
	all := make(map[string]struct{}, len(subjects))
	for id := range subjects {
		all[id] = struct{}{}
	}
	teams, _, rescues, crossProviderRescues := derived.BuildLinkedIssueIndexFromRows(provider, subjects, derived.OwnDonorRows(subjects, all), dependencies, storedOnly)
	return teams, rescues, crossProviderRescues
}

// linkedIssueEvidence is the evidence of an item's linked_issue row.
func (derived GithubWorkItemDerivationContext) linkedIssueEvidence(workItemID string) string {
	if evidence, ok := derived.LinkedIssueEvidence[workItemID]; ok {
		return evidence
	}
	return "linked_issue=" + workItemID
}

// linkedIssueSubjectIndexes is what the linked_issue index reads of the subjects: which items have a native team
// of their own (they never inherit) and which Jira or Linear issue each issue key names (a key two items hold
// names none).
func (derived GithubWorkItemDerivationContext) linkedIssueSubjectIndexes(
	subjects map[string]GithubWorkItemDerivationSubject,
) (map[string]bool, map[string]string) {
	baseNative := map[string]bool{}
	keyIndex := map[string]string{}
	ambiguous := map[string]bool{}
	for _, subject := range subjects {
		baseNative[subject.WorkItemID] = derived.NativeTeamCandidate(subject) != nil
		if (subject.Provider == "linear" || subject.Provider == "jira") && strings.Contains(subject.WorkItemID, ":") {
			_, suffix, _ := strings.Cut(subject.WorkItemID, ":")
			key := strings.ToUpper(strings.TrimSpace(suffix))
			if ambiguous[key] {
				continue
			}
			if existing, exists := keyIndex[key]; exists && existing != subject.WorkItemID {
				delete(keyIndex, key)
				ambiguous[key] = true
			} else {
				keyIndex[key] = subject.WorkItemID
			}
		}
	}
	return baseNative, keyIndex
}

// LinkedIssueDonorRefusalCounts counts, by reason, the distinct donor targets that the inheritable edges
// of items without a native team of their own point at and that LinkedIssueDonorRefusal refuses: the same
// edges BuildLinkedIssueIndexFromRows evaluates, so an item with no edge counts nothing. A key target no
// item resolves to counts as unknown. A caller logs it at Info so a writer that leaves Type empty shows up.
// Nil when nothing is refused.
func (derived GithubWorkItemDerivationContext) LinkedIssueDonorRefusalCounts(
	subjects map[string]GithubWorkItemDerivationSubject,
	dependencies []GithubWorkItemDerivationDependencyEdge,
) map[string]int {
	baseNative, keyIndex := derived.linkedIssueSubjectIndexes(subjects)
	seen := map[string]string{}
	for _, dependency := range LatestGitHubWorkItemDerivationDependencies(dependencies) {
		if !GithubWorkItemDerivationInheritableRelationships[dependency.RelationshipType] || baseNative[dependency.SourceWorkItemID] {
			continue
		}
		target := dependency.TargetWorkItemID
		if strings.HasPrefix(target, "extkey:") {
			target = keyIndex[strings.ToUpper(strings.TrimSpace(strings.TrimPrefix(target, "extkey:")))]
		}
		reason := LinkedIssueDonorRefusedUnknown
		if target != "" {
			subject, known := subjects[target]
			reason = LinkedIssueDonorRefusal(subject, known)
		}
		if reason != "" {
			// One donor is one count: by the resolved work item, so a direct id and an issue key that name the
			// same item count once; a key no item resolves to is told apart by its own text.
			key := target
			if target == "" {
				key = dependency.TargetWorkItemID
			}
			seen[key] = reason
		}
	}
	var counts map[string]int
	for _, reason := range seen {
		if counts == nil {
			counts = map[string]int{}
		}
		counts[reason]++
	}
	return counts
}

// BuildLinkedIssueIndexFromRows resolves each team-less item to the team of a
// linked donor (an issue: LinkedIssueDonorRefusal) own primary row in donorRows, copied as it is and never
// resolved again on the item's day (CHAOS-9460): a donor whose row is not in
// donorRows, or whose row's source is not one of linkedIssueDonorSources,
// gives nothing. It returns, beside each item's team, the evidence of its
// linked_issue row: "linked_issue=<donor id>;dependency_type=<relationship>;
// donor_provider=<donor provider>;donor_source=<donor row source>".
//
// It additionally reports how many of those inheritances rest on an edge that
// exists ONLY in the store (rescues) and how many of THOSE reach a donor in a
// different provider (the CHAOS-3978 population). The counts are derived from
// the same winning edge the attribution uses, never re-estimated, so an
// observation of N is a claim about N specific attributions.
func (derived GithubWorkItemDerivationContext) BuildLinkedIssueIndexFromRows(
	provider string,
	subjects map[string]GithubWorkItemDerivationSubject,
	donorRows map[string]GithubWorkItemDerivationDonorRow,
	dependencies []GithubWorkItemDerivationDependencyEdge,
	storedOnly map[GithubWorkItemDerivationEdgeKey]bool,
) (map[string][3]string, map[string]string, int, int) {
	donors := map[string][3]string{}
	for id, row := range donorRows {
		if row.TeamID == "" || !linkedIssueDonorSources[row.Source] {
			continue
		}
		// The donor must be an issue (CHAOS-14013), decided before the team test and the winner pick, so
		// another issue donor of the same item still gives its team.
		donorSubject, donorKnown := subjects[id]
		if LinkedIssueDonorRefusal(donorSubject, donorKnown) != "" {
			continue
		}
		teamName := GithubWorkItemDerivationFirstNonEmpty(row.TeamName, row.TeamID)
		bound := GithubWorkItemDerivationCandidate{
			TeamID: GithubWorkItemDerivationStringPointer(row.TeamID), TeamName: GithubWorkItemDerivationStringPointer(teamName),
			TeamProvider: row.TeamProvider, TeamResolved: row.TeamResolved,
		}
		if !bound.TeamResolved {
			bound = derived.bindStoredDonorTeam(bound, row.TeamName, subjects[id].Provider)
		}
		// A donor whose team is inactive is no donor: it is left out before
		// the winner is picked, so another linked donor still gives its team.
		if derived.candidateNamesInactiveTeam(bound) {
			continue
		}
		if row.TeamName != "" {
			bound.TeamName = GithubWorkItemDerivationStringPointer(row.TeamName)
		}
		donors[id] = [3]string{row.TeamID, GithubWorkItemDerivationFirstNonEmpty(GithubWorkItemDerivationStringValue(bound.TeamName), teamName), bound.TeamProvider}
	}
	baseNative, keyIndex := derived.linkedIssueSubjectIndexes(subjects)
	edgesBySource := map[string][]LinkedIssueEdge{}
	for _, dependency := range LatestGitHubWorkItemDerivationDependencies(dependencies) {
		if !GithubWorkItemDerivationInheritableRelationships[dependency.RelationshipType] || baseNative[dependency.SourceWorkItemID] {
			continue
		}
		target := dependency.TargetWorkItemID
		if strings.HasPrefix(target, "extkey:") {
			target = keyIndex[strings.ToUpper(strings.TrimSpace(strings.TrimPrefix(target, "extkey:")))]
		}
		if target == "" {
			continue
		}
		edgesBySource[dependency.SourceWorkItemID] = append(edgesBySource[dependency.SourceWorkItemID], LinkedIssueEdge{
			Target: target, Relationship: dependency.RelationshipType,
			StoredOnly: storedOnly[GithubWorkItemDerivationEdgeKey{
				Source:           dependency.SourceWorkItemID,
				Target:           dependency.TargetWorkItemID,
				RelationshipType: dependency.RelationshipType,
			}],
		})
	}
	result := map[string][3]string{}
	evidence := map[string]string{}
	rescues := 0
	crossProviderRescues := 0
	for source, edges := range edgesBySource {
		// The tier set is chosen BEFORE the usable-donor filter: a native
		// edge whose donor gives no team leaves the item without a row; a
		// lower-tier donor never stands in for it.
		var winner LinkedIssueEdge
		found := false
		for _, edge := range SelectLinkedIssueEdges(source, edges, derived.LinkTiers) {
			if _, usable := donors[edge.Target]; usable {
				winner, found = edge, true
				break
			}
		}
		if !found {
			continue
		}
		result[source] = donors[winner.Target]
		evidence[source] = fmt.Sprintf("linked_issue=%s;dependency_type=%s;donor_provider=%s;donor_source=%s",
			winner.Target, winner.Relationship, strings.TrimSpace(subjects[winner.Target].Provider), donorRows[winner.Target].Source)
		if winner.Tier != "" {
			evidence[source] += ";link_tier=" + winner.Tier
		}
		if !winner.StoredOnly {
			continue
		}
		rescues++
		// Cross-provider is decided by the DONOR's provider, not by the edge's
		// provenance string: `linear_attachment` is today's whole population,
		// but the defect is structural (one provider's sync mints the edge,
		// another provider's writer needs it), so the observation must count
		// the structure rather than one extractor's name.
		if donor, exists := subjects[winner.Target]; exists &&
			strings.TrimSpace(donor.Provider) != strings.TrimSpace(provider) {
			crossProviderRescues++
		}
	}
	return result, evidence, rescues, crossProviderRescues
}

// LinkedIssueEdge is one inheritable edge of an item, its target already
// resolved to a work item id.
type LinkedIssueEdge struct {
	Target       string
	Relationship string
	// Tier is set by SelectLinkedIssueEdges: the provenance tier of the link of
	// record of the (source, target) pair; empty for a source that is not a
	// pull or merge request.
	Tier       string
	StoredOnly bool
}

// IsPullRequestSource reports whether a work item id names a pull request
// (`ghpr:<repo>#<n>`) or a merge request (`gitlab:<path>!<n>`), the sources
// that have a link of record; the rule is the work-graph parser's
// (issueprlinks.ParsePRSource). A GitLab issue is `gitlab:<path>#<n>`: not one.
func IsPullRequestSource(workItemID string) bool {
	rest, separator, ok := "", "", false
	if rest, ok = strings.CutPrefix(workItemID, "ghpr:"); ok {
		separator = "#"
	} else if rest, ok = strings.CutPrefix(workItemID, "gitlab:"); ok {
		separator = "!"
	} else {
		return false
	}
	index := strings.LastIndex(rest, separator)
	if index <= 0 {
		return false
	}
	number, err := strconv.ParseUint(rest[index+1:], 10, 32)
	return err == nil && number > 0
}

// SelectLinkedIssueEdges orders the donors an item may copy: the one rule of
// the cascade (BuildLinkedIssueIndexFromRows) and of the donor-change trigger.
// For a pull or merge request the link of record is work_graph_issue_pr: an
// edge whose (source, target) pair has no row is no donor, and only the edges
// of the best tier present stay (native over explicit_text over heuristic; a
// pull request with a native link takes nothing lower, chris 2026-10-15). The
// rest are in target id then relationship order. Any other source has no link
// of record and keeps that id order.
func SelectLinkedIssueEdges(source string, edges []LinkedIssueEdge, tiers map[LinkPair]string) []LinkedIssueEdge {
	selected := make([]LinkedIssueEdge, 0, len(edges))
	if IsPullRequestSource(source) {
		best := 0
		for _, edge := range edges {
			edge.Tier = tiers[LinkPair{PullRequest: source, Issue: edge.Target}]
			rank := linktier.Rank(edge.Tier)
			if rank == 0 {
				continue
			}
			if rank > best {
				best = rank
				selected = selected[:0]
			}
			if rank == best {
				selected = append(selected, edge)
			}
		}
	} else {
		selected = append(selected, edges...)
	}
	sort.Slice(selected, func(left, right int) bool {
		if selected[left].Target != selected[right].Target {
			return selected[left].Target < selected[right].Target
		}
		return selected[left].Relationship < selected[right].Relationship
	})
	return selected
}

func (derived GithubWorkItemDerivationContext) ResolveWithoutLinked(
	subject GithubWorkItemDerivationSubject,
) (*string, *string, []GithubWorkItemDerivationCandidate) {
	saved := derived.LinkedIssue
	derived.LinkedIssue = nil
	teamID, teamName, candidates := derived.Resolve(subject)
	derived.LinkedIssue = saved
	return teamID, teamName, candidates
}

// teamNewestRowInactive: the newest row decides, so a team that was set
// inactive and then active again is active. The text is the one of package
// teamactive, which the repository and member resolvers of the daily metric
// families use.
const teamNewestRowInactive = teamactive.NewestRowInactive

// dropInactiveTeamCandidates is the one rule for which teams take part in
// attribution: a candidate that names an inactive team is dropped, whatever
// path produced it (project key, native team key, ownership, membership,
// linked issue, manual fallback), and the cascade goes on as if that path had
// no candidate. It is applied once, to the candidates of every source, so a
// new path cannot forget it. Inactive teams stay in teamsKnownFromCatalog.
// It reads the bound team (provider, id) of the candidate: an inactive team of
// another provider with the same id does not drop the item's own active team.
// A TeamNeutral candidate is dropped when any team with its id is inactive. A
// candidate with a team that is not bound is dropped too.
func (derived GithubWorkItemDerivationContext) dropInactiveTeamCandidates(
	bySource map[string][]GithubWorkItemDerivationCandidate,
) {
	for source, candidates := range bySource {
		kept := candidates[:0:0]
		for _, candidate := range candidates {
			if derived.candidateNamesInactiveTeam(candidate) {
				continue
			}
			kept = append(kept, candidate)
		}
		bySource[source] = kept
	}
}

// candidateNamesInactiveTeam is the single test of "this candidate's team is
// inactive": dropInactiveTeamCandidates and the ResolveMembership gate both
// use it, so a team that takes no work item is never counted as a member team
// either.
func (derived GithubWorkItemDerivationContext) candidateNamesInactiveTeam(
	candidate GithubWorkItemDerivationCandidate,
) bool {
	if candidate.TeamID == nil {
		return false
	}
	if !candidate.TeamResolved {
		return true
	}
	if candidate.TeamNeutral {
		_, inactive := derived.inactiveTeamIDs[strings.TrimSpace(*candidate.TeamID)]
		return inactive
	}
	_, inactive := derived.inactiveTeams[AttributionMapKey(candidate.TeamProvider, *candidate.TeamID)]
	return inactive
}

// activeMembershipCandidates binds the candidates to their team for an item of
// the given provider (the untyped rosters are bound only later, per item) and
// keeps those of active teams.
func (derived GithubWorkItemDerivationContext) activeMembershipCandidates(
	provider string, candidates []GithubWorkItemDerivationCandidate,
) []GithubWorkItemDerivationCandidate {
	var kept []GithubWorkItemDerivationCandidate
	for _, candidate := range candidates {
		candidate = derived.bindCandidateTeam(candidate, provider, bindProviderFact)
		if !derived.candidateNamesInactiveTeam(candidate) {
			kept = append(kept, candidate)
		}
	}
	return kept
}

// LoadTeams reads the teams of one organization, the inactive ones flagged
// (Inactive), so the cascade knows them but never resolves to them.
func (source ClickHouseFactSource) LoadTeams(
	ctx context.Context, orgID string,
) ([]GithubWorkItemDerivationTeamFact, error) {
	rows, err := source.Conn.Query(ctx, `
SELECT provider, id,
       argMax(name, (updated_at, last_synced, name)),
       argMax(project_keys, (updated_at, last_synced, toJSONString(project_keys))),
       ifNull((argMax(tuple(native_team_key), (updated_at, last_synced, ifNull(native_team_key, '')))).1, ''),
       max(updated_at),
       `+teamNewestRowInactive+`
FROM teams
WHERE org_id = ?
GROUP BY provider, id, org_id
ORDER BY provider, id
LIMIT ?`, orgID, GithubWorkItemDerivationContextLimit+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []GithubWorkItemDerivationTeamFact{}
	for rows.Next() {
		var fact GithubWorkItemDerivationTeamFact
		if err := rows.Scan(&fact.Provider, &fact.TeamID, &fact.TeamName, &fact.ProjectKeys, &fact.NativeTeamKey, &fact.UpdatedAt, &fact.Inactive); err != nil {
			return nil, err
		}
		result = append(result, fact)
		if len(result) > GithubWorkItemDerivationContextLimit {
			return nil, &providerfoundation.EffectBoundError{Limit: "derivation_context", Rows: len(result)}
		}
	}
	return result, rows.Err()
}

// team_project_ownership.project_key is Nullable(String); tuple-wrapped
// below so argMax cannot skip the newest row when it carries NULL.
func (source ClickHouseFactSource) LoadProjects(
	ctx context.Context, orgID string, asOf time.Time,
) ([]GithubWorkItemDerivationProjectFact, error) {
	rows, err := source.Conn.Query(ctx, `
SELECT g.provider, g.team_id, ifNull(nullIf(t.name, ''), g.team_id),
       g.project_id, g.project_key, g.is_primary, g.specificity, g.priority, g.updated_at
FROM (
  SELECT o.org_id, o.provider, o.project_id, o.team_id,
         (argMax(tuple(o.project_key), (o.version_at, o.valid_from))).1 AS project_key,
         argMax(o.is_primary, (o.version_at, o.valid_from)) AS is_primary,
         argMax(o.specificity, (o.version_at, o.valid_from)) AS specificity,
         argMax(o.priority, (o.version_at, o.valid_from)) AS priority,
         max(o.version_at) AS updated_at
  FROM (
    SELECT v.org_id, v.provider, v.project_id, v.team_id, v.source, v.valid_from,
           (argMax(tuple(v.project_key), v.updated_at)).1 AS project_key,
           (argMax(tuple(v.valid_to), v.updated_at)).1 AS valid_to,
           argMax(v.is_primary, v.updated_at) AS is_primary,
           argMax(v.specificity, v.updated_at) AS specificity,
           argMax(v.priority, v.updated_at) AS priority,
           max(v.updated_at) AS version_at
    FROM team_project_ownership AS v
    WHERE v.org_id = ?
    GROUP BY v.org_id, v.provider, v.project_id, v.team_id, v.source, v.valid_from
  ) AS o
  WHERE o.valid_from <= ? AND (o.valid_to IS NULL OR o.valid_to > ?)
  GROUP BY o.org_id, o.provider, o.project_id, o.team_id
) AS g
LEFT JOIN (
  SELECT org_id, id, argMax(name, (updated_at, last_synced, name)) AS name
  FROM teams
  GROUP BY org_id, id
) AS t ON t.org_id = g.org_id AND t.id = g.team_id
ORDER BY g.provider, g.project_id, g.team_id
LIMIT ?`, orgID, asOf, asOf, GithubWorkItemDerivationContextLimit+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []GithubWorkItemDerivationProjectFact{}
	for rows.Next() {
		var fact GithubWorkItemDerivationProjectFact
		var isPrimary uint8
		var specificity uint16
		var priority int32
		if err := rows.Scan(&fact.Provider, &fact.TeamID, &fact.TeamName, &fact.ProjectID, &fact.ProjectKey, &isPrimary, &specificity, &priority, &fact.UpdatedAt); err != nil {
			return nil, err
		}
		fact.IsPrimary = int(isPrimary)
		fact.Specificity = int(specificity)
		fact.Priority = int(priority)
		result = append(result, fact)
		if len(result) > GithubWorkItemDerivationContextLimit {
			return nil, &providerfoundation.EffectBoundError{Limit: "derivation_context", Rows: len(result)}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	result, remapped, dropped, err := source.remapLegacyGitLabProjectFacts(ctx, orgID, result)
	if err != nil {
		return nil, err
	}
	if source.OnLegacyGitLabOwnership != nil && remapped+dropped > 0 {
		source.OnLegacyGitLabOwnership(ctx, remapped, dropped)
	}
	return result, nil
}

// loadReposOwnershipWindow is the validity test of an ownership row at {as_of}: the one rule of package ownershipwindow
// (the first recorded owners apply before a repository's first record, D5987 option C, CHAOS-10517), the window of
// teamownership's readers. An inactive team's row is not filtered here: the cascade drops it
// (dropInactiveTeamCandidates) and the fragment keeps it out of the first record.
var loadReposOwnershipWindow = ownershipwindow.Window(ownershipwindow.Names{Org: "org_id", AsOf: "as_of"})

// loadReposQuery is the LoadRepos statement with the ownership window rendered into it.
func loadReposQuery(window string) string {
	return `
SELECT g.provider, g.team_id, ifNull(nullIf(t.name, ''), g.team_id),
       toString(g.repo_id), g.repo_full_name, g.is_primary, g.specificity, g.priority, g.updated_at
FROM (
  SELECT o.org_id, o.provider, o.repo_full_name, o.team_id,
         (argMax(tuple(o.repo_id), (o.version_at, o.valid_from))).1 AS repo_id,
         argMax(o.is_primary, (o.version_at, o.valid_from)) AS is_primary,
         argMax(o.specificity, (o.version_at, o.valid_from)) AS specificity,
         argMax(o.priority, (o.version_at, o.valid_from)) AS priority,
         max(o.version_at) AS updated_at
  FROM (
    SELECT v.org_id, v.provider, v.repo_full_name, v.team_id, v.source, v.valid_from,
           (argMax(tuple(v.repo_id), v.updated_at)).1 AS repo_id,
           (argMax(tuple(v.valid_to), v.updated_at)).1 AS valid_to,
           argMax(v.is_primary, v.updated_at) AS is_primary,
           argMax(v.specificity, v.updated_at) AS specificity,
           argMax(v.priority, v.updated_at) AS priority,
           max(v.updated_at) AS version_at
    FROM team_repo_ownership AS v
    WHERE v.org_id = {org_id:String}
    GROUP BY v.org_id, v.provider, v.repo_full_name, v.team_id, v.source, v.valid_from
  ) AS o
  LEFT JOIN (
    SELECT org_id, provider, id, repo, 1 AS matched
    FROM repos FINAL
    WHERE org_id = {org_id:String}
  ) AS r
    ON r.org_id = o.org_id
       AND r.provider = o.provider
       AND lower(r.repo) = lower(o.repo_full_name)
  WHERE ` + window + `
  GROUP BY o.org_id, o.provider, o.repo_full_name, o.team_id
) AS g
LEFT JOIN (
  SELECT org_id, id, argMax(name, (updated_at, last_synced, name)) AS name
  FROM teams
  GROUP BY org_id, id
) AS t ON t.org_id = g.org_id AND t.id = g.team_id
ORDER BY g.provider, g.repo_full_name, g.team_id
LIMIT {row_limit:UInt64}`
}

// team_repo_ownership.repo_id is Nullable(UUID); tuple-wrapped below so
// argMax cannot skip the newest row when it carries NULL.
//
// Named {org_id:String}/{as_of:DateTime64(3, 'UTC')} parameters, not
// positional `?`: this driver round-trips a positional `?` bound to a
// time.Time at whole-SECOND precision (confirmed empirically -- SELECT
// toString(?) with a sub-second time.Time argument returns the value
// with its fraction dropped), so `o.valid_from <= ?` can read a row written
// earlier in the SAME wall-clock second as not-yet-valid for up to a full
// second. The named form preserves the DateTime64(3) scale -- same
// established fix as internal/teamownership's OwnedRepoIDs/
// AuthoritativeOwnersByRepo and internal/queryapi/teamscope's
// RepoCondition, all readers of this same table. asOf is formatted as a
// literal string, not bound as a raw time.Time: clickhouse-go renders a
// bare time.Time bound to a {name:DateTime64(...)} placeholder as a
// `toDateTime(...)` expression, and the server REJECTS that ("cannot be
// parsed as DateTime64(3, 'UTC')... isn't parsed completely") -- a named
// parameter is parsed as a literal, not evaluated as an expression. Same
// documented fix as
// internal/jobs/metrics/remaining/dora_native_clickhouse.go's
// dateTime64Argument/DateTime64Argument.
// LoadRepos carries co-owner rows (is_primary = 2): a co-owner is never the
// item's primary row but a co-owner row of it, so a repository with co-owners
// only gives no primary from repository ownership.
func (source ClickHouseFactSource) LoadRepos(
	ctx context.Context, orgID string, asOf time.Time,
) ([]GithubWorkItemDerivationRepoFact, error) {
	rows, err := source.Conn.Query(ctx, loadReposQuery(loadReposOwnershipWindow),
		clickhouse.Named("org_id", orgID), clickhouse.Named("as_of", asOf.UTC().Format("2006-01-02 15:04:05.000")),
		clickhouse.Named("row_limit", uint64(GithubWorkItemDerivationContextLimit+1)))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []GithubWorkItemDerivationRepoFact{}
	for rows.Next() {
		var fact GithubWorkItemDerivationRepoFact
		var isPrimary uint8
		var specificity uint16
		var priority int32
		if err := rows.Scan(&fact.Provider, &fact.TeamID, &fact.TeamName, &fact.RepoID, &fact.RepoFullName, &isPrimary, &specificity, &priority, &fact.UpdatedAt); err != nil {
			return nil, err
		}
		fact.IsPrimary = int(isPrimary)
		fact.Specificity = int(specificity)
		fact.Priority = int(priority)
		result = append(result, fact)
		if len(result) > GithubWorkItemDerivationContextLimit {
			return nil, &providerfoundation.EffectBoundError{Limit: "derivation_context", Rows: len(result)}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	result, remapped, ambiguous, err := source.remapLegacyGitLabRepoFacts(ctx, orgID, result)
	if err != nil {
		return nil, err
	}
	if source.OnLegacyGitLabOwnership != nil && remapped+ambiguous > 0 {
		source.OnLegacyGitLabOwnership(ctx, remapped, ambiguous)
	}
	return source.resolveGitHubRepoNameFacts(ctx, orgID, result)
}

// GithubWorkItemDerivationAdminIdentity is one row of the ClickHouse
// `identities` table (canonical_id -> team_ids, provider_identities) --
// admin-authored via `/org/admin/identities`.
type GithubWorkItemDerivationAdminIdentity struct {
	CanonicalID        string
	Email              *string
	ProviderIdentities string
	TeamIDs            []string
	UpdatedAt          time.Time
}

// GithubWorkItemDerivationAdminTeam is one row of the ClickHouse `teams`
// table (id -> manual_members facet roster). ManualMembers is the
// admin-EXCLUSIVE roster, written only by ClickHouseTeamAdminService.
type GithubWorkItemDerivationAdminTeam struct {
	TeamID        string
	Name          string
	ManualMembers []string
}

// LoadMembers builds membership-attribution facts EXCLUSIVELY from
// admin-authored data. CHAOS-4321 (chris's ruling, 2026-08-26 07:09 PT):
// membership-based team attribution (assignee AND author alike) is
// legitimate ONLY for mappings an operator wrote through the admin surface
// (`/org/admin/teams`, `/org/admin/identities`) -- never inferred from
// provider auto-import. Those admin screens write the `identities`
// (canonical_id -> team_ids, provider_identities) and `teams` (id -> members
// facet roster) tables; they never write `team_memberships` (populated
// exclusively by the 4 provider auto-import workers -- see
// src/dev_health_ops/workers/team_autoimport_{github,gitlab,jira,linear}.py
// -- and read by drift/conflict review only, never by attribution).
// `team_memberships` is therefore no longer queried here at all. Mirrors
// Python's load_team_attribution_context identity_rows/admin_team_rows
// (metrics/loaders/clickhouse.py) exactly -- required for the
// live-python-oracle gate (ci/check_go.sh).
//
// An identity's admin-authorized team set is the UNION of:
//   - (a) `identities.team_ids` (its own declared teams), and
//   - (b) any active team whose `teams.manual_members` roster contains one of
//     the identity's facets (canonical_id / email / any provider raw id).
//
// (b) matters because the drift-approval admin action
// (apply_identity_membership_change,
// api/services/configuration/clickhouse_identity_drift.py) writes
// `teams.manual_members` directly without also updating `identities.team_ids` --
// reading `team_ids` alone would silently drop that admin decision. A bare
// `teams.manual_members` facet with no matching `identities` row is not usable on
// its own: it carries no provider tag, so there is no safe way to scope it
// to a work item's Provider for the memberByID lookup in Resolve().
//
// `asOf` is accepted for interface parity with the other load* methods but
// unused: `identities` and `teams` are current-state ReplacingMergeTree
// tables (FINAL-resolved), not temporally versioned facts with a
// valid_from/valid_to window like `team_memberships` was.
func (source ClickHouseFactSource) LoadMembers(
	ctx context.Context, orgID string, _ time.Time,
) (
	[]GithubWorkItemDerivationMemberFact,
	[]GithubWorkItemDerivationUntypedMemberFact,
	error,
) {
	identityRows, err := source.Conn.Query(ctx, `
SELECT canonical_id, email, provider_identities, team_ids, updated_at
FROM identities FINAL
WHERE org_id = ? AND is_active = 1
LIMIT ?`, orgID, GithubWorkItemDerivationContextLimit+1)
	if err != nil {
		return nil, nil, err
	}
	defer identityRows.Close()
	identities := []GithubWorkItemDerivationAdminIdentity{}
	for identityRows.Next() {
		var identity GithubWorkItemDerivationAdminIdentity
		if err := identityRows.Scan(
			&identity.CanonicalID, &identity.Email, &identity.ProviderIdentities,
			&identity.TeamIDs, &identity.UpdatedAt,
		); err != nil {
			return nil, nil, err
		}
		identities = append(identities, identity)
		if len(identities) > GithubWorkItemDerivationContextLimit {
			return nil, nil, &providerfoundation.EffectBoundError{Limit: "derivation_context", Rows: len(identities)}
		}
	}
	if err := identityRows.Err(); err != nil {
		return nil, nil, err
	}

	// CHAOS-4321 fix (chris, 2026-08-26 10:39 PT, after a codex adversarial
	// review HIGH finding): manual_members is the admin-EXCLUSIVE subset of
	// members -- see GithubWorkItemDerivationAdminTeam's doc comment.
	teamRows, err := source.Conn.Query(ctx, `
SELECT id, name, manual_members
FROM teams FINAL
WHERE org_id = ? AND is_active = 1
LIMIT ?`, orgID, GithubWorkItemDerivationContextLimit+1)
	if err != nil {
		return nil, nil, err
	}
	defer teamRows.Close()
	adminTeams := map[string]GithubWorkItemDerivationAdminTeam{}
	teamCount := 0
	for teamRows.Next() {
		var team GithubWorkItemDerivationAdminTeam
		if err := teamRows.Scan(
			&team.TeamID, &team.Name, &team.ManualMembers,
		); err != nil {
			return nil, nil, err
		}
		adminTeams[team.TeamID] = team
		teamCount++
		if teamCount > GithubWorkItemDerivationContextLimit {
			return nil, nil, &providerfoundation.EffectBoundError{Limit: "derivation_context", Rows: teamCount}
		}
	}
	if err := teamRows.Err(); err != nil {
		return nil, nil, err
	}

	// (b) below matches on `team.ManualMembers`, the admin-exclusive roster.
	teamMemberFacets := make(map[string]map[string]struct{}, len(adminTeams))
	for teamID, team := range adminTeams {
		facets := make(map[string]struct{}, len(team.ManualMembers))
		for _, member := range team.ManualMembers {
			if key := NormalizeDerivationIdentity(member); key != "" {
				facets[key] = struct{}{}
			}
		}
		teamMemberFacets[teamID] = facets
	}

	result := []GithubWorkItemDerivationMemberFact{}
	for _, identity := range identities {
		canonicalID := strings.TrimSpace(identity.CanonicalID)
		if canonicalID == "" {
			continue
		}
		providerIdentities := map[string][]string{}
		if raw := strings.TrimSpace(identity.ProviderIdentities); raw != "" {
			// A malformed JSON payload degrades to "no provider facets" for
			// this identity rather than failing the whole derivation run --
			// mirrors Python's _decode_provider_identities_json, which
			// returns {} on a decode error.
			_ = json.Unmarshal([]byte(raw), &providerIdentities)
		}
		email := GithubWorkItemDerivationStringValue(identity.Email)

		facets := map[string]struct{}{}
		if key := NormalizeDerivationIdentity(canonicalID); key != "" {
			facets[key] = struct{}{}
		}
		if key := NormalizeDerivationIdentity(email); key != "" {
			facets[key] = struct{}{}
		}
		for _, rawIDs := range providerIdentities {
			for _, rawID := range rawIDs {
				if key := NormalizeDerivationIdentity(rawID); key != "" {
					facets[key] = struct{}{}
				}
			}
		}

		resolvedTeamIDs := map[string]struct{}{}
		for _, teamID := range identity.TeamIDs {
			teamID = strings.TrimSpace(teamID)
			if _, exists := adminTeams[teamID]; exists {
				resolvedTeamIDs[teamID] = struct{}{}
			}
		}
		for teamID, memberFacets := range teamMemberFacets {
			for facet := range facets {
				if _, overlap := memberFacets[facet]; overlap {
					resolvedTeamIDs[teamID] = struct{}{}
					break
				}
			}
		}
		if len(resolvedTeamIDs) == 0 {
			continue
		}

		for provider, rawIDs := range providerIdentities {
			provider = strings.TrimSpace(provider)
			if provider == "" {
				continue
			}
			identityFacets := append([]string(nil), rawIDs...)
			var rawEmail *string
			if email != "" {
				emailCopy := email
				rawEmail = &emailCopy
			}
			for teamID := range resolvedTeamIDs {
				team := adminTeams[teamID]
				result = append(result, GithubWorkItemDerivationMemberFact{
					Provider:       provider,
					TeamID:         teamID,
					TeamName:       GithubWorkItemDerivationFirstNonEmpty(team.Name, teamID),
					MemberID:       canonicalID,
					RawEmail:       rawEmail,
					IdentityFacets: identityFacets,
					IsPrimary:      1,
					// 60, matching the Python loader
					// (metrics/loaders/clickhouse.py's
					// load_team_attribution_context): an explicit
					// per-identity admin mapping is a more curated signal
					// than a generic roster fallback and should win any
					// intra-source tie-break, if one is ever added on the
					// Go side (this resolver has no such second
					// assignee_membership source today, unlike Python's
					// legacy `_resolve_team` YAML/store path).
					Specificity: 60,
					Priority:    0,
					UpdatedAt:   identity.UpdatedAt,
				})
				if len(result) > GithubWorkItemDerivationContextLimit {
					return nil, nil, &providerfoundation.EffectBoundError{Limit: "derivation_context", Rows: len(result)}
				}
			}
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Provider != result[j].Provider {
			return result[i].Provider < result[j].Provider
		}
		if result[i].MemberID != result[j].MemberID {
			return result[i].MemberID < result[j].MemberID
		}
		return result[i].TeamID < result[j].TeamID
	})

	// CHAOS-4321 (team-lead correction, 2026-08-26; scope fixed 10:39 PT):
	// every `teams.manual_members` facet is ALSO an untyped admin-mapping
	// candidate, independent of whether it has a backing `identities` row
	// above -- adding a member via the admin Identities screen or the
	// drift-approval flow is one of the genuinely admin-exclusive writers
	// chris named.
	untyped := []GithubWorkItemDerivationUntypedMemberFact{}
	for _, teamID := range GithubWorkItemDerivationSortedAdminTeamIDs(adminTeams) {
		team := adminTeams[teamID]
		for _, facet := range team.ManualMembers {
			if strings.TrimSpace(facet) == "" {
				continue
			}
			untyped = append(untyped, GithubWorkItemDerivationUntypedMemberFact{
				TeamID:   teamID,
				TeamName: GithubWorkItemDerivationFirstNonEmpty(team.Name, teamID),
				Facet:    facet,
			})
			if len(untyped) > GithubWorkItemDerivationContextLimit {
				return nil, nil, &providerfoundation.EffectBoundError{Limit: "derivation_context", Rows: len(untyped)}
			}
		}
	}

	return result, untyped, nil
}

// GithubWorkItemDerivationSortedAdminTeamIDs returns adminTeams' keys sorted,
// so LoadMembers's UntypedMembers output is deterministic (map iteration
// order is not) -- required for the live-python-oracle byte-for-byte gate.
func GithubWorkItemDerivationSortedAdminTeamIDs(
	adminTeams map[string]GithubWorkItemDerivationAdminTeam,
) []string {
	ids := make([]string, 0, len(adminTeams))
	for id := range adminTeams {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

// LoadProviderMembers is the FALLBACK membership layer (chris, 2026-08-26
// 08:30 PT: "manual is override -- if the override exists, use it, else use
// attribution from providers"): unchanged from before CHAOS-4321, reading
// provider auto-import `team_memberships` directly. Consulted by
// ResolveMembership only when the admin layer (LoadMembers's two return
// values) has zero candidates for a given identity.
// team_memberships.raw_provider_user_id and raw_email are both
// Nullable(String); both are tuple-wrapped below so argMax cannot skip
// the newest row when either carries NULL.
func (source ClickHouseFactSource) LoadProviderMembers(
	ctx context.Context, orgID string, asOf time.Time,
) ([]GithubWorkItemDerivationMemberFact, error) {
	rows, err := source.Conn.Query(ctx, `
SELECT g.provider, g.team_id, ifNull(nullIf(t.name, ''), g.team_id),
       g.member_id, g.raw_provider_user_id, g.raw_email, g.identity_facets,
       g.is_primary, g.specificity, g.priority, g.updated_at
FROM (
  SELECT o.org_id, o.provider, o.team_id, o.member_id,
         (argMax(tuple(o.raw_provider_user_id), (o.version_at, o.valid_from))).1 AS raw_provider_user_id,
         (argMax(tuple(o.raw_email), (o.version_at, o.valid_from))).1 AS raw_email,
         argMax(o.identity_facets, (o.version_at, o.valid_from)) AS identity_facets,
         argMax(o.is_primary, (o.version_at, o.valid_from)) AS is_primary,
         argMax(o.specificity, (o.version_at, o.valid_from)) AS specificity,
         argMax(o.priority, (o.version_at, o.valid_from)) AS priority,
         max(o.version_at) AS updated_at
  FROM (
    SELECT v.org_id, v.provider, v.team_id, v.member_id, v.source, v.valid_from,
           (argMax(tuple(v.raw_provider_user_id), v.updated_at)).1 AS raw_provider_user_id,
           (argMax(tuple(v.raw_email), v.updated_at)).1 AS raw_email,
           (argMax(tuple(v.valid_to), v.updated_at)).1 AS valid_to,
           argMax(v.identity_facets, v.updated_at) AS identity_facets,
           argMax(v.is_primary, v.updated_at) AS is_primary,
           argMax(v.specificity, v.updated_at) AS specificity,
           argMax(v.priority, v.updated_at) AS priority,
           max(v.updated_at) AS version_at
    FROM team_memberships AS v
    WHERE v.org_id = ?
    GROUP BY v.org_id, v.provider, v.team_id, v.member_id, v.source, v.valid_from
  ) AS o
  WHERE o.valid_from <= ? AND (o.valid_to IS NULL OR o.valid_to > ?)
  GROUP BY o.org_id, o.provider, o.team_id, o.member_id
) AS g
LEFT JOIN (
  SELECT org_id, id, argMax(name, (updated_at, last_synced, name)) AS name
  FROM teams
  GROUP BY org_id, id
) AS t ON t.org_id = g.org_id AND t.id = g.team_id
ORDER BY g.provider, g.member_id, g.team_id
LIMIT ?`, orgID, asOf, asOf, GithubWorkItemDerivationContextLimit+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []GithubWorkItemDerivationMemberFact{}
	for rows.Next() {
		var fact GithubWorkItemDerivationMemberFact
		var isPrimary uint8
		var specificity uint16
		var priority int32
		if err := rows.Scan(&fact.Provider, &fact.TeamID, &fact.TeamName, &fact.MemberID, &fact.RawProviderUserID, &fact.RawEmail, &fact.IdentityFacets, &isPrimary, &specificity, &priority, &fact.UpdatedAt); err != nil {
			return nil, err
		}
		fact.IsPrimary = int(isPrimary)
		fact.Specificity = int(specificity)
		fact.Priority = int(priority)
		result = append(result, fact)
		if len(result) > GithubWorkItemDerivationContextLimit {
			return nil, &providerfoundation.EffectBoundError{Limit: "derivation_context", Rows: len(result)}
		}
	}
	return result, rows.Err()
}

func (source ClickHouseFactSource) LoadManualFallbacks(
	ctx context.Context, orgID string, asOf time.Time,
) ([]GithubWorkItemDerivationManualFallback, error) {
	rows, err := source.Conn.Query(ctx, `
SELECT provider, scope_type, scope_id, team_id, ifNull(nullIf(team_name, ''), team_id), reason, priority
FROM manual_attribution_fallbacks FINAL
WHERE org_id = ? AND valid_from <= ? AND (valid_to IS NULL OR valid_to > ?)
ORDER BY provider, scope_type, scope_id, priority, team_id, team_name, reason
LIMIT ?`, orgID, asOf, asOf, GithubWorkItemDerivationContextLimit+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []GithubWorkItemDerivationManualFallback{}
	for rows.Next() {
		var fact GithubWorkItemDerivationManualFallback
		var priority int32
		if err := rows.Scan(&fact.Provider, &fact.ScopeType, &fact.ScopeID, &fact.TeamID, &fact.TeamName, &fact.Reason, &priority); err != nil {
			return nil, err
		}
		fact.Priority = int(priority)
		result = append(result, fact)
		if len(result) > GithubWorkItemDerivationContextLimit {
			return nil, &providerfoundation.EffectBoundError{Limit: "derivation_context", Rows: len(result)}
		}
	}
	return result, rows.Err()
}

// LoadDonorRows reads the own primary attribution row of each item of ids:
// the newest primary row of the item in work_item_team_attributions (by
// computed_at), with its team and source. An item with no primary row, or
// whose newest primary row names no team, has no entry. An id stored under
// more than one repository (a GitHub issue on a Projects v2 board is also
// written under the zero repository) whose copies' newest primary rows name
// more than one team has no entry either: the donor gives no team. The rows
// are the donors a linked item copies (BuildLinkedIssueIndexFromRows).
func (source ClickHouseFactSource) LoadDonorRows(
	ctx context.Context, orgID string, ids []string,
) (map[string]GithubWorkItemDerivationDonorRow, error) {
	result := map[string]GithubWorkItemDerivationDonorRow{}
	// One statement per bounded chunk of ids (querybound): a statement with
	// every id of a large partition exceeds ClickHouse's max query size. An
	// item's rows are in the one chunk that carries its id.
	for _, chunk := range querybound.ChunkStringsByRenderedBytes(ids, querybound.MaxArrayBytes) {
		if err := source.loadDonorRowsChunk(ctx, orgID, chunk, result); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (source ClickHouseFactSource) loadDonorRowsChunk(
	ctx context.Context, orgID string, ids []string, result map[string]GithubWorkItemDerivationDonorRow,
) error {
	rows, err := source.Conn.Query(ctx, `
SELECT work_item_id,
       if(uniqExact(repo_id) > 1 AND uniqExactIf(copy_team_id, copy_team_id != '') > 1, '', argMax(copy_team_id, copy_computed_at)),
       argMax(copy_team_name, copy_computed_at),
       argMax(copy_source, copy_computed_at)
FROM (
    SELECT work_item_id, repo_id,
           argMax(ifNull(team_id, ''), computed_at) AS copy_team_id,
           argMax(ifNull(team_name, ''), computed_at) AS copy_team_name,
           argMax(toString(source), computed_at) AS copy_source,
           max(computed_at) AS copy_computed_at
    FROM work_item_team_attributions FINAL
    WHERE org_id = ? AND has(?, work_item_id) AND is_primary = 1
    GROUP BY work_item_id, repo_id
)
GROUP BY work_item_id
LIMIT ?`, orgID, ids, len(ids)+1)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var row GithubWorkItemDerivationDonorRow
		if err := rows.Scan(&id, &row.TeamID, &row.TeamName, &row.Source); err != nil {
			return err
		}
		if row.TeamID != "" {
			result[id] = row
		}
	}
	return rows.Err()
}

// LoadIssueLinkedPullRequests reads the work_graph_issue_pr rows of the items
// of ids, of every tier (the cascade keeps each issue's best tier). One
// statement per bounded chunk of ids (querybound): an item's rows are in the
// one chunk that carries its id.
func (source ClickHouseFactSource) LoadIssueLinkedPullRequests(
	ctx context.Context, orgID string, ids []string,
) (map[string][]GithubWorkItemDerivationLinkedPullRequest, error) {
	result := map[string][]GithubWorkItemDerivationLinkedPullRequest{}
	for _, chunk := range querybound.ChunkStringsByRenderedBytes(ids, querybound.MaxArrayBytes) {
		if err := source.loadIssueLinkedPullRequestsChunk(ctx, orgID, chunk, result); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (source ClickHouseFactSource) loadIssueLinkedPullRequestsChunk(
	ctx context.Context, orgID string, ids []string, result map[string][]GithubWorkItemDerivationLinkedPullRequest,
) error {
	rows, err := source.Conn.Query(ctx, `
SELECT work_item_id, toString(repo_id), pr_number, provenance
FROM work_graph_issue_pr FINAL
WHERE org_id = ? AND has(?, work_item_id)`, orgID, ids)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var link GithubWorkItemDerivationLinkedPullRequest
		if err := rows.Scan(&id, &link.RepoID, &link.PRNumber, &link.Tier); err != nil {
			return err
		}
		result[id] = append(result[id], link)
	}
	return rows.Err()
}

func GithubWorkItemDerivationStringPointer(value string) *string {
	if value == "" {
		return nil
	}
	copy := value
	return &copy
}

func GithubWorkItemDerivationStringValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

// ResolveMembership mirrors compute_work_items.py's `_resolve_membership`
// (CHAOS-4321, chris 08:30 PT: "manual is override -- if the override
// exists, use it, else use attribution from providers"; refined 2026-08-26
// 10:39 PT: "admin is an override, not a default -- it's the sync config
// mapping, but admin can override it in the panel"). Layer 1 (admin:
// `memberByID` ∪ `memberByUntypedFacet`, sourced from `identities.team_ids`
// and `teams.manual_members`) is AUTHORITATIVE when it has ANY
// candidate for this identity -- including when ambiguous: an ambiguous
// admin mapping does NOT fall through to layer 2, it needs fixing, not
// bypassing. Layer 2 (`providerMemberByID`, sourced from provider
// auto-import `team_memberships`; the stored roster column `teams.members` is
// gone, CHAOS-9087) is consulted ONLY when layer 1 has ZERO candidates for this
// identity. Both layers apply the SAME exactly-one-team gate.
//
// Candidates of inactive teams are dropped from both layers BEFORE the gate
// counts teams (an inactive team takes no work item): a person in inactive T1
// and active T2 resolves to T2, and an admin layer with only inactive teams
// falls through to the provider layer. Python never filtered inactive teams; Go
// drops them before the gate counts. For inactive-team cases, both the winner
// and the reason can differ from the Python answer.
//
// Returns `(candidates, reason)`: `candidates` is the resolved list to use
// for the caller's source when exactly one team resolved (`reason` is
// `""`); otherwise `candidates` is nil and `reason` is one of
// `"ambiguous_admin_membership:<sorted team ids>"`,
// `"ambiguous_provider_membership:<sorted team ids>"`, or `"no_membership"`
// -- `""` only when there is no identity to look up at all (no assignee, no
// reporter).
func (derived GithubWorkItemDerivationContext) ResolveMembership(
	provider, identity string,
) ([]GithubWorkItemDerivationCandidate, string) {
	if strings.TrimSpace(identity) == "" {
		return nil, ""
	}
	key := NormalizeDerivationIdentity(identity)
	adminCandidates := append(
		[]GithubWorkItemDerivationCandidate(nil),
		derived.memberByID[AttributionMapKey(provider, key)]...,
	)
	adminCandidates = append(adminCandidates, derived.memberByUntypedFacet[key]...)
	adminCandidates = derived.activeMembershipCandidates(provider, adminCandidates)
	adminTeams := map[string]struct{}{}
	for _, candidate := range adminCandidates {
		adminTeams[GithubWorkItemDerivationStringValue(candidate.TeamID)] = struct{}{}
	}
	if len(adminTeams) == 1 {
		return adminCandidates, ""
	}
	if len(adminTeams) > 1 {
		return nil, "ambiguous_admin_membership:" + GithubWorkItemDerivationSortedTeamIDs(adminTeams)
	}

	providerCandidates := append(
		[]GithubWorkItemDerivationCandidate(nil),
		derived.providerMemberByID[AttributionMapKey(provider, key)]...,
	)
	providerCandidates = derived.activeMembershipCandidates(provider, providerCandidates)
	providerTeams := map[string]struct{}{}
	for _, candidate := range providerCandidates {
		providerTeams[GithubWorkItemDerivationStringValue(candidate.TeamID)] = struct{}{}
	}
	if len(providerTeams) == 1 {
		return providerCandidates, ""
	}
	if len(providerTeams) > 1 {
		return nil, "ambiguous_provider_membership:" + GithubWorkItemDerivationSortedTeamIDs(providerTeams)
	}
	return nil, "no_membership"
}

// MembershipOwnershipReasonNotOwned and MembershipOwnershipReasonUnknown are
// the two ways teamOwnsSubjectRepo can refuse an otherwise-resolved
// assignee_membership/author_membership candidate (CHAOS-4320). Exported as
// named constants (not inline strings) because both feed the SAME
// membershipSkipReasons precedence composition ResolveMembership's own
// reasons do, in Resolve() below.
const (
	// MembershipOwnershipReasonNotOwned: the repo HAS at least one
	// team_repo_ownership row, and the resolved team is not among them --
	// unambiguous, chris's ticket ruling (CHAOS-4320) already covers this
	// case: fall through the cascade exactly as a non-member would.
	MembershipOwnershipReasonNotOwned = "repo_not_owned"
	// MembershipOwnershipReasonUnknown: the repo has NO team_repo_ownership
	// row at all. R74 (chris via team-lead, 2026-09-09, DECIDED): this
	// passes through, does not gate -- see ownershipUnknownBlocksMembership.
	MembershipOwnershipReasonUnknown = "ownership_unknown"
	// MembershipOwnershipReasonIssueGateNotApplied: the item is an issue, which has
	// no repository field of its own; the gate is not applied and the membership
	// row is kept as provenance.
	MembershipOwnershipReasonIssueGateNotApplied = "ownership_gate_not_applied_issue"
	// MembershipOwnershipReasonTeamNullCarrying: the resolved team itself
	// (not the repo) carries NO ownership signal anywhere in the org -- no
	// repo_ownership, no repo_patterns-derived repo, no project_ownership,
	// no project_keys (CHAOS-5649, R179 rule 2, chris 2026-09-12). This is
	// a team-level gate, checked BEFORE the repo-level R74 unknown
	// pass-through: a repo with no ownership row still passes an otherwise
	// legitimate team through (R74), but a team with NO ownership row
	// ANYWHERE never should, or an org's null-carrying provider team (e.g.
	// gh:ops-team, GitHub-synced, zero repo/project ownership, one member)
	// silently absorbs that member's unclaimed PRs instead of falling to
	// unassigned. See teamsWithOwnership's doc comment for the exact set.
	// DELIBERATELY NOT part of Python compute_work_items.py's
	// membership_reason byte-identical contract, same footing as
	// MembershipOwnershipReasonUnknown above: Python has no such gate, and
	// this string collides with nothing Python's own composition emits, so
	// it is additive, not a change to the pinned contract.
	MembershipOwnershipReasonTeamNullCarrying = "team_null_carrying"
)

// ownershipUnknownBlocksMembership is CHAOS-4320's repo-ownership-gate
// answer for a repo with NO team_repo_ownership row at ALL (as opposed to
// one that names OTHER teams but not this one): DECIDED false by chris, R74
// (team-lead 2026-09-09 19:5xZ, decision log 93c4f16842d8) -- "a repo with
// no team_repo_ownership row is ownership_unknown, not a data miss" (two
// orgs' repos with no row at all are a fixture-mix artifact plus the GitHub
// Ops Team's deliberate non-attachment, not a gap to backfill or gate on).
// The gate does NOT apply here: membership attribution passes through
// unchanged (today's behavior), counted via
// MembershipOwnershipReasonUnknown so the pass-through is still visible in
// telemetry. Never re-litigate this -- see memory
// project_ops_team_mapped_to_nothing.md.
//
// Measured 2026-09-09 (bigboy ClickHouse, read-only, 14-day window across 7
// orgs' work_items) before the ruling landed: 3 of 18 distinct referenced
// repos have no ownership row at all, 2 whole orgs affected
// (5cd12607-b820-4e00-95c1-fa213092d4c5: 2/2 repos unowned;
// db4de966-a440-4cb6-af07-0f953a682729: 1/2 unowned) -- exactly the shape
// R74 explains.
const ownershipUnknownBlocksMembership = false

// teamOwnsSubjectRepo answers CHAOS-4320's repo-ownership gate for a
// resolved assignee_membership/author_membership team: does teamID own
// subject's repo per team_repo_ownership? Reuses the EXACT SAME two lookups
// (repoByID keyed by subject.RepoID, repoByName keyed by subject.ProjectID)
// that populate the repo_ownership cascade tier itself in Resolve() below --
// team_repo_ownership is the single source for both; this is not a second
// query or a new fact shape.
//
// Returns ("", true) when teamID owns the repo -- an empty reason matches
// the "no problem" convention ResolveMembership's own reason string already
// uses. Returns (MembershipOwnershipReasonNotOwned, false) when the repo has
// at least one ownership row and teamID is not among them. Returns
// (MembershipOwnershipReasonUnknown, owns) when the repo has NO ownership
// row at all -- owns there is ownershipUnknownBlocksMembership's negation,
// so a caller only ever needs to branch on the returned bool; the reason is
// for telemetry/evidence, not a second decision point.
//
// Deliberately NO short-circuit for teamID == "" (codex round 1, P1,
// CHAOS-4320): team_memberships.team_id is a plain String column with no
// non-empty constraint, so ResolveMembership's exactly-one-team gate can
// legitimately resolve to a single "" team the same way it resolves to any
// other team_id (adminTeams/providerTeams key on the raw string, and ""
// collapses to len==1 like any other singleton). An early "" -> owns=true
// return would launder that degenerate membership row straight past the
// gate regardless of what team_repo_ownership actually says -- exactly the
// bypass CHAOS-4320 exists to close. "" is instead compared against
// `owners` like any real team_id: it wins ONLY if some ownership row
// itself names team_id "" (matches the raw-passthrough, blank-is-not-NULL
// convention this file's empty_string_team_id_is_not_null oracle case
// already pins), otherwise it falls through exactly like any other
// non-owning/unresolved team.
// teamIsNullCarrying answers CHAOS-5649's (R179 rule 2) team-level gate:
// does this context have POSITIVE evidence (a Teams catalog row --
// teamsKnownFromCatalog) that teamID exists, AND zero ownership signal
// anywhere for it (teamsWithOwnership)? A teamID this context has no Teams
// catalog row for at all is UNKNOWN, not null-carrying -- returns false, and
// R74's ownership-unknown pass-through governs unchanged (see
// teamsKnownFromCatalog's doc comment). teamID == "" is also excluded
// (returns false) for the same reason teamOwnsSubjectRepo does not
// short-circuit "" elsewhere: a blank team_id is a degenerate membership
// row, not a real provider-synced team, so it is not this gate's concern.
func (derived GithubWorkItemDerivationContext) teamIsNullCarrying(teamID string) bool {
	if teamID == "" {
		return false
	}
	if _, known := derived.teamsKnownFromCatalog[teamID]; !known {
		return false
	}
	_, owns := derived.teamsWithOwnership[teamID]
	return !owns
}

func (derived GithubWorkItemDerivationContext) teamOwnsSubjectRepo(
	subject GithubWorkItemDerivationSubject, teamID string,
) (string, bool) {
	// The gate is not applied to an issue: it has no repository field of its own
	// (its repositories are those of its linked pull requests) and the gate reads
	// none of them. The membership row is kept as provenance (is_primary 0), before
	// the team-level checks, which are a gate on a pull / merge request.
	if !GithubWorkItemDerivationIsPullOrMergeRequestType(subject.Provider, subject.Type) {
		return MembershipOwnershipReasonIssueGateNotApplied, true
	}
	if derived.teamIsNullCarrying(teamID) {
		return MembershipOwnershipReasonTeamNullCarrying, false
	}
	// An inactive team owns nothing (§0.4g rule 1): a repository owned only by
	// inactive teams is a repository with no ownership fact.
	var owners []GithubWorkItemDerivationCandidate
	for _, owner := range append(
		append([]GithubWorkItemDerivationCandidate(nil),
			derived.repoByID[AttributionMapKey(subject.Provider, GithubWorkItemDerivationStringValue(subject.RepoID))]...),
		derived.repoByNames(subject)...,
	) {
		if !derived.candidateNamesInactiveTeam(owner) {
			owners = append(owners, owner)
		}
	}
	if len(owners) == 0 {
		return MembershipOwnershipReasonUnknown, !ownershipUnknownBlocksMembership
	}
	for _, candidate := range owners {
		if candidate.TeamID != nil && *candidate.TeamID == teamID {
			return "", true
		}
	}
	return MembershipOwnershipReasonNotOwned, false
}

// ownershipEvidenceSuffix names an issue's membership row in its evidence: the
// ownership gate is not applied to an issue, so the row is kept with no ownership
// proof, and a missing proof is not a healthy one. A pull / merge request row
// keeps the evidence it has always had.
func ownershipEvidenceSuffix(ownershipReason string) string {
	if ownershipReason != MembershipOwnershipReasonIssueGateNotApplied {
		return ""
	}
	return ";ownership=" + ownershipReason
}

// GithubWorkItemDerivationOwnershipCheckedLabel maps a teamOwnsSubjectRepo
// reason onto CHAOS-4320's ownership_checked telemetry label, for a
// candidate that PASSED the gate (owns==true) -- "" (teamOwnsSubjectRepo's
// "no problem" convention) becomes "owned"; MembershipOwnershipReasonUnknown
// passes through unchanged, since it is already the label a caller wants
// (the R74 pass-through case, distinct from a genuinely confirmed owner --
// codex round 1, P1, CHAOS-4320: before this, both cases collapsed to
// "owned" at the write boundary because it had no way to tell them apart).
func GithubWorkItemDerivationOwnershipCheckedLabel(reason string) string {
	if reason == "" {
		return "owned"
	}
	return reason
}

// GithubWorkItemDerivationSortedTeamIDs renders a team-id set as a
// deterministic, comma-joined, sorted string for an ambiguous-membership
// evidence/reason suffix -- so an admin can act on the persisted evidence
// text (team-lead, CHAOS-4321: "list the team ids in the evidence string,
// so an admin can fix the mapping").
func GithubWorkItemDerivationSortedTeamIDs(teams map[string]struct{}) string {
	ids := make([]string, 0, len(teams))
	for id := range teams {
		if id != "" {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return strings.Join(ids, ",")
}

// GithubWorkItemDerivationHasReason reports set membership for the
// membershipSkipReasons/reporterSkipReason evidence composition in
// Resolve() -- a plain helper so that composition reads as a priority
// switch rather than repeated map-comma-ok checks.
func GithubWorkItemDerivationHasReason(reasons map[string]struct{}, reason string) bool {
	_, exists := reasons[reason]
	return exists
}

// GithubWorkItemDerivationReasonWithPrefix returns the (deterministic,
// sorted-first) reason in `reasons` that starts with `prefix` -- used for
// the ambiguous_admin_membership/ambiguous_provider_membership reasons,
// which carry a variable ":<team ids>" suffix so `GithubWorkItemDerivationHasReason`'s
// exact-match check cannot be used for them. Returns "" if none match.
func GithubWorkItemDerivationReasonWithPrefix(reasons map[string]struct{}, prefix string) string {
	matches := make([]string, 0, len(reasons))
	for reason := range reasons {
		if strings.HasPrefix(reason, prefix) {
			matches = append(matches, reason)
		}
	}
	if len(matches) == 0 {
		return ""
	}
	sort.Strings(matches)
	return matches[0]
}

// GithubWorkItemDerivationIsBotIdentity reports whether an identity is a
// GitHub App/bot actor. Mirrors compute_work_items.py's _is_bot_identity:
// IdentityResolver.Resolve falls back to "provider:username" for any
// identity with no email -- true of every bot -- so the raw login, brackets
// included, survives resolution (e.g. "github:dependabot[bot]"). "[bot]" is
// reserved: GitHub does not let a human register a bracketed login, the same
// invariant this repo's other bot detectors already rely on
// (isLinearIntegrationAuthor-equivalent checks, providers/_ai_detection.py's
// CI_BOTS/KNOWN_AI_BOTS) -- this reuses that convention rather than a second
// bot list.
func GithubWorkItemDerivationIsBotIdentity(identity string) bool {
	return strings.HasSuffix(strings.ToLower(strings.TrimSpace(identity)), "[bot]")
}

// GithubWorkItemDerivationIsPullOrMergeRequestType gates author_membership
// (CHAOS-4244/CHAOS-4321) to PR/MR work items, by Provider+Type -- NOT by
// WorkItemID shape (codex R5, 2026-08-25, BLOCK): the prior `ghpr:`/
// `gitlab:...!...` ID-prefix gate had no way to notice a Provider that did
// not match the shape it was reading, so a malformed or legacy row whose
// WorkItemID happened to look like a GitLab MR (contains `!`) but whose
// Provider was NOT actually "gitlab" (e.g. "jira") would incorrectly pass.
// This resolver is provider-neutral (shared by GitHub, GitLab, and Jira via
// loadWorkItemDerivationContextForProvider), so Type must be checked
// together with Provider, never Type alone -- two providers could reuse the
// same Type string with different meaning.
//
//   - GitHub: Type "pr" (github_work_items_rows.go's PR row builder); a plain
//     issue is some other Type (e.g. "bug", "issue").
//   - GitLab: Type "merge_request" (gitlab_work_items_rows.go's MR row
//     builder); a plain issue is a different Type.
//   - Jira/Linear have no PR-equivalent Type, so neither Provider ever
//     matches and this gate simply never opens for them.
func GithubWorkItemDerivationIsPullOrMergeRequestType(provider, itemType string) bool {
	switch provider {
	case "github":
		return itemType == "pr"
	case "gitlab":
		return itemType == "merge_request"
	default:
		return false
	}
}

func GithubWorkItemDerivationFirstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
