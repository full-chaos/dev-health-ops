package graph

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/99designs/gqlgen/graphql/handler"
	"github.com/full-chaos/dev-health-go/clickhouse"

	"github.com/full-chaos/dev-health-ops/internal/queryapi/authctx"
)

// riskOwnershipClient answers the two testopsRisk reads with no rows and the ownership count of the reason with owned.
type riskOwnershipClient struct {
	owned          uint64
	err            error
	statements     []string
	ownershipReads int
}

func (c *riskOwnershipClient) Query(_ context.Context, statement string, _ []clickhouse.Binding) (clickhouse.RowScanner, error) {
	c.statements = append(c.statements, statement)
	if strings.Contains(statement, "owned_repositories") {
		c.ownershipReads++
		if c.err != nil {
			return nil, c.err
		}
		return &riskOwnershipRows{value: c.owned}, nil
	}
	return emptyRows{}, nil
}

type riskOwnershipRows struct {
	value uint64
	read  bool
}

func (r *riskOwnershipRows) Next() bool { r.read = !r.read; return r.read }
func (r *riskOwnershipRows) Scan(dest ...any) error {
	*(dest[0].(*uint64)) = r.value
	return nil
}
func (r *riskOwnershipRows) Err() error   { return nil }
func (r *riskOwnershipRows) Close() error { return nil }

type riskAnswer struct {
	Data struct {
		TestopsRisk map[string]any `json:"testopsRisk"`
	} `json:"data"`
	Errors []any `json:"errors"`
}

func runTestopsRisk(t *testing.T, ch *riskOwnershipClient, selection string, teamIDs []string) riskAnswer {
	t.Helper()
	query := `query($orgId: String!, $input: TestOpsRiskInput!) { testopsRisk(orgId: $orgId, input: $input) { releaseConfidence ` + selection + ` } }`
	input := map[string]any{"startDate": "2026-01-01", "endDate": "2026-01-31"}
	if teamIDs != nil {
		input["teamIds"] = teamIDs
	}
	body, _ := json.Marshal(map[string]any{"query": query, "variables": map[string]any{"orgId": "org-1", "input": input}})
	req := httptest.NewRequest(http.MethodPost, "/query", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(authctx.WithClaims(req.Context(), authctx.Claims{OrgID: "org-1"}))
	rec := httptest.NewRecorder()
	handler.NewDefaultServer(NewExecutableSchema(Config{Resolvers: &Resolver{ClickHouse: ch}})).ServeHTTP(rec, req)
	var out riskAnswer
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("%v: %s", err, rec.Body.String())
	}
	return out
}

// CHAOS-14502: testopsRisk says team_owns_no_repository, the word of testopsTestWindow and testopsJobFailures, when
// teamIds selects teams that own no repository; one ownership statement beside the two reads.
func TestTestopsRisk_TeamThatOwnsNoRepositoryGetsTheReason(t *testing.T) {
	ch := &riskOwnershipClient{owned: 0}
	got := runTestopsRisk(t, ch, "filterEmptyReason", []string{"t0"})
	if len(got.Errors) != 0 {
		t.Fatalf("errors: %v", got.Errors)
	}
	if reason := got.Data.TestopsRisk["filterEmptyReason"]; reason != "team_owns_no_repository" {
		t.Fatalf("filterEmptyReason = %v, want team_owns_no_repository", reason)
	}
	if len(ch.statements) != 3 || ch.ownershipReads != 1 {
		t.Fatalf("statements = %d, ownership reads = %d; want 3, 1", len(ch.statements), ch.ownershipReads)
	}
}

// A team that owns a repository has no reason, also when the window has no rows; no team scope has none and reads no
// ownership.
func TestTestopsRisk_ReasonIsNullForAnOwningTeamOrNoTeamScope(t *testing.T) {
	for name, tc := range map[string]struct {
		teams     []string
		owned     uint64
		wantReads int
	}{
		"a team that owns a repository": {[]string{"t1"}, 2, 1},
		"no team scope":                 {nil, 0, 0},
	} {
		ch := &riskOwnershipClient{owned: tc.owned}
		got := runTestopsRisk(t, ch, "filterEmptyReason", tc.teams)
		if len(got.Errors) != 0 {
			t.Errorf("%s: errors: %v", name, got.Errors)
			continue
		}
		if reason, present := got.Data.TestopsRisk["filterEmptyReason"]; !present || reason != nil {
			t.Errorf("%s: filterEmptyReason = %v (present %v), want null", name, reason, present)
		}
		if ch.ownershipReads != tc.wantReads {
			t.Errorf("%s: ownership reads = %d, want %d", name, ch.ownershipReads, tc.wantReads)
		}
	}
}

// Control: a document that does not select the field sends no ownership statement (today's two reads).
func TestTestopsRisk_FieldNotSelectedSendsNoOwnershipStatement(t *testing.T) {
	ch := &riskOwnershipClient{owned: 0}
	got := runTestopsRisk(t, ch, "", []string{"t0"})
	if len(got.Errors) != 0 {
		t.Fatalf("errors: %v", got.Errors)
	}
	if len(ch.statements) != 2 || ch.ownershipReads != 0 {
		t.Fatalf("statements = %d, ownership reads = %d; want 2, 0", len(ch.statements), ch.ownershipReads)
	}
}

// A failed ownership read is an error, never a null that reads as "the team owns a repository".
func TestTestopsRisk_OwnershipReadFailureIsAnError(t *testing.T) {
	got := runTestopsRisk(t, &riskOwnershipClient{err: errors.New("boom")}, "filterEmptyReason", []string{"t0"})
	if len(got.Errors) == 0 {
		t.Fatalf("a failed ownership read was answered without an error: %v", got.Data.TestopsRisk)
	}
	for _, e := range got.Errors {
		if m, _ := e.(map[string]any); m != nil && strings.Contains(m["message"].(string), "Cannot query field") {
			t.Fatalf("the field is not in the schema: %v", e)
		}
	}
}

// CHAOS-14660: a team list of only blank ids owns nothing: the reason, with no ownership statement.
func TestTestopsRisk_BlankOnlyTeamIDsOwnNothing(t *testing.T) {
	ch := &riskOwnershipClient{owned: 5}
	got := runTestopsRisk(t, ch, "filterEmptyReason", []string{""})
	if len(got.Errors) != 0 {
		t.Fatalf("errors: %v", got.Errors)
	}
	if reason := got.Data.TestopsRisk["filterEmptyReason"]; reason != "team_owns_no_repository" || ch.ownershipReads != 0 {
		t.Fatalf("filterEmptyReason = %v, ownership reads = %d; want team_owns_no_repository, 0", reason, ch.ownershipReads)
	}
}
