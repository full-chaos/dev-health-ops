package postgres

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
)

func apiSwitches() [][2]bool {
	return [][2]bool{{false, false}, {true, false}, {false, true}, {true, true}}
}

func tableOfPosture(posture RolePosture, name string) (TablePrivilege, bool) {
	for _, table := range posture.RequiredTables {
		if table.TableName == name {
			return table, true
		}
	}
	return TablePrivilege{}, false
}

// CHAOS-10867: the reduced manifest holds no write right on the auth tables go-api stops writing, and nothing else of the
// main manifest moves.
func TestReducedOrgAuthPostureHoldsNoDirectWriteOnMembershipsInvitesAndOrganizations(t *testing.T) {
	for _, switches := range apiSwitches() {
		base := APIPostureFor(switches[0], switches[1])
		reduced := ReducedOrgAuthPosture(base)
		want := map[string]TablePrivilege{
			"memberships":   {"memberships", false, false, false},
			"org_invites":   {"org_invites", false, false, true},
			"organizations": {"organizations", false, false, true},
		}
		for name, wantTable := range want {
			got, ok := tableOfPosture(reduced, name)
			if !ok || got != wantTable {
				t.Errorf("%v: %s = %+v, want %+v", switches, name, got, wantTable)
			}
		}
		var columns []string
		for _, column := range reduced.ColumnScoped {
			if column.TableName == "organizations" {
				if column.Privilege != "UPDATE" {
					t.Errorf("%v: organizations column %s holds %s, want UPDATE only", switches, column.ColumnName, column.Privilege)
				}
				columns = append(columns, column.ColumnName)
			}
		}
		slices.Sort(columns)
		wantColumns := []string{"description", "is_active", "managed_by", "name", "onboarding_integration_skipped_at", "settings", "tier", "updated_at"}
		if !slices.Equal(columns, wantColumns) {
			t.Errorf("%v: organizations UPDATE columns = %v, want %v", switches, columns, wantColumns)
		}
		for i, table := range base.RequiredTables {
			if _, moved := want[table.TableName]; !moved && reduced.RequiredTables[i] != table {
				t.Errorf("%v: %s moved from %+v to %+v", switches, table.TableName, table, reduced.RequiredTables[i])
			}
		}
		if len(reduced.RequiredTables) != len(base.RequiredTables) {
			t.Errorf("%v: %d tables, main has %d", switches, len(reduced.RequiredTables), len(base.RequiredTables))
		}
		if !reflect.DeepEqual(reduced.ColumnScoped[:len(base.ColumnScoped)], base.ColumnScoped) {
			t.Errorf("%v: the main column grants moved", switches)
		}
		if !reflect.DeepEqual(reduced.RequiredSequences, base.RequiredSequences) || !reflect.DeepEqual(reduced.RequiredFunctions, base.RequiredFunctions) ||
			!reflect.DeepEqual(reduced.RetiredTables, base.RetiredTables) || !reflect.DeepEqual(reduced.RetiredColumns, base.RetiredColumns) ||
			!reflect.DeepEqual(reduced.RetiredTableUpdates, base.RetiredTableUpdates) {
			t.Errorf("%v: a sequence, function or retired list moved", switches)
		}
		if len(reduced.AlsoAccepted) != 0 {
			t.Errorf("%v: the reduced manifest names another manifest", switches)
		}
	}
}

// The reduced manifest is never wider than main: no right it holds is one main lacks.
func TestReducedOrgAuthPostureIsNeverWiderThanMain(t *testing.T) {
	for _, switches := range apiSwitches() {
		base := APIPostureFor(switches[0], switches[1])
		reduced := ReducedOrgAuthPosture(base)
		for i, table := range reduced.RequiredTables {
			wide := base.RequiredTables[i]
			if table.TableName != wide.TableName || (table.AllowInsert && !wide.AllowInsert) || (table.AllowUpdate && !wide.AllowUpdate) || (table.AllowDelete && !wide.AllowDelete) {
				t.Errorf("%v: %+v is wider than main %+v", switches, table, wide)
			}
		}
	}
}

// Readiness accepts main and the reduced manifest; the River migration reads main only, so its grants are main's frozen ones.
func TestAcceptReducedOrgAuthGrantKeepsMainAndAddsTheReducedManifest(t *testing.T) {
	for _, switches := range apiSwitches() {
		base := APIPostureFor(switches[0], switches[1])
		accepted := AcceptReducedOrgAuthGrant(base)
		if len(accepted.AlsoAccepted) != 1 {
			t.Fatalf("%v: AlsoAccepted = %d manifests, want 1", switches, len(accepted.AlsoAccepted))
		}
		if !reflect.DeepEqual(accepted.AlsoAccepted[0], ReducedOrgAuthPosture(base)) {
			t.Errorf("%v: the accepted manifest is not ReducedOrgAuthPosture(main)", switches)
		}
		sum := sha256.Sum256([]byte(apiGrantInputs(accepted)))
		if got := hex.EncodeToString(sum[:]); got != mainAPIGrantInputs[switches] {
			t.Errorf("%v: the grant inputs moved: %s, main %s", switches, got, mainAPIGrantInputs[switches])
		}
		if !reflect.DeepEqual(accepted.RequiredTables, base.RequiredTables) || !reflect.DeepEqual(accepted.ColumnScoped, base.ColumnScoped) {
			t.Errorf("%v: the main manifest moved", switches)
		}
		if len(base.AlsoAccepted) != 0 {
			t.Errorf("%v: AcceptReducedOrgAuthGrant changed its argument", switches)
		}
	}
}

// Both manifests build the readiness query's arguments.
func TestBothAcceptedAPIManifestsBuildReadinessArguments(t *testing.T) {
	for _, switches := range apiSwitches() {
		accepted := AcceptReducedOrgAuthGrant(APIPostureFor(switches[0], switches[1]))
		if len(accepted.AlsoAccepted) == 0 {
			t.Fatalf("%v: no second manifest", switches)
		}
		for _, posture := range append([]RolePosture{accepted}, accepted.AlsoAccepted...) {
			if _, err := rolePostureArgs("api_role", "river", posture); err != nil {
				t.Errorf("%v: %v", switches, err)
			}
		}
	}
}

// CHAOS-10867 round 1: an error from any manifest is returned at once; only a no from every manifest is a refusal.
func TestAnyPostureAuthorizedReturnsANonRefusalErrorOfAnyManifestAtOnce(t *testing.T) {
	main := RolePosture{RequiredSequences: []string{"main"}}
	main.AlsoAccepted = []RolePosture{{RequiredSequences: []string{"first"}}, {RequiredSequences: []string{"second"}}}
	unavailable := fmt.Errorf("%w: querying role posture: %w", ErrUnavailable, errors.New("connection reset"))
	for name, c := range map[string]struct {
		answers    map[string]error // sequence name -> error; absent = a definitive no
		yes        map[string]bool
		want       bool
		wantErr    error
		wantAsked  []string
		wantNoMore string
	}{
		"main refuses, the reduced manifest errors": {answers: map[string]error{"first": unavailable}, wantErr: unavailable, wantAsked: []string{"main", "first"}},
		"main errors, nothing else is asked":        {answers: map[string]error{"main": unavailable}, wantErr: unavailable, wantAsked: []string{"main"}},
		"main refuses, the second manifest errors":  {answers: map[string]error{"second": unavailable}, wantErr: unavailable, wantAsked: []string{"main", "first", "second"}},
		"every manifest refuses":                    {wantAsked: []string{"main", "first", "second"}},
		"main passes, nothing else is asked":        {yes: map[string]bool{"main": true}, want: true, wantAsked: []string{"main"}},
		"the first alternative passes":              {yes: map[string]bool{"first": true}, want: true, wantAsked: []string{"main", "first"}},
	} {
		var asked []string
		got, err := anyPostureAuthorized(main, func(p RolePosture) (bool, error) {
			name := p.RequiredSequences[0]
			asked = append(asked, name)
			return c.yes[name], c.answers[name]
		})
		if got != c.want || !errors.Is(err, c.wantErr) || (c.wantErr == nil && err != nil) {
			t.Errorf("%s: got (%v, %v), want (%v, %v)", name, got, err, c.want, c.wantErr)
		}
		if !reflect.DeepEqual(asked, c.wantAsked) {
			t.Errorf("%s: asked %v, want %v", name, asked, c.wantAsked)
		}
	}
}
