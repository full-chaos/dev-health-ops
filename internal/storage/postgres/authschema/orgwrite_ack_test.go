package authschema

import "testing"

// orgWritesOffAckDigest is the -ack-grant-narrowing digest of the switch-off roll after a switch-on period
// (AUTH_ORG_WRITES_OWNED true -> false): the runtime role loses exactly the column grants OrganizationWriteGrants declares on
// public.organizations. The auth-migrate guard printed the same value on the CHAOS-14911 venue (kiac, -4 out). Set it as
// authService.migrate.acknowledgeGrantNarrowing in that one roll.
const orgWritesOffAckDigest = "5c191787d01f4a5a"

func orgWritesOffLost() []GrantRecord {
	g := OrganizationWriteGrants()
	var lost []GrantRecord
	for _, part := range []struct {
		privilege string
		columns   []string
	}{{"UPDATE", g.Update}, {"SELECT", g.Select}} {
		for _, column := range part.columns {
			lost = append(lost, GrantRecord{Kind: "column", Object: publicSchema + "." + g.Table, Column: column, Privilege: part.privilege})
		}
	}
	return lost
}

// The digest of the switch-off narrowing is pinned, so the roll card carries it before any roll: 12 column grants, the
// digest the guard computes over them.
func TestTheOrgWritesOffAckDigest(t *testing.T) {
	lost := narrowedGrants(orgWritesOffLost(), nil)
	if len(lost) != 12 {
		t.Fatalf("the switch-off narrowing holds %d grants, want 12 (8 UPDATE + 4 SELECT columns)", len(lost))
	}
	if got := narrowingDigest(lost); got != orgWritesOffAckDigest {
		t.Fatalf("digest of the switch-off narrowing = %s, want %s", got, orgWritesOffAckDigest)
	}
}
