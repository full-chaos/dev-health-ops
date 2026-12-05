package authschema

import (
	"sort"
	"testing"
)

// The -ack-grant-narrowing digests of the switch-offs that remain, each the value the guard computes over what that
// switch-off loses. Set the one that matches as authService.migrate.acknowledgeGrantNarrowing in that one roll.
const (
	// ssoProvidersOffAckDigest: AUTH_SSO_PROVIDERS_OWNED true -> false. The runtime role loses SSOProviderOwn on
	// public.sso_providers, less what the public read pass and SSOProviderWriteColumns still give it.
	ssoProvidersOffAckDigest = "0000000000000000"
	ssoProvidersOffLostRows  = 0
	// platformRolesOffAckDigest: AUTH_PLATFORM_ROLES_OWNED true -> false, with the chart's session readers (go-api's login,
	// also a workload reader, and query-api's login). Each loses the PlatformRoleReaderColumns it does not also read as
	// a workload reader. The runtime role loses nothing: RuntimePosture does not read the switch.
	platformRolesOffAckDigest = "0000000000000000"
	platformRolesOffLostRows  = 10
	// publicPrivilegeSetDigest: everything the grants pass may give the runtime role in the ops schema (the migrator's
	// WITH GRANT OPTION scope), digested like a narrowing, so a grant added to or dropped from it fails here first.
	publicPrivilegeSetDigest = "0000000000000000"
	publicPrivilegeSetRows   = 0
)

// privilegeRecords expands a PublicPrivilegeSet into grant records with bare table names.
func privilegeRecords(set []PublicPrivilege) []GrantRecord {
	var records []GrantRecord
	for _, p := range set {
		if p.Columns == nil {
			records = append(records, GrantRecord{Kind: "relation", Object: p.Table, Privilege: p.Privilege})
			continue
		}
		for _, column := range p.Columns {
			records = append(records, GrantRecord{Kind: "column", Object: p.Table, Column: column, Privilege: p.Privilege})
		}
	}
	return records
}

// readRecords expands column SELECT reads into grant records.
func readRecords(reads []ColumnGrant) []GrantRecord {
	var records []GrantRecord
	for _, read := range reads {
		for _, column := range read.Columns {
			records = append(records, GrantRecord{Kind: "column", Object: read.Table, Column: column, Privilege: "SELECT"})
		}
	}
	return records
}

func sortedLost(lost []GrantRecord) []GrantRecord {
	sort.Slice(lost, func(i, j int) bool { return lost[i].less(lost[j]) })
	return lost
}

func TestTheSSOProvidersOffAckDigest(t *testing.T) {
	lost := narrowedGrants(privilegeRecords(publicPrivilegeSetFor(true, true, false)), privilegeRecords(publicPrivilegeSetFor(true, false, false)))
	for i := range lost {
		lost[i].Object = publicSchema + "." + lost[i].Object
	}
	lost = sortedLost(lost)
	for _, g := range lost {
		if g.Object != publicSchema+"."+ssoProvidersTable {
			t.Fatalf("the SSO providers switch-off loses %s, outside %s.%s", g, publicSchema, ssoProvidersTable)
		}
	}
	if got := narrowingDigest(lost); got != ssoProvidersOffAckDigest || len(lost) != ssoProvidersOffLostRows {
		t.Fatalf("SSO providers switch-off: digest %s over %d grants, want %s over %d:\n%v", got, len(lost), ssoProvidersOffAckDigest, ssoProvidersOffLostRows, lost)
	}
}

func TestThePlatformRolesOffAckDigest(t *testing.T) {
	var lost []GrantRecord
	for _, reader := range []struct {
		role     string
		workload bool
	}{{"devhealth_api", true}, {"devhealth_query_api", false}} {
		lost = append(lost, readerNarrowing(reader.role,
			readRecords(SessionReaderReadsWith(true, reader.workload)), readRecords(SessionReaderReadsWith(false, reader.workload)))...)
	}
	lost = sortedLost(lost)
	if got := narrowingDigest(lost); got != platformRolesOffAckDigest || len(lost) != platformRolesOffLostRows {
		t.Fatalf("platform roles switch-off: digest %s over %d grants, want %s over %d:\n%v", got, len(lost), platformRolesOffAckDigest, platformRolesOffLostRows, lost)
	}
}

func TestThePublicPrivilegeSetIsPinned(t *testing.T) {
	set := narrowedGrants(privilegeRecords(PublicPrivilegeSet()), nil)
	if got := narrowingDigest(set); got != publicPrivilegeSetDigest || len(set) != publicPrivilegeSetRows {
		t.Fatalf("PublicPrivilegeSet: digest %s over %d grants, want %s over %d:\n%v", got, len(set), publicPrivilegeSetDigest, publicPrivilegeSetRows, set)
	}
}
