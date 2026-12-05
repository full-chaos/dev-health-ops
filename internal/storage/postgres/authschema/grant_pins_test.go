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
	ssoProvidersOffAckDigest = "d56ff3cd55a05292"
	ssoProvidersOffLostRows  = 30
	// platformRolesOffAckDigest: AUTH_PLATFORM_ROLES_OWNED true -> false, with the session readers devhealth_api (go-api's
	// login) and devhealth_query_api (query-api's login) and workloadReaderRoles [devhealth_api] (the go-api login as workload reader). Each
	// reader loses the PlatformRoleReaderColumns it does not also read as a workload reader. The runtime role loses
	// nothing: RuntimePosture does not read the switch.
	platformRolesOffAckDigest = "236087068e309f0f"
	platformRolesOffLostRows  = 10
	// platformRolesOffNoWorkloadReaderAckDigest: the same switch-off with workloadReaderRoles empty (the chart default):
	// each reader loses all six platform reads.
	platformRolesOffNoWorkloadReaderAckDigest = "0000000000000000"
	platformRolesOffNoWorkloadReaderLostRows  = 12
	// publicPrivilegeSetDigest: everything the grants pass may give the runtime role in the ops schema (the migrator's
	// WITH GRANT OPTION scope), digested like a narrowing, so a grant added to or dropped from it fails here first.
	publicPrivilegeSetDigest = "e119eef780a32267"
	publicPrivilegeSetRows   = 198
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
	lost := narrowedGrants(privilegeRecords(publicPrivilegeSetFor(true, false)), privilegeRecords(publicPrivilegeSetFor(false, false)))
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

// platformRolesOffLost is what the guard loses on a platform roles switch-off for the two session readers, with
// devhealth_api a workload reader or not.
func platformRolesOffLost(apiWorkloadReader bool) []GrantRecord {
	var lost []GrantRecord
	for _, reader := range []struct {
		role     string
		workload bool
	}{{"devhealth_api", apiWorkloadReader}, {"devhealth_query_api", false}} {
		lost = append(lost, readerNarrowing(reader.role,
			readRecords(SessionReaderReadsWith(true, reader.workload)), readRecords(SessionReaderReadsWith(false, reader.workload)))...)
	}
	return sortedLost(lost)
}

func TestThePlatformRolesOffAckDigest(t *testing.T) {
	lost := platformRolesOffLost(true)
	if got := narrowingDigest(lost); got != platformRolesOffAckDigest || len(lost) != platformRolesOffLostRows {
		t.Fatalf("platform roles switch-off, workloadReaderRoles [devhealth_api]: digest %s over %d grants, want %s over %d:\n%v", got, len(lost), platformRolesOffAckDigest, platformRolesOffLostRows, lost)
	}
}

func TestThePlatformRolesOffAckHoldsWithoutAWorkloadReader(t *testing.T) {
	lost := platformRolesOffLost(false)
	if got := narrowingDigest(lost); got != platformRolesOffNoWorkloadReaderAckDigest || len(lost) != platformRolesOffNoWorkloadReaderLostRows {
		t.Fatalf("platform roles switch-off, workloadReaderRoles empty: digest %s over %d grants, want %s over %d:\n%v", got, len(lost), platformRolesOffNoWorkloadReaderAckDigest, platformRolesOffNoWorkloadReaderLostRows, lost)
	}
}

func TestThePublicPrivilegeSetIsPinned(t *testing.T) {
	set := narrowedGrants(privilegeRecords(PublicPrivilegeSet()), nil)
	if got := narrowingDigest(set); got != publicPrivilegeSetDigest || len(set) != publicPrivilegeSetRows {
		t.Fatalf("PublicPrivilegeSet: digest %s over %d grants, want %s over %d:\n%v", got, len(set), publicPrivilegeSetDigest, publicPrivilegeSetRows, set)
	}
}
