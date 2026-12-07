package authschema

import (
	"context"
	"slices"
	"strings"
	"testing"
)

// A former workload reader's loss is every direct grant it held, named by it: the registry read, the session read and
// USAGE, where readerNarrowing keeps only the declared platform and registry columns of a listed reader.
func TestFormerReaderNarrowingNamesEveryLostGrant(t *testing.T) {
	before := []GrantRecord{
		{Kind: "schema", Object: "auth", Privilege: "USAGE"},
		{Kind: "column", Object: "workloads", Column: "principal_id", Privilege: "SELECT"},
		{Kind: "column", Object: "principals", Column: "disabled_at", Privilege: "SELECT"},
		{Kind: "column", Object: "sessions", Column: "id", Privilege: "SELECT"},
		{Kind: "column", Object: "users", Column: "password_updated_at", Privilege: "SELECT"},
	}
	lost := formerReaderNarrowing("devhealth_api", before, nil)
	if len(lost) != len(before) {
		t.Fatalf("formerReaderNarrowing lost %d grants, want all %d: %+v", len(lost), len(before), lost)
	}
	for _, g := range lost {
		if g.Role != "devhealth_api" {
			t.Errorf("lost grant %+v is not named by the former reader", g)
		}
	}
	for _, want := range before {
		want.Role = "devhealth_api"
		if !slices.Contains(lost, want) {
			t.Errorf("formerReaderNarrowing does not name %+v", want)
		}
	}
	if kept := formerReaderNarrowing("devhealth_api", before, before); len(kept) != 0 {
		t.Errorf("nothing revoked, yet formerReaderNarrowing lost %+v", kept)
	}
	if listed := readerNarrowing("devhealth_api", before, nil); len(listed) >= len(lost) {
		t.Errorf("readerNarrowing names %d grants; a former reader's loss must be wider (session read and USAGE)", len(listed))
	}
}

// C1: the former reader read is the direct ACL of workloads (table and column), never an effective-privilege check,
// which is true through a membership and for a superuser.
func TestFormerWorkloadReadersQueryReadsTheDirectACLOnly(t *testing.T) {
	for _, banned := range []string{"has_table_privilege", "has_column_privilege", "has_any_column_privilege"} {
		if strings.Contains(formerWorkloadReadersQuery, banned) {
			t.Errorf("the former workload reader query uses %s", banned)
		}
	}
	for _, want := range []string{"aclexplode(r.relacl)", "aclexplode(att.attacl)", "g.grantee <> 0", "NOT ro.rolsuper", "ro.rolname <> current_user"} {
		if !strings.Contains(formerWorkloadReadersQuery, want) {
			t.Errorf("the former workload reader query lacks %q", want)
		}
	}
	if workloadRegistryTable != WorkloadReaderReads()[0].Table {
		t.Errorf("workloadRegistryTable = %q, want the WorkloadReaderReads registry table %q", workloadRegistryTable, WorkloadReaderReads()[0].Table)
	}
}

// A former workload reader that a configured function writer names as a caller keeps plain USAGE (the function writer
// pass grants it again); any other former reader, or a caller of a writer that is not set, loses all of it.
func TestFormerReaderRevokesKeepUsageOfAFunctionCallerOnly(t *testing.T) {
	schemaID, err := NewValidatedIdentifier("auth")
	if err != nil {
		t.Fatal(err)
	}
	withWriter := Options{Schema: "auth", RuntimeRole: "auth_runtime",
		PushLifecycleWriterRole: "push_writer", PushLifecycleCallerRoles: []string{"devhealth_api", "devhealth_worker"}}
	noWriter := Options{Schema: "auth", RuntimeRole: "auth_runtime", PushLifecycleCallerRoles: []string{"devhealth_api"}}
	for _, c := range []struct {
		name      string
		options   Options
		reader    string
		keepUsage bool
	}{
		{"a caller of a configured writer", withWriter, "devhealth_api", true},
		{"a former reader that is no caller", withWriter, "devhealth_other", false},
		{"a caller of a writer that is not set", noWriter, "devhealth_api", false},
	} {
		statements, err := formerReaderRevokes(context.Background(), &ownerProbeQuerier{}, c.options, schemaID, c.reader)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		joined := strings.Join(statements, "\n")
		for _, want := range []string{"REVOKE ALL ON ALL TABLES IN SCHEMA", "REVOKE ALL ON ALL SEQUENCES IN SCHEMA"} {
			if !strings.Contains(joined, want) {
				t.Errorf("%s: no %q in\n%s", c.name, want, joined)
			}
		}
		revokesAll := strings.Contains(joined, "REVOKE ALL ON SCHEMA")
		keeps := strings.Contains(joined, "REVOKE CREATE ON SCHEMA") && strings.Contains(joined, "REVOKE GRANT OPTION FOR USAGE ON SCHEMA")
		if c.keepUsage && (revokesAll || !keeps) {
			t.Errorf("%s: USAGE must stay (CREATE and the grant option revoked):\n%s", c.name, joined)
		}
		if !c.keepUsage && (!revokesAll || keeps) {
			t.Errorf("%s: every schema privilege must be revoked:\n%s", c.name, joined)
		}
	}
}

// The reader shape is the union of the reader manifests: USAGE on the schema and the reader columns' SELECT, none with
// a grant option. Each other kind of record is outside it.
func TestReaderShapeOutsideNamesEveryNonReaderRecord(t *testing.T) {
	var readers []GrantRecord
	readers = append(readers, GrantRecord{Kind: "schema", Object: "auth", Privilege: "USAGE"})
	for _, read := range SessionReaderReadsWith(true, true) {
		for _, column := range read.Columns {
			readers = append(readers, GrantRecord{Kind: "column", Object: read.Table, Column: column, Privilege: "SELECT"})
		}
	}
	if got := readerShapeOutside(readers); len(got) != 0 {
		t.Fatalf("the reader grants are outside the reader shape: %+v", got)
	}
	for _, c := range []struct {
		name   string
		record GrantRecord
	}{
		{"a table-level SELECT", GrantRecord{Kind: "relation", Object: "workloads", Privilege: "SELECT"}},
		{"an INSERT", GrantRecord{Kind: "relation", Object: "sessions", Privilege: "INSERT"}},
		{"a column UPDATE on a reader column", GrantRecord{Kind: "column", Object: "sessions", Column: "revoked_at", Privilege: "UPDATE"}},
		{"a SELECT of a non-reader column", GrantRecord{Kind: "column", Object: "users", Column: "email", Privilege: "SELECT"}},
		{"a projection reader column", GrantRecord{Kind: "column", Object: "credential_projection", Column: "domain_owner", Privilege: "SELECT"}},
		{"a sequence USAGE", GrantRecord{Kind: "relation", Object: "auth_outbox_events_id_seq", Privilege: "USAGE"}},
		{"CREATE on the schema", GrantRecord{Kind: "schema", Object: "auth", Privilege: "CREATE"}},
		{"a reader column SELECT with the grant option", GrantRecord{Kind: "column", Object: "workloads", Column: "principal_id", Privilege: "SELECT", Grantable: true}},
		{"USAGE on the schema with the grant option", GrantRecord{Kind: "schema", Object: "auth", Privilege: "USAGE", Grantable: true}},
	} {
		got := readerShapeOutside(append(append([]GrantRecord(nil), readers...), c.record))
		if len(got) != 1 || got[0] != c.record {
			t.Errorf("%s: outside = %+v, want exactly %+v", c.name, got, c.record)
		}
	}
}
