package postgres

import (
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
)

const finalizeSourcePath = "../../syncdispatchruntime/native_finalize_sync_run.go"

func readFinalizeSource(t *testing.T) string {
	t.Helper()
	source, err := os.ReadFile(finalizeSourcePath)
	if err != nil {
		t.Fatal(err)
	}
	return string(source)
}

func domainColumnPrivileges(table string) map[string][]string {
	byPrivilege := map[string][]string{}
	for _, column := range domainPosture().ColumnScoped {
		if column.TableName == table {
			byPrivilege[column.Privilege] = append(byPrivilege[column.Privilege], column.ColumnName)
		}
	}
	for privilege := range byPrivilege {
		sort.Strings(byPrivilege[privilege])
	}
	return byPrivilege
}

func sortedFields(list string) []string {
	var columns []string
	for _, field := range strings.Split(list, ",") {
		if name := strings.TrimSpace(field); name != "" {
			columns = append(columns, name)
		}
	}
	sort.Strings(columns)
	return columns
}

// The domain role writes sync_configurations only through finalize's last_sync_* stamp (CHAOS-4215): table-wide
// SELECT, no table-wide write, and an UPDATE on exactly the columns that stamp sets.
func TestDomainPostureUpdatesOnlyTheSyncConfigurationColumnsFinalizeStamps(t *testing.T) {
	t.Parallel()

	var found bool
	for _, table := range domainPosture().RequiredTables {
		if table.TableName != "sync_configurations" {
			continue
		}
		found = true
		if table.AllowInsert || table.AllowUpdate || table.AllowDelete {
			t.Fatalf("domain posture grants a table-wide write on sync_configurations: %+v", table)
		}
	}
	if !found {
		t.Fatal("domain posture has no sync_configurations row: finalize's canonical-config lookup needs SELECT")
	}

	matches := regexp.MustCompile(`(?s)UPDATE public\.sync_configurations\s+SET (.*?)\s+WHERE`).FindAllStringSubmatch(readFinalizeSource(t), -1)
	if len(matches) != 1 {
		t.Fatalf("found %d UPDATE public.sync_configurations statements in %s, want 1", len(matches), finalizeSourcePath)
	}
	var stamped []string
	for _, assignment := range strings.Split(matches[0][1], ",") {
		stamped = append(stamped, strings.TrimSpace(strings.SplitN(assignment, "=", 2)[0]))
	}
	sort.Strings(stamped)

	privileges := domainColumnPrivileges("sync_configurations")
	if !slices.Equal(privileges["UPDATE"], stamped) {
		t.Fatalf("domain posture sync_configurations UPDATE columns = %v, want the stamp's SET list %v", privileges["UPDATE"], stamped)
	}
	for privilege := range privileges {
		if privilege != "UPDATE" {
			t.Fatalf("domain posture declares a column %s on sync_configurations: %v", privilege, privileges[privilege])
		}
	}
}

// The compute checkpoint is insert-only on the domain role (CHAOS-4215): no RequiredTables row (that row implies
// SELECT), and a column INSERT on exactly the columns finalize's INSERT names.
func TestDomainPostureInsertsComputeCheckpointsWithoutSelect(t *testing.T) {
	t.Parallel()

	for _, table := range domainPosture().RequiredTables {
		if table.TableName == "sync_compute_checkpoints" {
			t.Fatalf("domain posture declares sync_compute_checkpoints table-wide, so the role holds SELECT: %+v", table)
		}
	}

	matches := regexp.MustCompile(`(?s)INSERT INTO public\.sync_compute_checkpoints \((.*?)\)\s*VALUES`).FindAllStringSubmatch(readFinalizeSource(t), -1)
	if len(matches) != 1 {
		t.Fatalf("found %d INSERT INTO public.sync_compute_checkpoints statements in %s, want 1", len(matches), finalizeSourcePath)
	}
	inserted := sortedFields(matches[0][1])

	privileges := domainColumnPrivileges("sync_compute_checkpoints")
	if !slices.Equal(privileges["INSERT"], inserted) {
		t.Fatalf("domain posture sync_compute_checkpoints INSERT columns = %v, want the INSERT's column list %v", privileges["INSERT"], inserted)
	}
	for privilege := range privileges {
		if privilege != "INSERT" {
			t.Fatalf("domain posture declares a column %s on sync_compute_checkpoints: %v", privilege, privileges[privilege])
		}
	}
}
