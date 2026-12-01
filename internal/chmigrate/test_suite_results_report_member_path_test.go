package chmigrate_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

const testSuiteResultsReportMemberPathVersion = "173_test_suite_results_report_member_path.sql"

// 173 adds exactly the defaulted report_member_path column of test_suite_results, and nothing else: no key change.
func TestMigration173IsTheOneDefaultedReportMemberPathColumn(t *testing.T) {
	chain, err := chmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	var migration *chmigrate.ChainFile
	for index := range chain {
		if chain[index].Version == testSuiteResultsReportMemberPathVersion {
			migration = &chain[index]
		}
	}
	if migration == nil {
		t.Fatalf("the live chain does not hold %s", testSuiteResultsReportMemberPathVersion)
	}
	var got []string
	for _, statement := range chmigrate.SplitStatements(migration.SQL) {
		got = append(got, strings.Join(strings.Fields(statement), " "))
	}
	want := []string{
		"ALTER TABLE test_suite_results ADD COLUMN IF NOT EXISTS report_member_path String DEFAULT ''",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("%s is\n  %s\nwant\n  %s", testSuiteResultsReportMemberPathVersion, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}
