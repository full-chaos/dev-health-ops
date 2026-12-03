package chmigrate_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

const testCaseResultsNameCodecVersion = "174_test_case_results_name_codec.sql"

// 174 sets the codec of the two name columns of test_case_results and nothing else: no type, default or key change.
func TestMigration174IsTheZSTDCodecOfTheTwoNameColumnsOnly(t *testing.T) {
	chain, err := chmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	var migration *chmigrate.ChainFile
	for index := range chain {
		if chain[index].Version == testCaseResultsNameCodecVersion {
			migration = &chain[index]
		}
	}
	if migration == nil {
		t.Fatalf("the live chain does not hold %s", testCaseResultsNameCodecVersion)
	}
	var got []string
	for _, statement := range chmigrate.SplitStatements(migration.SQL) {
		got = append(got, strings.Join(strings.Fields(statement), " "))
	}
	want := []string{
		"ALTER TABLE test_case_results MODIFY COLUMN case_name CODEC(ZSTD(3))",
		"ALTER TABLE test_case_results MODIFY COLUMN class_name CODEC(ZSTD(3))",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("%s is\n  %s\nwant\n  %s", testCaseResultsNameCodecVersion, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}
