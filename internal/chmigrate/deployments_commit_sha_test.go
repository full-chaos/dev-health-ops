package chmigrate_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

const deploymentsCommitSHAVersion = "172_deployments_commit_sha.sql"

// 172 adds exactly the defaulted commit_sha column of deployments, and nothing else: no key change.
func TestMigration172IsTheOneDefaultedCommitSHAColumn(t *testing.T) {
	chain, err := chmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	var migration *chmigrate.ChainFile
	for index := range chain {
		if chain[index].Version == deploymentsCommitSHAVersion {
			migration = &chain[index]
		}
	}
	if migration == nil {
		t.Fatalf("the live chain does not hold %s", deploymentsCommitSHAVersion)
	}
	var got []string
	for _, statement := range chmigrate.SplitStatements(migration.SQL) {
		got = append(got, strings.Join(strings.Fields(statement), " "))
	}
	want := []string{
		"ALTER TABLE deployments ADD COLUMN IF NOT EXISTS commit_sha String DEFAULT ''",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("%s is\n  %s\nwant\n  %s", deploymentsCommitSHAVersion, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}
