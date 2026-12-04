package chmigrate_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

const reposTombstoneVersion = "180_repos_tombstone.sql"

// The migration adds exactly the two tombstone columns of repos (CHAOS-9235), and nothing else: no key change.
func TestMigrationReposTombstoneAddsTheTwoTombstoneColumns(t *testing.T) {
	chain, err := chmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	var migration *chmigrate.ChainFile
	for index := range chain {
		if chain[index].Version == reposTombstoneVersion {
			migration = &chain[index]
		}
	}
	if migration == nil {
		t.Fatalf("the live chain does not hold %s", reposTombstoneVersion)
	}
	var got []string
	for _, statement := range chmigrate.SplitStatements(migration.SQL) {
		got = append(got, strings.Join(strings.Fields(statement), " "))
	}
	want := []string{
		"ALTER TABLE repos ADD COLUMN IF NOT EXISTS is_deleted UInt8 DEFAULT 0",
		"ALTER TABLE repos ADD COLUMN IF NOT EXISTS deleted_at Nullable(DateTime64(3, 'UTC'))",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("%s is\n  %s\nwant\n  %s", reposTombstoneVersion, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}
