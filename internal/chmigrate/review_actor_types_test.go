package chmigrate_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
)

const reviewActorTypesVersion = "178_review_actor_types.sql"

// The migration adds exactly the two defaulted actor type columns (reviewer of a review, author of a pull request), and nothing else: no key change.
func TestMigrationReviewActorTypesAddsTheTwoDefaultedColumns(t *testing.T) {
	chain, err := chmigrate.LoadChain()
	if err != nil {
		t.Fatal(err)
	}
	var migration *chmigrate.ChainFile
	for index := range chain {
		if chain[index].Version == reviewActorTypesVersion {
			migration = &chain[index]
		}
	}
	if migration == nil {
		t.Fatalf("the live chain does not hold %s", reviewActorTypesVersion)
	}
	var got []string
	for _, statement := range chmigrate.SplitStatements(migration.SQL) {
		got = append(got, strings.Join(strings.Fields(statement), " "))
	}
	want := []string{
		"ALTER TABLE git_pull_request_reviews ADD COLUMN IF NOT EXISTS reviewer_type String DEFAULT ''",
		"ALTER TABLE git_pull_requests ADD COLUMN IF NOT EXISTS author_type String DEFAULT ''",
	}
	if !slices.Equal(got, want) {
		t.Fatalf("%s is\n  %s\nwant\n  %s", reviewActorTypesVersion, strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
}
