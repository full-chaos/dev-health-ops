package providersync

import (
	"encoding/json"
	"testing"
	"time"
)

// CHAOS-14084: the member path is provenance; a chunk prepared before it and prepared again after it must keep one digest.
func TestEffectDigestIgnoresTheSuiteReportMemberPath(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	build := func(path string, quoted bool) EffectBatch {
		if quoted {
			path += `"/x`
		}
		var rows []json.RawMessage
		for _, id := range []string{"b", "a"} {
			encoded, err := json.Marshal(testSuiteResultRow{OrgID: "org", RepoID: "repo", RunID: "run", SuiteID: id, SuiteName: "n", LastSynced: at, Retracted: id == "a", ReportMemberPath: path})
			if err != nil {
				t.Fatal(err)
			}
			rows = append(rows, encoded)
		}
		batch, err := BuildEffectBatch("test_suite_results", EffectReadbackRequired, rows)
		if err != nil {
			t.Fatal(err)
		}
		return batch
	}
	before, after, odd := build("", false), build("results/junit.xml", false), build("results/junit.xml", true)
	if before.ContentDigest != after.ContentDigest || before.ContentDigest != odd.ContentDigest {
		t.Fatalf("digests differ: %s %s %s", before.ContentDigest, after.ContentDigest, odd.ContentDigest)
	}
	if string(after.Rows[0]) == string(before.Rows[0]) {
		t.Fatal("the stored rows must keep the member path")
	}
}
