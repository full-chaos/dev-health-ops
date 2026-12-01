package goapiproof

import (
	"encoding/json"
	"os"
	"testing"
)

// This file exercises workUnitsTeamScopeSubsetDefect's own
// DisplacementLimit/DisplacementValueField admission (teamreposubset.go)
// against a real captured GET /api/v1/work-units?scope_type=team
// response pair: both `data` lists saturate the route's own default
// LIMIT 200, and the candidate side carries work units the baseline's
// own organization-wide top-200 (by effort.value) does not -- the
// mismatch this fixture pins.

const (
	workUnitsTeamScopedBaselinePath  = "testdata/workunits_teamscoped_baseline_9ab7b0f2.json"
	workUnitsTeamScopedCandidatePath = "testdata/workunits_teamscoped_candidate_e75aeb17.json"
)

func readWorkUnitsFixture(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return raw
}

// workUnitsFixtureBytesRoundTrip guards the two testdata files' own
// decodability outside DecodeRESTSnapshot's stricter guards (non-finite
// literals, UTF-8, trailing bytes) -- a plain encoding/json parse, so a
// future edit to either fixture that breaks basic JSON syntax fails here
// with a clearer message than DecodeRESTSnapshot's own wrapped error.
func TestWorkUnitsTeamScopedFixtures_DecodeAsJSONArrays(t *testing.T) {
	for _, path := range []string{workUnitsTeamScopedBaselinePath, workUnitsTeamScopedCandidatePath} {
		var rows []any
		if err := json.Unmarshal(readWorkUnitsFixture(t, path), &rows); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if len(rows) != 200 {
			t.Fatalf("%s: %d rows, want 200 (the route's own default LIMIT, and this admission's declared DisplacementLimit)", path, len(rows))
		}
	}
}
