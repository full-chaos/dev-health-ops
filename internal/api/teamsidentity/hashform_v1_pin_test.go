package teamsidentity

import "testing"

// team_drift_changes.change_id: a moved byte brings back a dismissed or
// approved drift as pending.
func TestDriftChangeIDV1Pinned(t *testing.T) {
	name := "caf\u00e9 <team>"
	newJSON, err := canonicalFieldJSON("name", &observedTeamRow{Name: &name})
	if err != nil {
		t.Fatal(err)
	}
	oldJSON, err := marshalString([]string{"b", "a"})
	if err != nil {
		t.Fatal(err)
	}
	if newJSON != `"caf`+"\u00e9"+` <team>"` || oldJSON != `["b","a"]` {
		t.Fatalf("field JSON moved: new %s old %s", newJSON, oldJSON)
	}
	got, err := changeIDForTeamField("00000000-0000-4000-8000-000000000002", "team-synthetic", "name", oldJSON, newJSON, changeTypeField)
	if err != nil {
		t.Fatal(err)
	}
	const want = "79f932a77523305d50b8c838779dd2d58aaf1832eac4b9a8c5c07b8597a19ba8"
	if got != want {
		t.Fatalf("change_id moved: got %s, want %s", got, want)
	}
}
