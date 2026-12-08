package devhealth_test

import (
	"encoding/json"
	"os"
	"testing"

	"gopkg.in/yaml.v3"
)

// CHAOS-14880: a go-worker group the chart admits to the Valkey NetworkPolicy (`valkey: true`) is the group the deployment manifest
// says needs Valkey (requires_valkey), and the other way round. Both files are read as shipped.
func TestWorkerGroupValkeyFlagMatchesDeploymentManifest(t *testing.T) {
	var values struct {
		GoWorkers struct {
			Groups []struct {
				Name   string `yaml:"name"`
				Valkey bool   `yaml:"valkey"`
			} `yaml:"groups"`
		} `yaml:"goWorkers"`
	}
	raw, err := os.ReadFile("values.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(raw, &values); err != nil {
		t.Fatal(err)
	}
	var manifest struct {
		Processes []struct {
			Name           string `json:"name"`
			RequiresValkey bool   `json:"requires_valkey"`
		} `json:"processes"`
	}
	raw, err = os.ReadFile("../../go-workers/deployment.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatal(err)
	}
	need := map[string]bool{}
	for _, p := range manifest.Processes {
		need[p.Name] = p.RequiresValkey
	}
	if len(values.GoWorkers.Groups) == 0 || len(need) == 0 {
		t.Fatalf("read %d chart groups and %d manifest processes: the check measured nothing", len(values.GoWorkers.Groups), len(need))
	}
	for _, g := range values.GoWorkers.Groups {
		want, ok := need[g.Name]
		if !ok {
			t.Errorf("chart group %s is not in deployment.json", g.Name)
			continue
		}
		if g.Valkey != want {
			t.Errorf("group %s: chart valkey=%v, deployment.json requires_valkey=%v", g.Name, g.Valkey, want)
		}
	}
	if !need["heavy"] {
		t.Errorf("heavy opens Valkey on the daily-finalize arm: requires_valkey must be true")
	}
}
