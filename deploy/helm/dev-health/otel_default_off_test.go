package devhealth_test

import "testing"

func TestChartDefaultOtelEnabledIsFalse(t *testing.T) {
	t.Parallel()

	docs := renderRelease(t, "a")
	configMaps, readers := 0, 0
	for _, doc := range docs {
		switch at(doc, "kind") {
		case "ConfigMap":
			if value, ok := at(doc, "data", "OTEL_ENABLED").(string); ok {
				configMaps++
				if value != "false" {
					t.Errorf("ConfigMap %v: OTEL_ENABLED = %q, want \"false\"", at(doc, "metadata", "name"), value)
				}
			}
		case "Deployment", "Job", "CronJob":
			spec := at(doc, "spec", "template", "spec")
			if at(doc, "kind") == "CronJob" {
				spec = at(doc, "spec", "jobTemplate", "spec", "template", "spec")
			}
			containers, _ := at(spec, "containers").([]any)
			for _, container := range containers {
				env, _ := at(container, "env").([]any)
				for _, entry := range env {
					if at(entry, "name") == "OTEL_ENABLED" {
						readers++
						if at(entry, "value") != "false" {
							t.Errorf("%v %v: env OTEL_ENABLED = %v, want \"false\"", at(doc, "kind"), at(doc, "metadata", "name"), at(entry, "value"))
						}
					}
				}
			}
		}
	}
	if configMaps == 0 {
		t.Fatal("no ConfigMap renders OTEL_ENABLED")
	}
	t.Logf("%d ConfigMaps and %d explicit container envs carry OTEL_ENABLED", configMaps, readers)
}
