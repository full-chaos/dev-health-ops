package devhealth_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// otelNonReaderImages are the images of workloads whose binary never reads OTEL_ENABLED. A container whose image is
// neither a dho-family image nor listed here fails the test, so a new workload cannot skip the check silently.
var otelNonReaderImages = []string{"dev-health-web", "postgres", "valkey", "clickhouse", "pgbouncer"}

// otelReaderContainers must appear in the renders below: a render set that stops producing one of them fails.
var otelReaderContainers = []string{
	"go-api", "query-api", "auth-service", "auth-migrate", "auth-grants", "auth-backfill",
	"provision-roles", "river-migrate", "route-activate-", "done", "migrate", "streak-index", "open-units-index", "finalize-outbox-index",
}

type otelContainer struct {
	workload, name string
	spec           map[string]any
	docs           []map[string]any
}

func otelRenderSets() map[string][]string {
	backfill := []string{"--set", "authService.backfill.enabled=true", "--set", "authService.backfill.verb=orgs-backfill", "--set", "authService.backfill.runId=r1"}
	indexHooks := []string{"--set", "migrations.hook.streakIndex.enabled=true", "--set", "migrations.hook.openUnitsIndex.enabled=true", "--set", "migrations.hook.finalizeOutboxIndex.enabled=true"}
	return map[string][]string{
		"default":     nil,
		"phase 4":     phaseArgs(4),
		"backfill":    phaseArgs(4, backfill...),
		"index hooks": phaseArgs(4, indexHooks...),
	}
}

func otelContainers(docs []map[string]any) []otelContainer {
	var out []otelContainer
	for _, doc := range docs {
		var spec any
		switch at(doc, "kind") {
		case "Deployment", "Job", "StatefulSet", "DaemonSet":
			spec = at(doc, "spec", "template", "spec")
		case "CronJob":
			spec = at(doc, "spec", "jobTemplate", "spec", "template", "spec")
		default:
			continue
		}
		for _, key := range []string{"containers", "initContainers"} {
			list, _ := at(spec, key).([]any)
			for _, c := range list {
				m, _ := c.(map[string]any)
				out = append(out, otelContainer{workload: strings.TrimSpace(at(doc, "kind").(string) + " " + at(doc, "metadata", "name").(string)), name: at(c, "name").(string), spec: m, docs: docs})
			}
		}
	}
	return out
}

func (c otelContainer) reader(t *testing.T) bool {
	image, _ := at(c.spec, "image").(string)
	if strings.Contains(image, "full-chaos/dev-health-go-") || strings.Contains(image, "full-chaos/dho") {
		return true
	}
	for _, name := range otelNonReaderImages {
		if strings.Contains(image, name) {
			return false
		}
	}
	t.Errorf("%s container %s: image %q is neither a dho image nor on otelNonReaderImages", c.workload, c.name, image)
	return false
}

// binding is the OTEL_ENABLED the container gets: its own env entries (count returned) or, failing that, a key of
// an envFrom ConfigMap.
func (c otelContainer) binding() (value any, entries int, bound bool) {
	env, _ := at(c.spec, "env").([]any)
	for _, entry := range env {
		if at(entry, "name") == "OTEL_ENABLED" {
			entries++
			value = at(entry, "value")
		}
	}
	if entries > 0 {
		return value, entries, true
	}
	from, _ := at(c.spec, "envFrom").([]any)
	for _, source := range from {
		ref := at(source, "configMapRef", "name")
		for _, doc := range c.docs {
			if at(doc, "kind") == "ConfigMap" && at(doc, "metadata", "name") == ref {
				if v, ok := at(doc, "data", "OTEL_ENABLED").(string); ok {
					return v, 0, true
				}
			}
		}
	}
	return nil, 0, false
}

func TestChartDefaultOtelEnabledIsFalse(t *testing.T) {
	t.Parallel()

	seen := map[string]bool{}
	configMaps := 0
	for set, args := range otelRenderSets() {
		docs := renderRelease(t, "a", args...)
		for _, doc := range docs {
			if at(doc, "kind") == "ConfigMap" {
				if value, ok := at(doc, "data", "OTEL_ENABLED").(string); ok {
					configMaps++
					if value != "false" {
						t.Errorf("%s: ConfigMap %v: OTEL_ENABLED = %q, want \"false\"", set, at(doc, "metadata", "name"), value)
					}
				}
			}
		}
		for _, c := range otelContainers(docs) {
			if !c.reader(t) {
				continue
			}
			for _, want := range otelReaderContainers {
				seen[want] = seen[want] || strings.HasPrefix(c.name, want)
			}
			value, _, bound := c.binding()
			switch {
			case !bound:
				t.Errorf("%s: %s container %s runs a dho binary and gets no OTEL_ENABLED: the binary default is on", set, c.workload, c.name)
			case value != "false":
				t.Errorf("%s: %s container %s: OTEL_ENABLED = %v, want \"false\"", set, c.workload, c.name, value)
			}
		}
	}
	if configMaps == 0 {
		t.Fatal("no ConfigMap renders OTEL_ENABLED")
	}
	for _, want := range otelReaderContainers {
		if !seen[want] {
			t.Errorf("no render set produced a dho container named %q*: the census would skip it", want)
		}
	}
}

func TestChartOtelEnabledValueReachesEveryReader(t *testing.T) {
	t.Parallel()

	for set, args := range otelRenderSets() {
		docs := renderRelease(t, "a", append(slices.Clone(args), "--set", "config.OTEL_ENABLED=true")...)
		for _, c := range otelContainers(docs) {
			// auth-service has its own switch (authService.tracing.enabled), always rendered.
			if !c.reader(t) || c.name == "auth-service" {
				continue
			}
			if value, _, bound := c.binding(); !bound || value != "true" {
				t.Errorf("%s: %s container %s: OTEL_ENABLED = %v (bound %v) with config.OTEL_ENABLED=true, want \"true\"", set, c.workload, c.name, value, bound)
			}
		}
	}
}

func TestChartOtelEnabledExtraEnvWins(t *testing.T) {
	t.Parallel()

	entry := `[{"name":"OTEL_ENABLED","value":"true"}]`
	queryEntry := `[{"name":"QUERY_API_DATABASE_ROLE","value":"devhealth_query"},{"name":"OTEL_ENABLED","value":"true"}]`
	cases := map[string]struct {
		set, value string
		container  string
	}{
		"go-api":   {"goApi.extraEnv", entry, "go-api"},
		"query":    {"queryApi.extraEnv", queryEntry, "query-api"},
		"backfill": {"authService.backfill.extraEnv", entry, "auth-backfill"},
	}
	backfill := []string{"--set", "authService.backfill.enabled=true", "--set", "authService.backfill.verb=orgs-backfill", "--set", "authService.backfill.runId=r1"}
	for name, tc := range cases {
		docs := renderRelease(t, "a", append(phaseArgs(4, backfill...), "--set-json", tc.set+"="+tc.value)...)
		found := false
		for _, c := range otelContainers(docs) {
			if c.name != tc.container {
				continue
			}
			found = true
			if value, entries, _ := c.binding(); entries != 1 || value != "true" {
				t.Errorf("%s: %d OTEL_ENABLED entries, value %v; want exactly one, \"true\" (extraEnv wins, no duplicate name)", name, entries, value)
			}
		}
		if !found {
			t.Errorf("%s: no container %s rendered", name, tc.container)
		}
	}
}

// Only the exact name OTEL_ENABLED in extraEnv replaces the chart entry: the binary reads that exact name, so a
// variant spelling would leave the container with no binding. go-api refuses a variant at render (any case, like every
// rendered name); query-api and the backfill Job keep the chart entry beside the variant.
func TestChartOtelEnabledVariantSpellingNeverSuppressesTheChartEntry(t *testing.T) {
	t.Parallel()

	backfill := []string{"--set", "authService.backfill.enabled=true", "--set", "authService.backfill.verb=orgs-backfill", "--set", "authService.backfill.runId=r1"}
	for _, spelling := range []string{"otel_enabled", " OTEL_ENABLED "} {
		variant := fmt.Sprintf(`{"name":%q,"value":"true"}`, spelling)
		_, out, err := renderAuth(t, append(phaseArgs(4, backfill...), "--set-json", "goApi.extraEnv=["+variant+"]")...)
		if err == nil {
			t.Errorf("go-api: extraEnv %q rendered; a variant spelling must be refused", spelling)
		} else if !strings.Contains(out, "goApi.extraEnv must not set") {
			t.Errorf("go-api: extraEnv %q: the refusal does not name extraEnv: %.300s", spelling, out)
		}
		cases := map[string]struct{ set, value, container string }{
			"query":    {"queryApi.extraEnv", `[{"name":"QUERY_API_DATABASE_ROLE","value":"devhealth_query"},` + variant + "]", "query-api"},
			"backfill": {"authService.backfill.extraEnv", "[" + variant + "]", "auth-backfill"},
		}
		for name, tc := range cases {
			docs := renderRelease(t, "a", append(phaseArgs(4, backfill...), "--set-json", tc.set+"="+tc.value)...)
			found := false
			for _, c := range otelContainers(docs) {
				if c.name != tc.container {
					continue
				}
				found = true
				if value, entries, _ := c.binding(); entries != 1 || value != "false" {
					t.Errorf("%s: extraEnv %q: %d exact OTEL_ENABLED entries, value %v; want the chart entry, one, \"false\"", name, spelling, entries, value)
				}
			}
			if !found {
				t.Errorf("%s: no container %s rendered", name, tc.container)
			}
		}
	}
}
