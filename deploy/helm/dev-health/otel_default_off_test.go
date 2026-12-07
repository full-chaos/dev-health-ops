package devhealth_test

import (
	"encoding/base64"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// otelNonReaderImages are the repository names (last path segment, no tag or digest) of workloads whose binary never
// reads OTEL_ENABLED. A container whose repository is neither a dho-family name nor listed here fails the test, so a
// new workload cannot skip the check silently.
var otelNonReaderImages = []string{"dev-health-web", "postgres", "valkey", "clickhouse-server", "pgbouncer"}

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

// imageRepository is the last path segment of the image repository: no registry, no tag, no digest.
func imageRepository(image string) string {
	if i := strings.IndexByte(image, '@'); i >= 0 {
		image = image[:i]
	}
	name := image[strings.LastIndexByte(image, '/')+1:]
	if i := strings.IndexByte(name, ':'); i >= 0 {
		name = name[:i]
	}
	return name
}

// otelImageClass classifies an image by its repository name, matched whole: the dho family is dho and the
// dev-health-go-* names; known is false for a name on neither list.
func otelImageClass(image string) (reader, known bool) {
	repo := imageRepository(image)
	if repo == "dho" || strings.HasPrefix(repo, "dev-health-go-") {
		return true, true
	}
	return false, slices.Contains(otelNonReaderImages, repo)
}

func (c otelContainer) reader(t *testing.T) bool {
	image, _ := at(c.spec, "image").(string)
	reader, known := otelImageClass(image)
	if !known {
		t.Errorf("%s container %s: image %q is neither a dho image nor on otelNonReaderImages", c.workload, c.name, image)
	}
	return reader
}

// sourceValue is the OTEL_ENABLED an envFrom source (a ConfigMap or a Secret of the render) carries.
func (c otelContainer) sourceValue(source any) (string, bool) {
	for _, doc := range c.docs {
		switch {
		case at(doc, "kind") == "ConfigMap" && at(source, "configMapRef", "name") == at(doc, "metadata", "name"):
			v, ok := at(doc, "data", "OTEL_ENABLED").(string)
			return v, ok
		case at(doc, "kind") == "Secret" && at(source, "secretRef", "name") == at(doc, "metadata", "name"):
			if v, ok := at(doc, "stringData", "OTEL_ENABLED").(string); ok {
				return v, true
			}
			if v, ok := at(doc, "data", "OTEL_ENABLED").(string); ok {
				raw, err := base64.StdEncoding.DecodeString(v)
				return string(raw), err == nil
			}
			return "", false
		}
	}
	return "", false
}

// binding is the OTEL_ENABLED the container gets: its own env entries (raw count returned; an explicit entry beats
// every envFrom source) or, failing that, the envFrom sources in order, where a later source wins.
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
		if v, ok := c.sourceValue(source); ok {
			value, bound = v, true
		}
	}
	return value, 0, bound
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
			value, entries, bound := c.binding()
			switch {
			case entries > 1:
				t.Errorf("%s: %s container %s: %d OTEL_ENABLED env entries, want at most one", set, c.workload, c.name, entries)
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
			if value, entries, bound := c.binding(); entries > 1 || !bound || value != "true" {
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

// A config.OTEL_ENABLED that is empty or removed must still leave every reader with "false": the ConfigMap readers
// fall to the binary default, which is on, when the key renders empty or not at all.
func TestChartOtelEnabledEmptyOrRemovedResolvesFalse(t *testing.T) {
	t.Parallel()

	variants := map[string][]string{
		"empty string": {"--set-string", "config.OTEL_ENABLED="},
		"null":         {"--set", "config.OTEL_ENABLED=null"},
		"json null":    {"--set-json", "config.OTEL_ENABLED=null"},
	}
	for variant, extra := range variants {
		for set, args := range otelRenderSets() {
			readers := 0
			for _, c := range otelContainers(renderRelease(t, "a", append(slices.Clone(args), extra...)...)) {
				if !c.reader(t) {
					continue
				}
				readers++
				value, entries, bound := c.binding()
				if entries > 1 || !bound || value != "false" {
					t.Errorf("%s / %s: %s container %s: OTEL_ENABLED = %v (entries %d, bound %v), want \"false\"", variant, set, c.workload, c.name, value, entries, bound)
				}
			}
			if readers == 0 {
				t.Errorf("%s / %s: no dho container rendered", variant, set)
			}
		}
	}
}

// The migrate Job envFroms the ConfigMap, then the hook Secret: a later source wins, so an OTEL_ENABLED in
// migrations.hook.secretData is the value the Job runs with, and the census must resolve it.
func TestChartOtelEnabledResolvesEveryEnvFromSource(t *testing.T) {
	t.Parallel()

	docs := renderRelease(t, "a", append(phaseArgs(4), "--set-string", "migrations.hook.secretData.OTEL_ENABLED=true")...)
	seen := 0
	for _, c := range otelContainers(docs) {
		if !c.reader(t) {
			continue
		}
		from, _ := at(c.spec, "envFrom").([]any)
		for _, source := range from {
			if at(source, "secretRef") == nil {
				continue
			}
			if _, ok := c.sourceValue(source); !ok {
				continue
			}
			seen++
			if value, entries, bound := c.binding(); entries != 0 || !bound || value != "true" {
				t.Errorf("%s container %s: OTEL_ENABLED = %v (entries %d, bound %v), want \"true\" from the later Secret source", c.workload, c.name, value, entries, bound)
			}
		}
	}
	if seen == 0 {
		t.Error("no dho container envFroms a Secret that carries OTEL_ENABLED")
	}
}

func TestOtelImageClassMatchesTheRepositoryNameExactly(t *testing.T) {
	t.Parallel()

	digest := "@sha256:" + strings.Repeat("a", 64)
	cases := []struct {
		image         string
		reader, known bool
	}{
		{"ghcr.io/full-chaos/dev-health-go-dho:0.1.0", true, true},
		{"registry.example.test:5000/mirror/dev-health-go-dho" + digest, true, true},
		{"registry.example.test/postgres/dev-health-go-dho:1", true, true},
		{"ghcr.io/full-chaos/dho:sha-0123456789ab", true, true},
		{"postgres:18-alpine" + digest, false, true},
		{"registry.example.test/mirror/clickhouse-server:1", false, true},
		{"registry.example.test/postgres/rogue-worker:1", false, false},
		{"registry.example.test/dho/postgres-proxy:1", false, false},
		{"registry.example.test/mirror/dev-health-web-extra:1", false, false},
		{"ghcr.io/full-chaos/dhox:1", false, false},
	}
	for _, tc := range cases {
		if reader, known := otelImageClass(tc.image); reader != tc.reader || known != tc.known {
			t.Errorf("%s: reader %v known %v, want reader %v known %v", tc.image, reader, known, tc.reader, tc.known)
		}
	}
}
