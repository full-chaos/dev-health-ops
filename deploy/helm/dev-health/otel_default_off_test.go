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
var otelNonReaderImages = []string{"dev-health-web", "postgres", "valkey", "clickhouse-server", "pgbouncer", "pgbouncer-exporter"}

var otelIndexJobs = []string{"streak-index", "open-units-index", "finalize-outbox-index"}

var otelIndexHookArgs = []string{
	"--set", "migrations.hook.streakIndex.enabled=true",
	"--set", "migrations.hook.openUnitsIndex.enabled=true",
	"--set", "migrations.hook.finalizeOutboxIndex.enabled=true",
}

type otelContainer struct {
	workload, name string
	spec           map[string]any
	docs           []map[string]any
}

type otelRenderSet struct {
	args, readers []string
}

func otelRenderSets() map[string]otelRenderSet {
	backfill := []string{"--set", "authService.backfill.enabled=true", "--set", "authService.backfill.verb=users-backfill", "--set", "authService.backfill.runId=r1"}
	defaultReaders := []string{
		"heavy", "ops", "sync", "sync-provider", "reconciler", "scheduler", "stream-external", "stream-ingest", "stream-pagerduty", "migrate",
	}
	phase4Readers := []string{
		"go-api", "query-api", "auth-service", "auth-migrate", "auth-grants", "provision-roles", "river-migrate", "migrate",
		"route-activate-dispatch-sync-run", "route-activate-finalize-sync-run", "route-activate-post-sync", "route-activate-reference-discovery", "done",
	}
	return map[string]otelRenderSet{
		"default":     {nil, defaultReaders},
		"exporter":    {exporterOn, defaultReaders},
		"phase 4":     {phaseArgs(4), phase4Readers},
		"backfill":    {phaseArgs(4, backfill...), append(slices.Clone(phase4Readers), "auth-backfill")},
		"index hooks": {phaseArgs(4, otelIndexHookArgs...), append(slices.Clone(phase4Readers), otelIndexJobs...)},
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

func (c otelContainer) sourceValue(source any) (string, bool) {
	key, ok := strings.CutPrefix("OTEL_ENABLED", aStr(at(source, "prefix")))
	if !ok || key == "" {
		return "", false
	}
	if ref := at(source, "configMapRef"); ref != nil {
		return c.sourceKey("ConfigMap", ref, key)
	}
	return c.sourceKey("Secret", at(source, "secretRef"), key)
}

func (c otelContainer) sourceKey(kind string, ref any, key string) (string, bool) {
	name := aStr(at(ref, "name"))
	if name == "" || key == "" {
		return "", false
	}
	doc := authDoc(c.docs, kind, name)
	if kind == "Secret" {
		if v, ok := at(doc, "stringData", key).(string); ok {
			return v, true
		}
	}
	v, ok := at(doc, "data", key).(string)
	if ok && kind == "Secret" {
		raw, err := base64.StdEncoding.DecodeString(v)
		return string(raw), err == nil
	}
	return v, ok
}

type otelBinding struct {
	value      any
	entries    int
	bound      bool
	unresolved string
}

func (b otelBinding) String() string {
	if b.unresolved != "" {
		return fmt.Sprintf("unresolved OTEL_ENABLED valueFrom %s (entries %d)", b.unresolved, b.entries)
	}
	return fmt.Sprintf("OTEL_ENABLED = %#v (entries %d, bound %v)", b.value, b.entries, b.bound)
}

func (c otelContainer) binding() (b otelBinding) {
	env, _ := at(c.spec, "env").([]any)
	for _, entry := range env {
		if at(entry, "name") != "OTEL_ENABLED" {
			continue
		}
		b.entries++
		b.value = at(entry, "value")
		if from := at(entry, "valueFrom"); from != nil {
			kind, ref := "ConfigMap", at(from, "configMapKeyRef")
			if ref == nil {
				kind, ref = "Secret", at(from, "secretKeyRef")
			}
			if v, ok := c.sourceKey(kind, ref, aStr(at(ref, "key"))); ok {
				b.value = v
			} else {
				b.unresolved = fmt.Sprint(from)
			}
		}
	}
	if b.entries > 0 {
		b.bound = b.unresolved == ""
		return b
	}
	from, _ := at(c.spec, "envFrom").([]any)
	for _, source := range from {
		if v, ok := c.sourceValue(source); ok {
			b.value, b.bound = v, true
		}
	}
	return b
}

func assertOtelDisabled(t *testing.T, docs []map[string]any, wantReaders []string) {
	t.Helper()
	wantConfigMaps := map[string]bool{"a-dev-health-config": true, "a-dev-health-migrate-config": true}
	for _, doc := range docs {
		if at(doc, "kind") != "ConfigMap" {
			continue
		}
		name := aStr(at(doc, "metadata", "name"))
		value := at(doc, "data", "OTEL_ENABLED")
		if (wantConfigMaps[name] || value != nil) && value != "false" {
			t.Errorf("ConfigMap %s: OTEL_ENABLED = %#v, want \"false\"", name, value)
		}
		delete(wantConfigMaps, name)
	}
	for name := range wantConfigMaps {
		t.Errorf("missing ConfigMap %s", name)
	}
	var readers []string
	for _, c := range otelContainers(docs) {
		if !c.reader(t) {
			continue
		}
		readers = append(readers, c.name)
		if b := c.binding(); b.entries > 1 || !b.bound || b.value != "false" {
			t.Errorf("%s container %s: %v, want one binding to \"false\"", c.workload, c.name, b)
		}
	}
	slices.Sort(readers)
	want := slices.Sorted(slices.Values(wantReaders))
	if !slices.Equal(readers, want) {
		t.Errorf("dho reader inventory = %v, want %v", readers, want)
	}
}

func TestChartDefaultOtelEnabledIsFalse(t *testing.T) {
	t.Parallel()

	for name, set := range otelRenderSets() {
		t.Run(name, func(t *testing.T) {
			docs := renderRelease(t, "a", set.args...)
			assertOtelDisabled(t, docs, set.readers)
			if name == "exporter" {
				pod := at(authDoc(docs, "Deployment", transactionPooler), "spec", "template", "spec")
				if containerNamed(pod, "exporter") == nil {
					t.Error("the exporter fixture rendered no transaction pooler exporter")
				}
			}
		})
	}
}

func TestChartOtelEnabledValueReachesEveryReader(t *testing.T) {
	t.Parallel()

	for name, set := range otelRenderSets() {
		docs := renderRelease(t, "a", append(slices.Clone(set.args), "--set", "config.OTEL_ENABLED=true")...)
		for _, c := range otelContainers(docs) {
			// auth-service has its own switch (authService.tracing.enabled), always rendered.
			if !c.reader(t) || c.name == "auth-service" {
				continue
			}
			if b := c.binding(); b.entries > 1 || !b.bound || b.value != "true" {
				t.Errorf("%s: %s container %s: %v with config.OTEL_ENABLED=true, want one binding to \"true\"", name, c.workload, c.name, b)
			}
		}
	}
}

func TestChartOtelEnabledExtraEnvWins(t *testing.T) {
	t.Parallel()

	entry := `{"name":"OTEL_ENABLED","value":"true"}`
	queryRole := `{"name":"QUERY_API_DATABASE_ROLE","value":"devhealth_query"}`
	queryFrom := []string{"--set-json", `queryApi.envFrom=[{"configMapRef":{"name":"a-dev-health-config"}}]`}
	cases := map[string]struct {
		container  string
		args       []string
		unresolved bool
	}{
		"go-api":   {"go-api", []string{"--set-json", "goApi.extraEnv=[" + entry + "]"}, false},
		"query":    {"query-api", []string{"--set-json", "queryApi.extraEnv=[" + queryRole + "," + entry + "]"}, false},
		"backfill": {"auth-backfill", []string{"--set-json", "authService.backfill.extraEnv=[" + entry + "]"}, false},

		"configMapKeyRef": {"query-api", []string{
			"--set-string", "config.OTEL_TEST_OVERRIDE=true",
			"--set-json", `queryApi.extraEnv=[` + queryRole + `,{"name":"OTEL_ENABLED","valueFrom":{"configMapKeyRef":{"name":"a-dev-health-config","key":"OTEL_TEST_OVERRIDE"}}}]`,
		}, false},
		"secretKeyRef": {"query-api", []string{
			"--set-string", "secrets.data.OTEL_TEST_OVERRIDE=true",
			"--set-json", `queryApi.extraEnv=[` + queryRole + `,{"name":"OTEL_ENABLED","valueFrom":{"secretKeyRef":{"name":"a-dev-health-secrets","key":"OTEL_TEST_OVERRIDE"}}}]`,
		}, false},
		"unresolved": {"query-api", []string{
			"--set-json", `queryApi.extraEnv=[` + queryRole + `,{"name":"OTEL_ENABLED","valueFrom":{"configMapKeyRef":{"name":"a-dev-health-config","key":"MISSING_OTEL_KEY"}}}]`,
		}, true},
	}
	backfill := []string{"--set", "authService.backfill.enabled=true", "--set", "authService.backfill.verb=users-backfill", "--set", "authService.backfill.runId=r1"}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			docs := renderRelease(t, "a", append(phaseArgs(4, backfill...), append(slices.Clone(queryFrom), tc.args...)...)...)
			for _, c := range otelContainers(docs) {
				if c.name != tc.container {
					continue
				}
				b := c.binding()
				if tc.unresolved {
					if b.entries != 1 || b.bound || b.value != nil || !strings.Contains(b.unresolved, "MISSING_OTEL_KEY") {
						t.Errorf("%v, want one unresolved reference to MISSING_OTEL_KEY", b)
					}
				} else if b.entries != 1 || !b.bound || b.value != "true" {
					t.Errorf("%v, want one explicit binding to \"true\"", b)
				}
				return
			}
			t.Errorf("no container %s rendered", tc.container)
		})
	}
}

// Only the exact name OTEL_ENABLED in extraEnv replaces the chart entry: the binary reads that exact name, so a
// variant spelling would leave the container with no binding. go-api refuses a variant at render (any case, like every
// rendered name); query-api and the backfill Job keep the chart entry beside the variant.
func TestChartOtelEnabledVariantSpellingNeverSuppressesTheChartEntry(t *testing.T) {
	t.Parallel()

	backfill := []string{"--set", "authService.backfill.enabled=true", "--set", "authService.backfill.verb=users-backfill", "--set", "authService.backfill.runId=r1"}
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
				if b := c.binding(); b.entries != 1 || !b.bound || b.value != "false" {
					t.Errorf("%s: extraEnv %q: %v, want one explicit binding to \"false\"", name, spelling, b)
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
		t.Run(variant, func(t *testing.T) {
			for name, set := range otelRenderSets() {
				t.Run(name, func(t *testing.T) {
					docs := renderRelease(t, "a", append(slices.Clone(set.args), extra...)...)
					assertOtelDisabled(t, docs, set.readers)
				})
			}
		})
	}
}

// The migrate Job envFroms the ConfigMap, then the hook Secret: a later source wins, so an OTEL_ENABLED in
// migrations.hook.secretData is the value the Job runs with, and the census must resolve it.
func TestChartOtelEnabledResolvesEveryEnvFromSource(t *testing.T) {
	t.Parallel()

	for _, field := range []string{"stringData", "data"} {
		t.Run(field, func(t *testing.T) {
			docs := renderRelease(t, "a", append(phaseArgs(4, otelIndexHookArgs...), "--set-string", "migrations.hook.secretData.OTEL_ENABLED=true")...)
			secret := authDoc(docs, "Secret", "a-dev-health-migrate-secrets")
			if value := at(secret, "stringData", "OTEL_ENABLED"); value != "true" {
				t.Fatalf("migration Secret stringData.OTEL_ENABLED = %v, want \"true\"", value)
			}
			if field == "data" {
				delete(secret["stringData"].(map[string]any), "OTEL_ENABLED")
				secret["data"] = map[string]any{"OTEL_ENABLED": base64.StdEncoding.EncodeToString([]byte("true"))}
			}
			for _, name := range append([]string{"migrate"}, otelIndexJobs...) {
				t.Run(name, func(t *testing.T) {
					job := "a-dev-health-" + name
					pod := at(authDoc(docs, "Job", job), "spec", "template", "spec")
					container, _ := containerNamed(pod, name).(map[string]any)
					if container == nil {
						t.Fatalf("Job %s has no container %s", job, name)
					}
					c := otelContainer{workload: "Job " + job, name: name, spec: container, docs: docs}
					if !c.reader(t) {
						t.Errorf("%s container %s is missing its dho reader image", c.workload, c.name)
					}
					if b := c.binding(); b.entries != 0 || !b.bound || b.value != "true" {
						t.Errorf("%s container %s: %v, want \"true\" from the later Secret source", c.workload, c.name, b)
					}
				})
			}
		})
	}
}

func TestOtelEnvFromPrefixMatchesEffectiveName(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct{ kind, ref, field string }{
		{"ConfigMap", "configMapRef", "data"},
		{"Secret", "secretRef", "stringData"},
	} {
		c := otelContainer{docs: []map[string]any{{
			"kind":     tc.kind,
			"metadata": map[string]any{"name": "fixture"},
			tc.field:   map[string]any{"ENABLED": "true", "OTEL_ENABLED": "false"},
		}}}
		source := map[string]any{"prefix": "OTEL_", tc.ref: map[string]any{"name": "fixture"}}
		if value, ok := c.sourceValue(source); !ok || value != "true" {
			t.Errorf("%s with prefix OTEL_: OTEL_ENABLED = %q (bound %v), want \"true\" from ENABLED", tc.kind, value, ok)
		}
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
		{exporterTestImage, false, true},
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
