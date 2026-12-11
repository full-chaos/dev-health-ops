package workerservice

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
)

func TestDeploymentSuppliesQueueConcurrencyAndObservableBudget(t *testing.T) {
	t.Parallel()
	budgets := selectedQueueBudgets(
		[]string{"heartbeat", "webhooks"},
		[]string{"coverage", "heartbeat", "webhooks"},
		map[string]int{"coverage": 99, "heartbeat": 7, "webhooks": 13},
	)
	want := []jobruntime.QueueBudget{
		{Queue: "heartbeat", MaxWorkers: 7},
		{Queue: "webhooks", MaxWorkers: 13},
	}
	if !slices.Equal(budgets, want) {
		t.Fatalf("selected queue budgets = %#v, want %#v", budgets, want)
	}
	if got := formatQueueBudgets(budgets); got != "heartbeat=7,webhooks=13" {
		t.Fatalf("formatted queue budgets = %q", got)
	}
}

// TestProviderRouteSwitchesReadyFollowsQueueTopology proves
// providerRouteSwitchesReady's CHAOS-4054 contract: capability is always on
// in the binary, so the only remaining topology question is whether this
// process selected the provider-unit queue at all.
//
//   - queue not selected: the check always passes, regardless of the
//     work-item runtime config or whether the provider-sync runtime was ever
//     constructed.
//   - queue selected: the check passes only if the work-item runtime config
//     is valid AND the provider-sync runtime was constructed. "Valid" has no
//     absent case any more: capability is always on, so a process that serves
//     the provider-unit queue must be able to serve the work-item family, and
//     unreadable or unset artifacts fail readiness rather than deferring the
//     problem to the first claim.
//
// Every one of the ~40 deleted WORKER_*_ENABLED switches used to gate one
// route's slice of this same check (github/repo-metadata "on" and
// launchdarkly "on" reached the identical branch); since capability is now
// unconditional, none of them distinguish any behavior here, so this test
// asserts the contract directly instead of repeating it once per deleted
// switch.
func TestProviderRouteSwitchesReadyFollowsQueueTopology(t *testing.T) {
	t.Setenv("STATUS_MAPPING_PATH", "")

	// Queue not selected: always ready, even with an invalid work-item
	// runtime config and no constructed runtime.
	invalidWorkItems := config.Config{
		WorkerGithubWorkItemsStatusMappingPath: "/does/not/exist.yaml",
	}
	if err := providerRouteSwitchesReady(invalidWorkItems, new(bool))(context.Background()); err != nil {
		t.Fatalf("queue not selected: error = %v, want nil", err)
	}

	// Queue selected, runtime never constructed: refused.
	notConstructed := config.Config{Queues: []string{providerUnitQueue}}
	if err := providerRouteSwitchesReady(notConstructed, new(bool))(context.Background()); err == nil {
		t.Fatal("queue selected without a constructed runtime: want error")
	}

	// Queue selected, runtime constructed, no work-item artifacts at all:
	// refused. There is no route switch left that could mean "this deployment
	// opted out of work-items", so unset artifacts are a serving-plane fault
	// an operator must see at startup, not a per-claim surprise.
	constructed := true
	unconfigured := config.Config{Queues: []string{providerUnitQueue}}
	if err := providerRouteSwitchesReady(unconfigured, &constructed)(context.Background()); err == nil {
		t.Fatal("queue selected with no work-item runtime artifacts: want error")
	}

	// Queue selected, runtime constructed, but the work-item runtime config
	// is present and invalid: refused.
	invalidWorkItems.Queues = []string{providerUnitQueue}
	if err := providerRouteSwitchesReady(invalidWorkItems, &constructed)(context.Background()); err == nil {
		t.Fatal("queue selected with an invalid work-item runtime config: want error")
	}

	// Queue selected, runtime constructed, valid work-item runtime config:
	// ready.
	valid := validGitHubWorkItemsRuntimeConfig(t)
	valid.Queues = []string{providerUnitQueue}
	if err := providerRouteSwitchesReady(valid, &constructed)(context.Background()); err != nil {
		t.Fatalf("queue selected with a valid work-item runtime config: error = %v, want nil", err)
	}
}

func TestGitHubWorkItemsRouteReadinessUsesTheProductionRuntimeConfig(t *testing.T) {
	t.Setenv("STATUS_MAPPING_PATH", "")
	valid := validGitHubWorkItemsRuntimeConfig(t)
	for _, test := range []struct {
		name    string
		config  config.Config
		runtime bool
		wantErr bool
	}{
		{name: "complete", config: valid, runtime: true},
		{name: "missing runtime", config: valid, wantErr: true},
		{
			name:    "missing explicit status mapping path",
			config:  config.Config{},
			wantErr: true,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			test.config.Queues = []string{providerUnitQueue}
			err := providerRouteSwitchesReady(test.config, &test.runtime)(context.Background())
			if (err != nil) != test.wantErr {
				t.Fatalf("error=%v wantErr=%v", err, test.wantErr)
			}
		})
	}

	t.Setenv("STATUS_MAPPING_PATH", " ")
	valid.Queues = []string{providerUnitQueue}
	if err := providerRouteSwitchesReady(valid, new(bool))(context.Background()); !errors.Is(err, errWorkerDependencyUnavailable) {
		t.Fatalf("ambient status mapping error=%v want worker dependency unavailable", err)
	}
}

func TestGitHubProjectsV2StartupReadinessWarnsOnlyForOrphanedEnvironment(t *testing.T) {
	t.Setenv("GITHUB_PROJECTS_V2", "")
	database := &fakeWorkerDatabase{}
	var output bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&output, nil))
	check := githubProjectsV2StartupReadiness(database, logger)
	if err := check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if database.projectsV2Queries != 0 || output.Len() != 0 {
		t.Fatalf("empty environment queried=%d log=%q", database.projectsV2Queries, output.String())
	}

	const legacyValue = "acme:3,should-never-be-logged:12"
	t.Setenv("GITHUB_PROJECTS_V2", legacyValue)
	if err := check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if database.projectsV2Queries != 1 || !strings.Contains(output.String(), "GITHUB_PROJECTS_V2") ||
		strings.Contains(output.String(), legacyValue) {
		t.Fatalf("env-only warning queries=%d log=%q", database.projectsV2Queries, output.String())
	}
	// Health probes may rerun, but startup warning volume must stay one per
	// process configuration rather than log-spamming readiness polling.
	if err := check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if count := strings.Count(output.String(), "GITHUB_PROJECTS_V2"); count != 2 {
		// One occurrence is in the message and one in the structured field.
		t.Fatalf("warning count=%d log=%q", count, output.String())
	}

	durable := &fakeWorkerDatabase{projectsV2Configured: true}
	var durableOutput bytes.Buffer
	if err := githubProjectsV2StartupReadiness(
		durable, slog.New(slog.NewTextHandler(&durableOutput, nil)),
	)(context.Background()); err != nil {
		t.Fatal(err)
	}
	if durable.projectsV2Queries != 1 || durableOutput.Len() != 0 {
		t.Fatalf("durable config queried=%d log=%q", durable.projectsV2Queries, durableOutput.String())
	}

	unavailable := &fakeWorkerDatabase{domainErr: errors.New("domain unavailable")}
	if err := githubProjectsV2StartupReadiness(unavailable, logger)(context.Background()); !errors.Is(err, errWorkerDependencyUnavailable) || unavailable.projectsV2Queries != 0 {
		t.Fatalf("domain failure error=%v queries=%d", err, unavailable.projectsV2Queries)
	}
}

// fakeMetricsFragment is a minimal health.MetricsSource stand-in --
// TestComposeWorkerFamilyMergesDistinctMetricsSourcesButRejectsADuplicateName
// only needs identity/distinctness, never real Prometheus output.
type fakeMetricsFragment struct{ name string }

func (f fakeMetricsFragment) WritePrometheus(io.Writer) error { return nil }

// TestComposeWorkerFamilyMergesDistinctMetricsSourcesButRejectsADuplicateName
// pins CHAOS-4586's generalization of workerFamily.metricsSource from a
// single value to a name-keyed map: two families each owning a DIFFERENT
// named fragment (provider_sync's "provider_foundation", the sync
// coordinator's "sync_coordinator") must compose into one family carrying
// BOTH, not fail closed the way a single non-nil-vs-non-nil check once did
// -- that was the actual defect this ticket's own RISK-NOTES describe
// hitting first. Two families claiming the SAME name must still fail
// closed: that is the real collision the original guard existed to catch
// (silently dropping one fragment at registration).
func TestComposeWorkerFamilyMergesDistinctMetricsSourcesButRejectsADuplicateName(t *testing.T) {
	providerFamily := workerFamily{
		metricsSource: map[string]health.MetricsSource{"provider_foundation": fakeMetricsFragment{"provider"}},
	}
	syncCoordinatorFamily := workerFamily{
		metricsSource: map[string]health.MetricsSource{"sync_coordinator": fakeMetricsFragment{"sync"}},
	}
	combined, err := composeWorkerFamily(providerFamily, syncCoordinatorFamily)
	if err != nil {
		t.Fatalf("composeWorkerFamily with two DISTINCTLY named fragments: %v, want nil (CHAOS-4586: this must compose, not fail closed)", err)
	}
	if len(combined.metricsSource) != 2 {
		t.Fatalf("combined.metricsSource has %d entries, want 2: %#v", len(combined.metricsSource), combined.metricsSource)
	}
	if _, ok := combined.metricsSource["provider_foundation"]; !ok {
		t.Fatal("combined.metricsSource is missing provider_foundation")
	}
	if _, ok := combined.metricsSource["sync_coordinator"]; !ok {
		t.Fatal("combined.metricsSource is missing sync_coordinator")
	}

	duplicateFamily := workerFamily{
		metricsSource: map[string]health.MetricsSource{"provider_foundation": fakeMetricsFragment{"a-second-provider-fragment"}},
	}
	if _, err := composeWorkerFamily(combined, duplicateFamily); err == nil {
		t.Fatal("composeWorkerFamily with a DUPLICATE fragment name = nil error, want an error -- two families silently sharing one registry slot would drop one fragment at registration")
	}
}
