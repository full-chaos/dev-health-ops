//go:build integration

package synchandoff

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

// TestMintRefusesAnEnabledSourceTheConfigurationDoesNotSelect: Mint is the only
// writer of sync_manual_triggers, so its scope guard covers every trigger
// path. A list naming an enabled source the planner-managed configuration does
// not select is refused before anything is written, however the id is spelled;
// selected, disabled and unknown ids and a nil list pass; a configuration
// pinned to one source, a non-planner-managed one and PagerDuty are not checked.
func TestMintRefusesAnEnabledSourceTheConfigurationDoesNotSelect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	pool, config := startHandoffDatabase(ctx, t, 4)
	counted := processRefusalMetrics.value(refusalUnselectedSource)
	now := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
	selected, untagged, otherConfig, disabled := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	tag := func(configID string) string { return fmt.Sprintf(`{"planner_managed_sync_config_id": %q}`, configID) }
	for _, source := range []struct {
		id       uuid.UUID
		metadata string
		enabled  bool
	}{
		{selected, tag(config.ID), true},
		{untagged, `{}`, true},
		{otherConfig, tag(uuid.NewString()), true},
		{disabled, tag(config.ID), false},
	} {
		if _, err := pool.Exec(ctx, `INSERT INTO integration_sources (id, org_id, integration_id, provider, source_type, external_id, name, full_name, metadata, is_enabled, discovered_at, last_seen_at)
VALUES ($1, $2, $3::uuid, 'github', 'repository', $4, $4, $4, $5::json, $6, now(), now())`,
			source.id, config.OrgID, *config.IntegrationID, "acme/"+source.id.String()[:8], source.metadata, source.enabled); err != nil {
			t.Fatal(err)
		}
	}
	// setup is the configuration row's state for this mint (rolled back with it): the database function re-reads the
	// configuration, so a variant lives in the row, not only in the Config passed to Mint.
	mint := func(c Config, ids []string, offset int, setup ...string) (Trigger, error) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		for _, statement := range setup {
			if _, err := tx.Exec(ctx, statement, c.ID); err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
		}
		since, before := now.AddDate(0, 0, -2), now.AddDate(0, 0, -1)
		trigger, err := Mint(ctx, tx, &c, MintInput{Mode: "backfill", Since: &since, Before: &before, SourceIDs: ids, TriggeredBy: "backfill", Caller: "guard_test"},
			now.Add(time.Duration(offset)*time.Second))
		if err == nil {
			var written int
			if scanErr := tx.QueryRow(ctx, `SELECT count(*) FROM sync_manual_triggers WHERE occurrence_id = $1`, trigger.OccurrenceID).Scan(&written); scanErr != nil || written != 1 {
				t.Fatalf("an accepted mint wrote %d trigger rows (err %v)", written, scanErr)
			}
		}
		return trigger, err
	}

	for index, ids := range map[string][]string{
		"untagged":              {selected.String(), untagged.String()},
		"tagged for another":    {otherConfig.String()},
		"untagged, upper-case":  {strings.ToUpper(untagged.String())},
		"untagged, with braces": {"{" + untagged.String() + "}"},
	} {
		_, err := mint(*config, ids, len(index))
		var unselected UnselectedSourcesError
		if !errors.As(err, &unselected) || unselected.ConfigID != config.ID || len(unselected.SourceIDs) != 1 {
			t.Errorf("%s: err %v, want an UnselectedSourcesError naming one source", index, err)
		}
	}
	warned := strings.Count(logs.String(), `"msg":"sync_trigger.refused_unselected_source"`)
	if warned != 4 || !strings.Contains(logs.String(), `"caller":"guard_test"`) || !strings.Contains(logs.String(), `"refused_source_count":1`) ||
		!strings.Contains(logs.String(), `"sync_config_id":"`+config.ID+`"`) || !strings.Contains(logs.String(), `"level":"WARN"`) {
		t.Fatalf("refusal log lines = %d, want 4 WARN lines naming the configuration, the caller and the count:\n%s", warned, logs.String())
	}
	if got := processRefusalMetrics.value(refusalUnselectedSource) - counted; got != 4 {
		t.Fatalf("unselected_source refusals counted %d, want 4", got)
	}
	var refusedWrites int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM sync_manual_triggers`).Scan(&refusedWrites); err != nil || refusedWrites != 0 {
		t.Fatalf("refused mints left %d trigger rows (err %v)", refusedWrites, err)
	}

	pinned := *config
	pinnedSource := selected.String()
	pinned.SourceID = &pinnedSource
	notManaged := *config
	notManaged.PlannerManaged = false
	pagerDuty := *config
	pagerDuty.Provider = "PagerDuty"
	for offset, c := range []struct {
		name   string
		config Config
		ids    []string
		setup  string
	}{
		{"selected", *config, []string{selected.String()}, ""},
		{"disabled and unknown", *config, []string{disabled.String(), uuid.NewString(), "not-a-uuid"}, ""},
		{"nil list", *config, nil, ""},
		{"empty list", *config, []string{}, ""},
		{"pinned configuration", pinned, []string{untagged.String()},
			"UPDATE sync_configurations SET source_id = '" + selected.String() + "' WHERE id = $1::uuid"},
		{"not planner-managed", notManaged, []string{untagged.String()}, "UPDATE sync_configurations SET planner_managed = false WHERE id = $1::uuid"},
		{"PagerDuty", pagerDuty, []string{untagged.String()}, "UPDATE sync_configurations SET provider = 'PagerDuty' WHERE id = $1::uuid"},
	} {
		var setup []string
		if c.setup != "" {
			setup = append(setup, c.setup)
		}
		if _, err := mint(c.config, c.ids, 100+offset, setup...); err != nil {
			t.Errorf("%s: err %v, want the trigger written", c.name, err)
		}
	}
}
