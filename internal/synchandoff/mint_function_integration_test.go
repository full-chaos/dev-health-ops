//go:build integration

package synchandoff

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const mintFunctionCall = `SELECT public.mint_sync_manual_trigger($1, $2::uuid, $3::uuid, $4, $5, $6::timestamptz, $7,
	$8::timestamptz, $9::timestamptz, $10::text[], $11::text[], $12, $13)`

type mintCall struct {
	orgID, configID, jobID, occurrenceID string
	scheduledFor                         time.Time
	mode, triggeredBy, caller            string
	since, before                        *time.Time
	sourceIDs, datasetKeys               []string
}

// callMintFunction calls the definer function in tx, under a savepoint so a refusal leaves tx usable.
func callMintFunction(ctx context.Context, t *testing.T, tx pgx.Tx, call mintCall) (bool, error) {
	t.Helper()
	savepoint, err := tx.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var keys any
	if call.datasetKeys != nil {
		keys = call.datasetKeys
	}
	var written bool
	err = savepoint.QueryRow(ctx, mintFunctionCall, call.orgID, call.configID, call.jobID, call.occurrenceID,
		occurrenceIdentityVersion, call.scheduledFor, call.mode, call.since, call.before, call.sourceIDs, keys,
		call.triggeredBy, call.caller).Scan(&written)
	if err != nil {
		_ = savepoint.Rollback(ctx)
		return false, err
	}
	if err := savepoint.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return written, nil
}

func sqlStateOf(err error) (string, string) {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code, pgErr.Detail
	}
	return "", ""
}

func seedSource(ctx context.Context, t *testing.T, pool *pgxpool.Pool, id uuid.UUID, orgID, integrationID, metadata string, enabled bool) {
	t.Helper()
	if _, err := pool.Exec(ctx, `INSERT INTO integration_sources (id, org_id, integration_id, provider, source_type, external_id, name, full_name, metadata, is_enabled, discovered_at, last_seen_at)
VALUES ($1, $2, $3::uuid, 'github', 'repository', $4, $4, $4, $5::json, $6, now(), now())`,
		id, orgID, integrationID, "acme/"+id.String()[:8], metadata, enabled); err != nil {
		t.Fatal(err)
	}
}

// CHAOS-10161 differential: the definer function's scope rule (the one write path) and the Go guard
// checkSelectedSources (the early refusal Mint keeps) refuse exactly the same source ids, for every configuration state
// and every way an id is spelled, including the spellings Go's uuid.Parse accepts that are not a plain UUID. Both read
// the same configuration row, so the Go side runs on LoadConfig of that row.
func TestMintTriggerFunctionAgreesWithTheGoScopeGuard(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	pool, base := startHandoffDatabase(ctx, t, 4)
	tag := func(value string) string { return fmt.Sprintf(`{"planner_managed_sync_config_id": %q}`, value) }
	selected, untagged, otherConfig, disabledTagged, disabledUntagged, foreignOrg, upperTag :=
		uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	integrationID := *base.IntegrationID
	seedSource(ctx, t, pool, selected, base.OrgID, integrationID, tag(base.ID), true)
	seedSource(ctx, t, pool, untagged, base.OrgID, integrationID, `{}`, true)
	seedSource(ctx, t, pool, otherConfig, base.OrgID, integrationID, tag(uuid.NewString()), true)
	seedSource(ctx, t, pool, disabledTagged, base.OrgID, integrationID, tag(base.ID), false)
	seedSource(ctx, t, pool, disabledUntagged, base.OrgID, integrationID, `{}`, false)
	seedSource(ctx, t, pool, foreignOrg, "org-differential-other", integrationID, `{}`, true)
	seedSource(ctx, t, pool, upperTag, base.OrgID, integrationID, tag(strings.ToUpper(base.ID)), true)

	spellings := func(id uuid.UUID) []string {
		s := id.String()
		hex := strings.ReplaceAll(s, "-", "")
		moved := s[:7] + "-" + s[7:8] + s[9:]
		return []string{
			s, strings.ToUpper(s), "{" + s + "}", "x" + s + "y", "(" + s + ")", "urn:uuid:" + s, "URN:Uuid:" + s,
			hex, strings.ToUpper(hex), "é" + s, "{" + s + "é", s[:35], s + "-", moved, " " + s, s + " ", "urn:uuid " + s,
		}
	}
	lists := [][]string{nil, {}, {"not-a-uuid"}, {""}, {strings.Repeat("g", 32)}, {"urn:uuid:" + strings.Repeat("g", 36)}}
	for _, id := range []uuid.UUID{selected, untagged, otherConfig, disabledTagged, disabledUntagged, foreignOrg, upperTag, uuid.New()} {
		for _, spelling := range spellings(id) {
			lists = append(lists, []string{spelling})
		}
	}
	lists = append(lists,
		[]string{selected.String(), untagged.String(), otherConfig.String(), upperTag.String()},
		[]string{"{" + untagged.String() + "}", strings.ToUpper(otherConfig.String()), untagged.String()},
		[]string{strings.ReplaceAll(otherConfig.String(), "-", ""), "urn:uuid:" + untagged.String(), selected.String()},
	)
	variants := []struct{ name, statement string }{
		{"planner-managed parent", ""},
		{"pinned to a source", "UPDATE sync_configurations SET source_id = '" + selected.String() + "' WHERE id = $1::uuid"},
		{"not planner-managed", "UPDATE sync_configurations SET planner_managed = false WHERE id = $1::uuid"},
		{"PagerDuty", "UPDATE sync_configurations SET provider = 'PagerDuty' WHERE id = $1::uuid"},
		{"PAGERDUTY", "UPDATE sync_configurations SET provider = 'PAGERDUTY' WHERE id = $1::uuid"},
		{"pagerduty with a space", "UPDATE sync_configurations SET provider = 'pagerduty ' WHERE id = $1::uuid"},
		{"no integration", "UPDATE sync_configurations SET integration_id = NULL WHERE id = $1::uuid"},
	}
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	refused, accepted := 0, 0
	arm := 0
	for _, variant := range variants {
		for _, list := range lists {
			arm++
			name := fmt.Sprintf("%s, %q", variant.name, list)
			func() {
				tx, err := pool.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = tx.Rollback(ctx) }()
				if variant.statement != "" {
					if _, err := tx.Exec(ctx, variant.statement, base.ID); err != nil {
						t.Fatalf("%s: %v", name, err)
					}
				}
				config, err := LoadConfig(ctx, tx, base.ID)
				if err != nil || config == nil {
					t.Fatalf("%s: load the configuration: %v", name, err)
				}
				input := MintInput{Mode: "incremental", TriggeredBy: "manual", SourceIDs: list, Caller: "differential"}
				var goRefused []string
				var unselected UnselectedSourcesError
				if err := checkSelectedSources(ctx, tx, config, input); errors.As(err, &unselected) {
					goRefused = append([]string{}, unselected.SourceIDs...)
				} else if err != nil {
					t.Fatalf("%s: Go guard: %v", name, err)
				}
				jobID, _, err := ensureScheduledJob(ctx, tx, config, now)
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				scheduledFor := now.Add(time.Duration(arm) * time.Second)
				written, err := callMintFunction(ctx, t, tx, mintCall{
					orgID: config.OrgID, configID: config.ID, jobID: jobID, occurrenceID: OccurrenceIdentity(config.ID, scheduledFor),
					scheduledFor: scheduledFor, mode: input.Mode, triggeredBy: input.TriggeredBy, caller: input.Caller, sourceIDs: list,
				})
				var sqlRefused []string
				switch code, detail := sqlStateOf(err); {
				case err == nil && written:
				case code == "DHS01":
					if strings.Contains(detail, config.OrgID) {
						t.Errorf("%s: the refusal detail names the organization: %q", name, detail)
					}
					sqlRefused = strings.Split(detail, ", ")
				default:
					t.Fatalf("%s: function: written=%v err=%v", name, written, err)
				}
				sort.Strings(goRefused)
				if !reflect.DeepEqual(goRefused, sqlRefused) {
					t.Errorf("%s: Go refuses %v, the function refuses %v", name, goRefused, sqlRefused)
				}
				if goRefused != nil {
					refused++
				} else {
					accepted++
				}
			}()
		}
	}
	// Non-vacuity: a matrix in which neither side ever refuses, or ever accepts, agrees trivially.
	if refused < len(spellings(untagged)) || accepted < len(lists) {
		t.Fatalf("the matrix refused %d and accepted %d arms of %d: it does not exercise both outcomes", refused, accepted, arm)
	}
}

// CHAOS-10161 duplicate mint: the occurrence is written once per occurrence_id (the primary key, Mint's arbiter). A
// second call with the same identity writes neither row and returns false, and an occurrence that already exists
// without a trigger (a scheduled run with that identity) gets no trigger. Mint reports both as Existing.
func TestMintTriggerFunctionWritesOncePerOccurrence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	pool, config := startHandoffDatabase(ctx, t, 4)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	jobID, _, err := ensureScheduledJob(ctx, tx, config, now)
	if err != nil {
		t.Fatal(err)
	}
	count := func(occurrenceID string) (int, int) {
		t.Helper()
		var occurrences, triggers int
		if err := tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM scheduled_sync_occurrences WHERE occurrence_id = $1),
	(SELECT count(*) FROM sync_manual_triggers WHERE occurrence_id = $1)`, occurrenceID).Scan(&occurrences, &triggers); err != nil {
			t.Fatal(err)
		}
		return occurrences, triggers
	}
	call := mintCall{orgID: config.OrgID, configID: config.ID, jobID: jobID, scheduledFor: now, mode: "incremental",
		triggeredBy: "manual", caller: "duplicate_test"}
	call.occurrenceID = OccurrenceIdentity(config.ID, now)
	for attempt, want := range []bool{true, false} {
		written, err := callMintFunction(ctx, t, tx, call)
		if err != nil || written != want {
			t.Fatalf("call %d: written=%v err=%v, want written=%v", attempt+1, written, err, want)
		}
		if occurrences, triggers := count(call.occurrenceID); occurrences != 1 || triggers != 1 {
			t.Fatalf("call %d: %d occurrences and %d triggers, want 1 and 1", attempt+1, occurrences, triggers)
		}
	}
	scheduled := now.Add(time.Hour)
	scheduledID := OccurrenceIdentity(config.ID, scheduled)
	if _, err := tx.Exec(ctx, `INSERT INTO scheduled_sync_occurrences (occurrence_id, identity_version, org_id, sync_config_id, scheduled_job_id, scheduled_for)
VALUES ($1, $2, $3, $4::uuid, $5::uuid, $6)`, scheduledID, occurrenceIdentityVersion, config.OrgID, config.ID, jobID, scheduled); err != nil {
		t.Fatal(err)
	}
	call.occurrenceID, call.scheduledFor = scheduledID, scheduled
	if written, err := callMintFunction(ctx, t, tx, call); err != nil || written {
		t.Fatalf("a scheduled occurrence with the identity: written=%v err=%v, want false and no error", written, err)
	}
	if occurrences, triggers := count(scheduledID); occurrences != 1 || triggers != 0 {
		t.Fatalf("the scheduled occurrence has %d rows and %d triggers, want 1 and 0", occurrences, triggers)
	}
	for attempt := range 2 {
		trigger, err := Mint(ctx, tx, config, MintInput{Mode: "incremental", TriggeredBy: "manual", Caller: "duplicate_test"}, now.Add(2*time.Hour))
		if err != nil || trigger.Existing != (attempt == 1) {
			t.Fatalf("Mint %d: existing=%v err=%v", attempt+1, trigger.Existing, err)
		}
	}
}

// CHAOS-10161 forge: the function re-reads the configuration and its sync job by id AND organization, so a caller
// cannot write a trigger for another organization's configuration by naming its own organization, and cannot attach
// another configuration's job. Each forge is refused with DHS03 and writes nothing; so is Mint given a Config whose
// organization is not the row's. An empty or NULL caller is refused with DHS02.
func TestMintTriggerFunctionRefusesACrossOrganizationForge(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	pool, config := startHandoffDatabase(ctx, t, 4)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	var otherIntegration, otherConfigID, sameOrgConfigID string
	if err := pool.QueryRow(ctx, `INSERT INTO integrations (id, org_id, provider, name, config, is_active, created_at, updated_at)
VALUES (gen_random_uuid(), 'org-forge-other', 'github', 'other', '{}', true, $1, $1) RETURNING id::text`, now).Scan(&otherIntegration); err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct {
		org, integration string
		into             *string
	}{{"org-forge-other", otherIntegration, &otherConfigID}, {config.OrgID, *config.IntegrationID, &sameOrgConfigID}} {
		if err := pool.QueryRow(ctx, `INSERT INTO sync_configurations (id, org_id, name, provider, integration_id, sync_targets, sync_options, is_active,
	planner_managed, created_at, updated_at)
VALUES (gen_random_uuid(), $1, 'forge', 'github', $2::uuid, '[]', '{}', true, true, $3, $3) RETURNING id::text`, row.org, row.integration, now).Scan(row.into); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	jobFor := func(id string) string {
		t.Helper()
		loaded, err := LoadConfig(ctx, tx, id)
		if err != nil || loaded == nil {
			t.Fatalf("load %s: %v", id, err)
		}
		job, _, err := ensureScheduledJob(ctx, tx, loaded, now)
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	ownJob, otherJob, sameOrgJob := jobFor(config.ID), jobFor(otherConfigID), jobFor(sameOrgConfigID)
	for index, forge := range []struct {
		name                 string
		org, configID, jobID string
		caller               string
		wantCode             string
	}{
		{name: "own organization, another organization's configuration and job", org: config.OrgID, configID: otherConfigID, jobID: otherJob, caller: "forge", wantCode: "DHS03"},
		{name: "another organization's configuration, own job", org: "org-forge-other", configID: otherConfigID, jobID: ownJob, caller: "forge", wantCode: "DHS03"},
		{name: "own configuration, another configuration's job", org: config.OrgID, configID: config.ID, jobID: sameOrgJob, caller: "forge", wantCode: "DHS03"},
		{name: "own configuration, another organization named", org: "org-forge-other", configID: config.ID, jobID: ownJob, caller: "forge", wantCode: "DHS03"},
		{name: "empty caller", org: config.OrgID, configID: config.ID, jobID: ownJob, caller: "", wantCode: "DHS02"},
	} {
		scheduledFor := now.Add(time.Duration(index) * time.Minute)
		occurrenceID := OccurrenceIdentity(forge.configID, scheduledFor)
		written, err := callMintFunction(ctx, t, tx, mintCall{orgID: forge.org, configID: forge.configID, jobID: forge.jobID,
			occurrenceID: occurrenceID, scheduledFor: scheduledFor, mode: "incremental", triggeredBy: "manual", caller: forge.caller})
		if code, _ := sqlStateOf(err); code != forge.wantCode || written {
			t.Errorf("%s: written=%v err=%v, want SQLSTATE %s", forge.name, written, err, forge.wantCode)
		}
		var rows int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM scheduled_sync_occurrences WHERE occurrence_id = $1`, occurrenceID).Scan(&rows); err != nil || rows != 0 {
			t.Errorf("%s: %d occurrence rows written (err %v)", forge.name, rows, err)
		}
	}
	var nullCaller *string
	savepoint, err := tx.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var written bool
	err = savepoint.QueryRow(ctx, mintFunctionCall, config.OrgID, config.ID, ownJob, OccurrenceIdentity(config.ID, now.Add(time.Hour)),
		occurrenceIdentityVersion, now.Add(time.Hour), "incremental", nil, nil, nil, nil, "manual", nullCaller).Scan(&written)
	_ = savepoint.Rollback(ctx)
	if code, _ := sqlStateOf(err); code != "DHS02" {
		t.Errorf("NULL caller: err %v, want SQLSTATE DHS02", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	forged, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = forged.Rollback(ctx) }()
	other, err := LoadConfig(ctx, forged, otherConfigID)
	if err != nil || other == nil {
		t.Fatal(err)
	}
	other.OrgID = config.OrgID
	if _, err := Mint(ctx, forged, other, MintInput{Mode: "incremental", TriggeredBy: "manual", Caller: "forge"}, now); err == nil {
		t.Fatal("Mint wrote a trigger for another organization's configuration under the caller's organization")
	}
	_ = forged.Rollback(ctx)
	var leftover int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM sync_manual_triggers`).Scan(&leftover); err != nil || leftover != 0 {
		t.Fatalf("forges left %d trigger rows (err %v)", leftover, err)
	}
}
