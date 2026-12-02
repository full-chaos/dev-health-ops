//go:build integration

package admin

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/chmigrate"
	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// The organization spend summary serves only the calls made with the
// organization's own credentials. A platform call (its model, tokens, run and
// failure classes) and a row written before credential_source existed are never
// served.
func TestSpendServesOnlyOrganizationCredentialRows(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		_ = instance.Close(closeCtx)
	})
	conn, err := clickhousestore.Open(ctx, clickhousestore.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	exec := func(statement string) {
		t.Helper()
		if err := conn.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	exec(`CREATE TABLE llm_token_usage (
    org_id String, run_id String DEFAULT '', provider LowCardinality(String), model String, source LowCardinality(String),
    use_case LowCardinality(String) DEFAULT 'legacy', input_tokens UInt64, output_tokens UInt64, calls UInt64, computed_at DateTime
) ENGINE = MergeTree PARTITION BY toYYYYMM(computed_at) ORDER BY (org_id, provider, model, source, computed_at)`)
	chschema.CreateTables(ctx, t, conn, "work_unit_investments")
	const legacyRow = `INSERT INTO llm_token_usage (org_id, run_id, provider, model, source, input_tokens, output_tokens, calls, computed_at)
VALUES ('org-1', 'run-before-column', 'openai', 'jev-1.13.0', 'investment_materialize', 5, 5, 5, now())`
	exec(legacyRow)
	body, err := os.ReadFile("../../chmigrate/archive/sql/139_llm_token_usage_credential_source.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range chmigrate.SplitStatements(string(body)) {
		exec(statement)
	}
	rows := []struct{ org, run, model, source, credential string }{
		{"org-1", "run-platform", "jev-1.13.0", "investment_materialize", "platform"},
		{"org-1", "", "jev-1.13.0", "investment_mix_explain", "platform"},
		{"org-1", "run-org", "claude-haiku-5-5", "investment_materialize", "org"},
		{"org-1", "", "claude-haiku-5-5", "work_unit_explain", "org"},
		{"org-2", "run-other-org", "claude-haiku-5-5", "investment_materialize", "org"},
	}
	for _, row := range rows {
		exec(`INSERT INTO llm_token_usage (org_id, run_id, provider, model, source, input_tokens, output_tokens, calls, computed_at, credential_source)
VALUES ('` + row.org + `', '` + row.run + `', 'x', '` + row.model + `', '` + row.source + `', 1, 1, 1, now(), '` + row.credential + `')`)
	}
	exec(`INSERT INTO work_unit_investments (org_id, work_unit_id, categorization_run_id, categorization_status, categorization_errors_json, computed_at)
VALUES ('org-1', 'wu-platform', 'run-platform', 'invalid_llm_output', '[]', now()), ('org-1', 'wu-org', 'run-org', 'repaired', '[]', now())`)

	summary, err := clickhouseSpend{conn: conn}.readSpend(ctx, "org-1", 20, time.Now().Add(-24*time.Hour).UTC())
	if err != nil {
		t.Fatal(err)
	}
	if len(summary.runs) != 1 || summary.runs[0].runID != "run-org" || summary.runs[0].model != "claude-haiku-5-5" {
		t.Fatalf("runs = %+v, want only run-org", summary.runs)
	}
	if got := summary.runs[0].failures; got == nil || got.Len() != 1 {
		t.Fatalf("failures of run-org = %v, want its own single class", got)
	}
	if len(summary.unattributed) != 1 || summary.unattributed[0].model != "claude-haiku-5-5" || summary.unattributed[0].source != "work_unit_explain" {
		t.Fatalf("unattributed = %+v, want only the org-credential explain row", summary.unattributed)
	}
}

// The spend summary serves the failure class stored per unit as
// llm_failure_class:<class>, once per unit and class, beside a failures_by_class
// that stays the status-derived count.
func TestSpendServesStoredLLMFailureClass(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		_ = instance.Close(closeCtx)
	})
	conn, err := clickhousestore.Open(ctx, clickhousestore.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	exec := func(statement string) {
		t.Helper()
		if err := conn.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	exec(`CREATE TABLE llm_token_usage (
    org_id String, run_id String DEFAULT '', provider LowCardinality(String), model String, source LowCardinality(String),
    use_case LowCardinality(String) DEFAULT 'legacy', input_tokens UInt64, output_tokens UInt64, calls UInt64, computed_at DateTime,
    credential_source LowCardinality(String) DEFAULT 'platform'
) ENGINE = MergeTree PARTITION BY toYYYYMM(computed_at) ORDER BY (org_id, provider, model, source, computed_at)`)
	chschema.CreateTables(ctx, t, conn, "work_unit_investments")
	for _, run := range []string{"run-failed", "run-plain"} {
		exec(`INSERT INTO llm_token_usage (org_id, run_id, provider, model, source, input_tokens, output_tokens, calls, computed_at, credential_source)
VALUES ('org-1', '` + run + `', 'x', 'm', 'investment_materialize', 1, 1, 1, now(), 'org')`)
	}
	exec(`INSERT INTO work_unit_investments (org_id, work_unit_id, categorization_run_id, categorization_status, categorization_errors_json, computed_at) VALUES
('org-1', 'wu-1', 'run-failed', 'llm_task_failed', '["llm_task_failed","llm_failure_class:rate_limit"]', now()),
('org-1', 'wu-2', 'run-failed', 'llm_task_failed', '["llm_task_failed","llm_failure_class:rate_limit","llm_failure_class:rate_limit"]', now()),
('org-1', 'wu-3', 'run-failed', 'llm_task_failed', '["llm_task_failed","llm_failure_class:auth"]', now()),
('org-1', 'wu-4', 'run-failed', 'llm_task_failed', '["llm_task_failed"]', now()),
('org-1', 'wu-5', 'run-failed', 'ok', '[]', now()),
('org-1', 'wu-6', 'run-plain', 'repaired', '[]', now())`)

	summary, err := clickhouseSpend{conn: conn}.readSpend(ctx, "org-1", 20, time.Now().Add(-24*time.Hour).UTC())
	if err != nil {
		t.Fatal(err)
	}
	items := map[string]string{}
	for _, run := range summary.runs {
		body, err := pyjson.Marshal(spendRunItem(run))
		if err != nil {
			t.Fatal(err)
		}
		items[run.runID] = string(body)
	}
	if len(items) != 2 {
		t.Fatalf("runs = %v, want run-failed and run-plain", items)
	}
	failed := items["run-failed"]
	if !strings.Contains(failed, `"failures_by_class":{"llm_task_failed":4}`) {
		t.Errorf("failures_by_class changed: %s", failed)
	}
	var decoded struct {
		Classes map[string]int `json:"llm_failure_classes"`
	}
	if err := json.Unmarshal([]byte(failed), &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.Classes) != 2 || decoded.Classes["rate_limit"] != 2 || decoded.Classes["auth"] != 1 {
		t.Errorf("llm_failure_classes = %v, want rate_limit 2 and auth 1 in %s", decoded.Classes, failed)
	}
	if plain := items["run-plain"]; !strings.Contains(plain, `"failures_by_class":{"repaired":1},"llm_failure_classes":{}`) {
		t.Errorf("run without a stored class: %s", plain)
	}
}
