//go:build integration

package repouser

import (
	"context"
	"encoding/base64"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"

	clickhousestore "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

// The ClickHouse flags of pullRequestsQuery and the Go classifier must agree
// on every body of the corpus.
func TestPullRequestsQueryRevertFlagsMatchGoClassifier(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	instance, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer instance.Close(context.Background())
	conn, err := clickhousestore.Open(ctx, clickhousestore.DefaultConfig(instance.URI))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	chschema.CreateTables(ctx, t, conn, "git_pull_requests")

	const org = "00000000-0000-4000-8000-0000000000a0"
	repo := uuid.MustParse("00000000-0000-4000-8000-0000000000a1")
	for i, c := range revertBodyCorpus {
		encoded := base64.StdEncoding.EncodeToString([]byte(c.body))
		if err := conn.Exec(ctx, `INSERT INTO git_pull_requests (repo_id, number, created_at, merged_at, body, org_id, last_synced) VALUES
(toUUID('`+repo.String()+`'), `+strconv.Itoa(corpusNumber(i, c))+`, toDateTime64('2026-08-24 09:00:00', 3, 'UTC'), toDateTime64('2026-08-24 12:00:00', 3, 'UTC'), base64Decode('`+encoded+`'), '`+org+`', toDateTime64('2026-08-24 13:00:00', 3, 'UTC'))`); err != nil {
			t.Fatal(err)
		}
	}
	// A NULL body is no text.
	nullNumber := 1000
	if err := conn.Exec(ctx, `INSERT INTO git_pull_requests (repo_id, number, created_at, merged_at, body, org_id, last_synced) VALUES
(toUUID('`+repo.String()+`'), `+strconv.Itoa(nullNumber)+`, toDateTime64('2026-08-24 09:00:00', 3, 'UTC'), toDateTime64('2026-08-24 12:00:00', 3, 'UTC'), NULL, '`+org+`', toDateTime64('2026-08-24 13:00:00', 3, 'UTC'))`); err != nil {
		t.Fatal(err)
	}

	loader, err := NewClickHouseLoader(conn)
	if err != nil {
		t.Fatal(err)
	}
	dayX := time.Date(2026, 8, 24, 0, 0, 0, 0, time.UTC)
	rows, err := loader.loadPullRequests(ctx, org, []uuid.UUID{repo}, dayX, dayX.Add(24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	byNumber := map[int]PullRequestRow{}
	for _, row := range rows {
		byNumber[row.Number] = row
	}
	for i, c := range revertBodyCorpus {
		row, ok := byNumber[corpusNumber(i, c)]
		if !ok {
			t.Fatalf("%s: pull request %d not loaded", c.name, corpusNumber(i, c))
		}
		goText, goReverts := ClassifyBody(c.body, corpusNumber(i, c))
		if row.HasText != goText || row.RevertsPR != goReverts {
			t.Errorf("%s: ClickHouse flags = %v, %v; Go = %v, %v", c.name, row.HasText, row.RevertsPR, goText, goReverts)
		}
	}
	if row, ok := byNumber[nullNumber]; !ok || row.HasText || row.RevertsPR {
		t.Errorf("NULL body: loaded=%v flags = %v, %v; want loaded with no flags", ok, row.HasText, row.RevertsPR)
	}
}
