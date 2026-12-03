package providersync

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
)

type appendFailConn struct {
	driver.Conn
	batch *appendFailBatch
}

func (c *appendFailConn) PrepareBatch(context.Context, string, ...driver.PrepareBatchOption) (driver.Batch, error) {
	c.batch = &appendFailBatch{}
	return c.batch, nil
}

type appendFailBatch struct {
	driver.Batch
	aborted bool
	sent    bool
}

func (b *appendFailBatch) Append(...any) error         { return errors.New("injected append failure") }
func (b *appendFailBatch) Abort() error                { b.aborted = true; return nil }
func (b *appendFailBatch) IsSent() bool                { return b.sent }
func (b *appendFailBatch) Send() error                 { b.sent = true; return nil }
func (b *appendFailBatch) Columns() []column.Interface { return nil }

func TestTeamRepoOwnershipWritersAbortBatchOnAppendError(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	repoID := uuid.New()
	for name, run := range map[string]func(conn *appendFailConn) error{
		"retract": func(conn *appendFailConn) error {
			_, err := retractTeamRepoOwnershipRows(ctx, conn, "org-1", now, []teamRepoOwnershipActiveRow{{
				Provider: "github", TeamID: "team-1", RepoID: repoID, RepoFullName: "o/r", ValidFrom: now.Add(-time.Hour),
			}})
			return err
		},
		"write": func(conn *appendFailConn) error {
			_, _, err := writeTeamRepoOwnershipRows(ctx, conn, "org-1", now,
				[]DerivedTeamRepoOwnershipRow{{TeamID: "team-1", RepoID: repoID.String()}},
				map[uuid.UUID]teamRepoOwnershipRepoInfo{repoID: {FullName: "o/r", Provider: "github"}})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			conn := &appendFailConn{}
			if err := run(conn); err == nil {
				t.Fatal("want the append error returned")
			}
			if conn.batch == nil || !conn.batch.aborted {
				t.Fatalf("%s: batch was not aborted after an Append error", name)
			}
		})
	}
}
