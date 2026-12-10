package authschema

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestSchemaOwnerPinRefusalRemedy(t *testing.T) {
	const prefix = `auth schema owner pin: schema "auth" holds objects not owned by "pinned_owner"`
	const ownerMove = "run auth-migrate owner-move with the superuser login"
	const pushEnv = "AUTH_PUSH_LIFECYCLE_WRITER_ROLE"
	const repoEnv = "AUTH_REPO_IDENTITY_WRITER_ROLE"
	for _, tc := range []struct {
		name       string
		pushWriter string
		rows       []ownerPinCount
		objects    string
		remedy     string
	}{
		{
			name:    "push_only",
			rows:    []ownerPinCount{{kind: "function", total: "1", push: "1", repo: "0"}},
			objects: "1 function",
			remedy:  "set " + pushEnv + " to the role that owns its append function",
		},
		{
			name:    "repo_only",
			rows:    []ownerPinCount{{kind: "function", total: "1", push: "0", repo: "1"}},
			objects: "1 function",
			remedy:  "set " + repoEnv + " to the role that owns its append function",
		},
		{
			name:    "both",
			rows:    []ownerPinCount{{kind: "function", total: "2", push: "1", repo: "1"}},
			objects: "2 function",
			remedy:  "set " + pushEnv + " and " + repoEnv + " to the roles that own their respective append functions",
		},
		{
			name: "mixed",
			rows: []ownerPinCount{
				{kind: "function", total: "1", push: "1", repo: "0"},
				{kind: "table", total: "1", push: "0", repo: "0"},
			},
			objects: "1 function, 1 table",
			remedy:  ownerMove,
		},
		{
			name:       "configured_writer_mismatch",
			pushWriter: "configured_writer",
			rows:       []ownerPinCount{{kind: "function", total: "1", push: "1", repo: "0"}},
			objects:    "1 function",
			remedy:     ownerMove,
		},
		{
			name:    "mixed_functions",
			rows:    []ownerPinCount{{kind: "function", total: "2", push: "1", repo: "0"}},
			objects: "2 function",
			remedy:  ownerMove,
		},
		{
			name:       "both_one_writer_configured",
			pushWriter: "configured_writer",
			rows:       []ownerPinCount{{kind: "function", total: "2", push: "1", repo: "1"}},
			objects:    "2 function",
			remedy:     ownerMove,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			conn := ownerPinTestConn(t, ctx, tc.rows)
			defer conn.Close(ctx)
			err := verifySchemaOwnerPin(ctx, conn, Options{
				Schema:                  "auth",
				SchemaOwnerRole:         "pinned_owner",
				PushLifecycleWriterRole: tc.pushWriter,
			})
			if !errors.Is(err, ErrSchemaOwnerPin) {
				t.Fatalf("error = %v, want ErrSchemaOwnerPin", err)
			}
			if want := prefix + " (" + tc.objects + "); " + tc.remedy; err.Error() != want {
				t.Errorf("error = %q\n want = %q", err, want)
			}
		})
	}
}

type ownerPinCount struct {
	kind, total, push, repo string
}

// verifySchemaOwnerPin takes a concrete pgx connection. Use the repository's
// net.Pipe pgx test pattern to return catalog rows without a socket or database.
func ownerPinTestConn(t *testing.T, ctx context.Context, counts []ownerPinCount) *pgx.Conn {
	t.Helper()
	config, err := pgx.ParseConfig("postgres://test:test@127.0.0.1/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	client, peer := net.Pipe()
	t.Cleanup(func() {
		_ = client.Close()
		_ = peer.Close()
	})
	config.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	config.DialFunc = func(context.Context, string, string) (net.Conn, error) { return client, nil }
	go serveOwnerPinRows(peer, counts)
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	return conn
}

func serveOwnerPinRows(peer net.Conn, counts []ownerPinCount) {
	defer peer.Close()
	backend := pgproto3.NewBackend(peer, peer)
	if _, err := backend.ReceiveStartupMessage(); err != nil {
		return
	}
	backend.Send(&pgproto3.AuthenticationOk{})
	backend.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	backend.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if backend.Flush() != nil {
		return
	}
	for {
		message, err := backend.Receive()
		if err != nil {
			return
		}
		query, ok := message.(*pgproto3.Query)
		if !ok {
			return
		}
		switch {
		case strings.HasPrefix(query.String, "SELECT rolsuper,"):
			fields := make([]pgproto3.FieldDescription, 5)
			values := make([][]byte, 5)
			for i := range fields {
				fields[i] = pgproto3.FieldDescription{DataTypeOID: pgtype.BoolOID, DataTypeSize: 1, TypeModifier: -1}
				values[i] = []byte("f")
			}
			backend.Send(&pgproto3.RowDescription{Fields: fields})
			backend.Send(&pgproto3.DataRow{Values: values})
		case strings.HasPrefix(strings.TrimSpace(query.String), "SELECT kind, count(*)"):
			fields := []pgproto3.FieldDescription{
				{Name: []byte("kind"), DataTypeOID: pgtype.TextOID, DataTypeSize: -1, TypeModifier: -1},
				{Name: []byte("count"), DataTypeOID: pgtype.Int8OID, DataTypeSize: 8, TypeModifier: -1},
			}
			// Return the old two columns on the red baseline and the diagnostic counts
			// when the query requests them.
			withWriterCounts := strings.Contains(query.String, "AS push_functions")
			if withWriterCounts {
				fields = append(fields, fields[1], fields[1])
			}
			backend.Send(&pgproto3.RowDescription{Fields: fields})
			for _, count := range counts {
				values := [][]byte{[]byte(count.kind), []byte(count.total)}
				if withWriterCounts {
					values = append(values, []byte(count.push), []byte(count.repo))
				}
				backend.Send(&pgproto3.DataRow{Values: values})
			}
		default:
			return
		}
		backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT")})
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		if backend.Flush() != nil {
			return
		}
	}
}
