//go:build integration

package authschema

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const platformReadStatement = `SELECT a.principal_id, a.role_key, a.expires_at, p.id, p.kind, p.disabled_at
	FROM auth.platform_role_assignments a JOIN auth.principals p ON p.id = a.principal_id`

func platformReaderOptions(env *authFixture, owned bool, reader string) Options {
	options := readerOptions(env, reader)
	options.PlatformRolesOwned = owned
	return options
}

func readerViolationsWith(t *testing.T, ctx context.Context, env *authFixture, options Options) []Violation {
	t.Helper()
	conn, err := env.migration.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	found, err := VerifyRuntimePosture(ctx, conn.Conn(), options)
	if err != nil {
		t.Fatalf("VerifyRuntimePosture: %v", err)
	}
	return found
}

func readerColumnGrants(t *testing.T, ctx context.Context, env *authFixture, reader string) string {
	t.Helper()
	rows, err := env.admin.Query(ctx, `SELECT table_name || '.' || column_name || ':' || privilege_type
		FROM information_schema.column_privileges WHERE grantee = $1 AND table_schema = $2 ORDER BY 1`, reader, env.schema)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var columns []string
	for rows.Next() {
		var entry string
		if err := rows.Scan(&entry); err != nil {
			t.Fatal(err)
		}
		columns = append(columns, entry)
	}
	return strings.Join(columns, ",")
}

const (
	sessionColumnGrants  = "sessions.created_at:SELECT,sessions.id:SELECT,sessions.legacy_token_version:SELECT,sessions.principal_id:SELECT,sessions.revoked_at:SELECT,sessions.web_session_id:SELECT,users.password_updated_at:SELECT,users.principal_id:SELECT"
	platformColumnGrants = "platform_role_assignments.expires_at:SELECT,platform_role_assignments.principal_id:SELECT,platform_role_assignments.role_key:SELECT," +
		"principals.disabled_at:SELECT,principals.id:SELECT,principals.kind:SELECT,"
)

// While owned, a session reader reads exactly the session columns and the
// platform role columns (both directions of the posture), and a re-apply
// restores exactly that.
func TestReaderRolesReadExactlyTheirColumnsWhileOwned(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	reader, pool := newSessionReader(t, ctx, env, "auth_platform_reader")
	on := platformReaderOptions(env, true, reader)
	if _, err := Apply(ctx, env.migration, on); err != nil {
		t.Fatalf("Apply owned: %v", err)
	}
	if err := readerStatement(ctx, pool, platformReadStatement); err != nil {
		t.Fatalf("the reader cannot read the platform role columns: %v", err)
	}
	for _, refused := range []string{
		`SELECT granted_by FROM auth.platform_role_assignments`,
		`SELECT id FROM auth.platform_role_assignments`,
		`SELECT display_name FROM auth.principals`,
		`SELECT * FROM auth.principals`,
		`DELETE FROM auth.platform_role_assignments`,
	} {
		if err := readerStatement(ctx, pool, refused); err == nil || !strings.Contains(err.Error(), "permission denied") {
			t.Errorf("%s as the reader: err = %v, want permission denied", refused, err)
		}
	}
	if got, want := readerColumnGrants(t, ctx, env, reader), platformColumnGrants+sessionColumnGrants; got != want {
		t.Errorf("column grants = %s, want %s", got, want)
	}
	if found := readerViolationsWith(t, ctx, env, on); len(found) != 0 {
		t.Fatalf("posture after Apply owned: %s", describe(found))
	}
	if found := readerViolationsWith(t, ctx, env, platformReaderOptions(env, false, reader)); !strings.Contains(describe(found), "principals.kind") {
		t.Errorf("the not-owned posture does not name the platform read the reader holds:\n%s", describe(found))
	}
	q := Quote(mustValidatedIdentifier(reader))
	for _, change := range []string{
		fmt.Sprintf(`GRANT SELECT (granted_by) ON auth.platform_role_assignments TO %s`, q),
		fmt.Sprintf(`GRANT SELECT (display_name) ON auth.principals TO %s`, q),
		fmt.Sprintf(`REVOKE SELECT (kind) ON auth.principals FROM %s`, q),
		fmt.Sprintf(`REVOKE SELECT (expires_at) ON auth.platform_role_assignments FROM %s`, q),
	} {
		if _, err := env.migration.Exec(ctx, change); err != nil {
			t.Fatalf("%s: %v", change, err)
		}
		if found := readerViolationsWith(t, ctx, env, on); !strings.Contains(describe(found), reader) {
			t.Errorf("after %q the posture does not name the reader:\n%s", change, describe(found))
		}
		if _, err := Apply(ctx, env.migration, on); err != nil {
			t.Fatalf("re-Apply: %v", err)
		}
		if found := readerViolationsWith(t, ctx, env, on); len(found) != 0 {
			t.Errorf("after re-Apply the posture is not exact: %s", describe(found))
		}
	}
}

// Not owned, the reader holds the session read alone.
func TestReaderRolesHoldNoPlatformReadWhileNotOwned(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	env := newAuthFixture(t, ctx)
	reader, pool := newSessionReader(t, ctx, env, "auth_platform_reader")
	if _, err := Apply(ctx, env.migration, platformReaderOptions(env, false, reader)); err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if err := readerStatement(ctx, pool, platformReadStatement); err == nil || !strings.Contains(err.Error(), "permission denied") {
		t.Fatalf("the platform read while not owned: %v, want permission denied", err)
	}
	if got := readerColumnGrants(t, ctx, env, reader); got != sessionColumnGrants {
		t.Errorf("column grants = %s, want %s", got, sessionColumnGrants)
	}
	if found := readerViolationsWith(t, ctx, env, platformReaderOptions(env, true, reader)); !strings.Contains(describe(found), "missing grant") {
		t.Errorf("the owned posture does not name the missing platform read:\n%s", describe(found))
	}
}

// newNamedSessionReader is newSessionReader with the exact role name: only on a private server (newAuthFixtureIsolated),
// so a cluster-global name cannot clash.
func newNamedSessionReader(t *testing.T, ctx context.Context, env *authFixture, role string) *pgxpool.Pool {
	t.Helper()
	for _, statement := range []string{
		fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s'", Quote(mustValidatedIdentifier(role)), fixturePassword),
		fmt.Sprintf("GRANT CONNECT ON DATABASE %s TO %s", Quote(mustValidatedIdentifier(env.database)), Quote(mustValidatedIdentifier(role))),
	} {
		if _, err := env.admin.Exec(ctx, statement); err != nil {
			t.Fatalf("setup %q: %v", statement, err)
		}
	}
	pool, err := pgxpool.New(ctx, fixtureDSN(t, env.instance.URI, role))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// Turning the switch off takes the platform read from the readers: a narrowing that is refused (nothing changed)
// unless acknowledged. With the session readers named as the chart's logins (devhealth_api, devhealth_query_api), the guard's
// digest is the pinned one for the workload reader setting: platformRolesOffAckDigest with workloadReaderRoles
// [devhealth_api], platformRolesOffNoWorkloadReaderAckDigest with none. The run then passes with that pinned value.
func TestTurningTheSwitchOffIsANarrowing(t *testing.T) {
	for _, c := range []struct {
		name     string
		workload []string
		digest   string
		rows     int
	}{
		{"workloadReaderRoles [devhealth_api]", []string{"devhealth_api"}, platformRolesOffAckDigest, platformRolesOffLostRows},
		{"workloadReaderRoles empty", nil, platformRolesOffNoWorkloadReaderAckDigest, platformRolesOffNoWorkloadReaderLostRows},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
			defer cancel()
			env := newAuthFixtureIsolated(t, ctx)
			newNamedSessionReader(t, ctx, env, "devhealth_api")
			pool := newNamedSessionReader(t, ctx, env, "devhealth_query_api")
			options := func(owned bool, ack string) Options {
				o := readerOptions(env, "devhealth_api", "devhealth_query_api")
				o.WorkloadReaderRoles = c.workload
				o.PlatformRolesOwned = owned
				o.AcknowledgeNarrowing = ack
				return o
			}
			if _, err := Apply(ctx, env.migration, options(true, "")); err != nil {
				t.Fatalf("Apply owned: %v", err)
			}
			var logs bytes.Buffer
			refused := options(false, "")
			refused.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
			_, err := Apply(ctx, env.migration, refused)
			var narrowing *NarrowingError
			if !errors.As(err, &narrowing) || !strings.Contains(err.Error(), "devhealth_query_api") || !strings.Contains(err.Error(), "kind") {
				t.Fatalf("turning the switch off: %v, want a narrowing that names the readers' platform read", err)
			}
			if narrowing.Digest != c.digest || len(narrowing.Lost) != c.rows {
				t.Fatalf("the guard's switch-off digest = %s over %d grants, want the pinned %s over %d", narrowing.Digest, len(narrowing.Lost), c.digest, c.rows)
			}
			// What the operator sees: the printed acknowledgement token and the structured refusal record carry the pin,
			// each as the complete value.
			wantArgument := "-ack-grant-narrowing=" + c.digest
			if arguments := ackArguments(err.Error()); len(arguments) != 1 || arguments[0] != wantArgument {
				t.Fatalf("the refusal prints the re-run arguments %q, want exactly one %q:\n%v", arguments, wantArgument, err)
			}
			records := refusalRecords(t, logs.String())
			if len(records) != 1 {
				t.Fatalf("%d structured refusal records, want exactly 1:\n%s", len(records), logs.String())
			}
			if len(records[0].levels) != 1 || records[0].levels[0] != "ERROR" {
				t.Fatalf("the structured refusal record's top-level level fields = %q, want exactly one \"ERROR\"", records[0].levels)
			}
			if len(records[0].digests) != 1 || records[0].digests[0] != c.digest {
				t.Fatalf("the structured refusal record's top-level digest fields = %q, want exactly one %q", records[0].digests, c.digest)
			}
			if err := readerStatement(ctx, pool, platformReadStatement); err != nil {
				t.Fatalf("the refused run changed the reader's grants: %v", err)
			}
			if _, err := Apply(ctx, env.migration, options(false, c.digest)); err != nil {
				t.Fatalf("Apply off with the pinned acknowledgement: %v", err)
			}
			if err := readerStatement(ctx, pool, platformReadStatement); err == nil || !strings.Contains(err.Error(), "permission denied") {
				t.Fatalf("after the acknowledged narrowing: %v, want permission denied", err)
			}
			if found := readerViolationsWith(t, ctx, env, options(false, "")); len(found) != 0 {
				t.Errorf("posture after the narrowing: %s", describe(found))
			}
			if _, err := Apply(ctx, env.migration, options(false, "")); err != nil {
				t.Errorf("a second run off narrows nothing: %v", err)
			}
		})
	}
}

// ackArguments returns each whole argument the refusal prints between "re-run with " and the ":\n" that opens its lost
// list (the rest of the message when no ":\n" follows).
func ackArguments(message string) []string {
	const lead = "re-run with "
	var arguments []string
	for rest := message; ; {
		start := strings.Index(rest, lead)
		if start < 0 {
			return arguments
		}
		rest = rest[start+len(lead):]
		end := strings.Index(rest, ":\n")
		if end < 0 {
			return append(arguments, rest)
		}
		arguments = append(arguments, rest[:end])
		rest = rest[end+len(":\n"):]
	}
}

type refusalRecord struct {
	levels  []string
	digests []string
}

// refusalRecords decodes each JSON log line whose top-level msg is the narrowing refusal, keeping every top-level level
// and digest field (a duplicated key is kept twice; a nested one is not top-level).
func refusalRecords(t *testing.T, logs string) []refusalRecord {
	t.Helper()
	var records []refusalRecord
	for _, line := range strings.Split(logs, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		dec := json.NewDecoder(strings.NewReader(line))
		if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
			t.Fatalf("log line is not a JSON object: %q", line)
		}
		var record refusalRecord
		msg := ""
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				t.Fatalf("decode log line %q: %v", line, err)
			}
			key, _ := keyTok.(string)
			var value json.RawMessage
			if err := dec.Decode(&value); err != nil {
				t.Fatalf("decode log line %q: %v", line, err)
			}
			var text string
			_ = json.Unmarshal(value, &text)
			switch key {
			case "msg":
				msg = text
			case "level":
				record.levels = append(record.levels, text)
			case "digest":
				record.digests = append(record.digests, text)
			}
		}
		if msg == "runtime grants would narrow; refusing and rolling back" {
			records = append(records, record)
		}
	}
	return records
}
