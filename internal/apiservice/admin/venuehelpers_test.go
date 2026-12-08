//go:build integration

package admin_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/api/authprovision"
	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/apiservice"
	"github.com/full-chaos/dev-health-ops/internal/apiservice/admin"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/storage/valkey"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/venueoracle"
)

// adminDepsExtra lets a caller of startGoServer set fields on
// apiservice.Deps (CHAOS-6306's ClickHouseDSN/Decryptor/PagerDuty/HTTPDoer;
// CHAOS-6357's Now, to drive the admin area's keyed rate limiter's clock)
// without widening every other venue test's call site -- the default (no
// extras) leaves apiservice.Deps exactly as it was before those fields
// existed.
type adminDepsExtra func(*apiservice.Deps)

// withLinkSecret gives go-api the link signing key (LINK_TOKEN_SECRET): without it the invite route answers 503.
func withLinkSecret(key string) adminDepsExtra {
	return func(deps *apiservice.Deps) { deps.Invites = admin.InviteConfig{LinkSecret: key} }
}

// withUsersAdmin gives go-api the client of auth-service's user-admin routes: the admin users writes forward to it.
func withUsersAdmin(client authprovision.UsersAdmin) adminDepsExtra {
	return func(deps *apiservice.Deps) { deps.UsersAdmin = client }
}

// usersAdminFake stands in for auth-service's user-admin routes: it records each call ("create <email>", "update <id>",
// "password <id>", "delete <id>") and accepts it. With pool set, a create inserts the public row auth-service writes,
// so go-api's read-back answers it.
type usersAdminFake struct {
	pool  *pgxpool.Pool
	mu    sync.Mutex
	calls []string
}

var _ authprovision.UsersAdmin = (*usersAdminFake)(nil)

func (f *usersAdminFake) record(call string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)
}

// take returns the calls since the last take.
func (f *usersAdminFake) take() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	calls := f.calls
	f.calls = nil
	return calls
}

func (f *usersAdminFake) CreateUser(ctx context.Context, in authprovision.UserCreateRequest) (authprovision.CreatedUser, error) {
	f.record("create " + in.Email)
	id := uuid.New()
	if f.pool != nil {
		if _, err := f.pool.Exec(ctx, `INSERT INTO users (id, email, is_active, is_verified, is_superuser, token_version, created_at, updated_at)
VALUES ($1, $2, true, $3, $4, 0, now(), now())`, id, in.Email, in.IsVerified, in.GrantPlatformAdmin); err != nil {
			return authprovision.CreatedUser{}, err
		}
	}
	return authprovision.CreatedUser{ID: id, Email: in.Email}, nil
}

func (f *usersAdminFake) UpdateUser(_ context.Context, in authprovision.UserUpdateRequest) error {
	f.record("update " + in.Principal.String())
	return nil
}

func (f *usersAdminFake) SetUserPassword(_ context.Context, in authprovision.UserPasswordRequest) error {
	f.record("password " + in.Principal.String())
	return nil
}

func (f *usersAdminFake) DeleteUser(_ context.Context, in authprovision.UserDeleteRequest) (authprovision.DeletedUser, error) {
	f.record("delete " + in.Principal.String())
	return authprovision.DeletedUser{WasActive: true}, nil
}

// venueJWTIssuer/venueJWTAudience mirror config.go's unexported
// defaultJWTIssuer/defaultJWTAudience and auth.py's own JWT_ISSUER/
// JWT_AUDIENCE defaults -- both planes agree on these with neither
// JWT_ISSUER nor JWT_AUDIENCE set, which is every venue test's own env.
const (
	venueJWTIssuer   = "dev-health-ops"
	venueJWTAudience = "dev-health-api"
)

// startGoServer builds the real Go api -- Postgres pool, Valkey client,
// the protected-route runtime, every mounted route area, and the
// OrgScope/Impersonation middlewares -- against venue's Go copy, the same
// wiring apiservice's own configure() does when deps.Pool is set
// (service.go). Everything it opens is closed by t.Cleanup.
func startGoServer(t *testing.T, ctx context.Context, venue *venueoracle.Venue, extras ...adminDepsExtra) (base string, pool *pgxpool.Pool) {
	t.Helper()
	return startGoServerLogged(t, ctx, venue, slog.New(slog.NewTextHandler(io.Discard, nil)), extras...)
}

// startGoServerLogged is startGoServer with the routes' logger given.
func startGoServerLogged(t *testing.T, ctx context.Context, venue *venueoracle.Venue, logger *slog.Logger, extras ...adminDepsExtra) (base string, pool *pgxpool.Pool) {
	t.Helper()
	goPool, err := pgxpool.New(ctx, venue.GoAPIDatabaseURI(t))
	if err != nil {
		t.Fatalf("go pool: %v", err)
	}
	t.Cleanup(goPool.Close)

	auth := venue.TokenIssuer.Authenticator(t, policy.PGStore{Pool: goPool}, logger)
	guard := policy.NewGuard(auth, logger)
	valkeyClient, err := valkey.Open(ctx, valkey.DefaultConfig(venue.ValkeyURI))
	if err != nil {
		t.Fatalf("valkey: %v", err)
	}
	t.Cleanup(valkeyClient.Close)

	cfg, err := config.Load(config.Spec{Service: config.APIServiceName, LookupEnv: func(string) (string, bool) { return "", false }})
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	deps := apiservice.Deps{Pool: goPool, Valkey: valkeyClient, Auth: auth, Guard: guard}
	for _, extra := range extras {
		extra(&deps)
	}
	routes := apiservice.Routes(deps, logger)
	requestScope := policy.NewScope(auth, logger)
	server, err := apiservice.NewServer(cfg, logger, routes, requestScope.Layers()...)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(server.Handler())
	t.Cleanup(ts.Close)
	return ts.URL, goPool
}

// redactField blanks key's value in a JSON object body (top-level only),
// leaving every other field's VALUE and every field's POSITION untouched,
// so Compare's equality check ignores a field that is legitimately
// wall-clock-derived and not asserted equal to the microsecond between the
// two planes. Decodes and re-encodes through pyjson, never stdlib
// encoding/json: stdlib's json.Marshal alphabetizes map keys, which would
// silently mask a real declared-field-order mismatch between the two
// planes instead of exposing it (Object.Set replaces an existing key's
// value in place, without moving it). A non-JSON-object body (an empty
// 200, or a 4xx body with no such key) passes through unchanged.
//
// t.Fatalf's, rather than silently blanking, when the field's PRESENT value
// is neither a string nor null: a redacted field is still a pydantic
// datetime field, and this test's whole point is proving byte-identical
// output, so a plane that answered with the wrong JSON TYPE for it (a bare
// number, an object) must fail loudly here, not be waved through as "close
// enough to redact" (codex round pr2842-r1, P3: the prior version replaced
// the value with no type check at all, so a temporarily-corrupted
// expires_at, changed to the JSON number 7 on both planes, still passed).
// seedClock returns a golden venue's seed clock: each call is the next fixed
// timestamp (one second apart, with a microsecond fraction so a rendered time
// keeps its fraction) as an SQL literal. A seed that wrote now() would put the
// replay's wall clock into bodies the golden holds from the recording.
func seedClock() func() string {
	next := time.Date(2026, 1, 1, 0, 0, 0, 123456000, time.UTC)
	return func() string {
		next = next.Add(time.Second)
		return "'" + next.Format("2006-01-02 15:04:05.000000Z07:00") + "'"
	}
}

// timeShapeField keeps only the shape of a top-level time string (each digit
// becomes D): for a time the route renders from a row a seed must write
// relative to the wall clock (a lookback window), so the recording's and the
// replay's values differ by construction while their spelling (precision,
// zone suffix) is still compared. The caller checks the Go value itself
// against what the seed wrote.
func timeShapeField(t *testing.T, body, key string) string {
	t.Helper()
	return venueoracle.RedactJSON(body, func(path []string, raw string) (string, bool) {
		if len(path) != 1 || path[0] != key || raw == "null" {
			return "", false
		}
		if !strings.HasPrefix(raw, `"`) {
			t.Fatalf("timeShapeField(%q): value is %s, want a string or null", key, raw)
		}
		return strings.Map(func(r rune) rune {
			if r >= '0' && r <= '9' {
				return 'D'
			}
			return r
		}, raw), true
	})
}

func redactField(t *testing.T, body, key string) string {
	t.Helper()
	// Redact in the raw text (venueoracle.RedactJSON): re-rendering the
	// decoded body would rewrite every other value's spelling (a float's
	// digits among them) the same way on both planes and hide a real
	// difference.
	return venueoracle.RedactJSON(body, func(path []string, raw string) (string, bool) {
		if len(path) != 1 || path[0] != key {
			return "", false
		}
		if raw != "null" && !strings.HasPrefix(raw, `"`) {
			t.Fatalf("redactField(%q): value is %s, want a string or null", key, raw)
		}
		return `""`, true
	})
}

// dropKnownStaleClickHouseWarnings removes org_deletion.py's own stale-table
// warnings (clickHouseOrgTableKnownPythonOnlyStale, orgdeletion_clickhouse_
// oracle_test.go) from a delete-org response body's top-level "warnings"
// array before comparison -- CHAOS-6306 condition 1's accepted, SEPARATELY
// proven divergence (TestClickHouseOrgTableDiscoveryMatchesThePythonMigrationRegex):
// Python's static migration-regex still names 5 tables that no longer exist
// or never held org_id, so it always warns on them; Go's live
// system.columns discovery never even attempts a table it did not
// discover, so it never emits those 5 warnings at all. Any OTHER warning
// (a real, unexplained divergence) is left in place and still fails the
// comparison. A non-JSON-object body, or one with no "warnings" key,
// passes through unchanged, matching redactField's own contract.
func dropKnownStaleClickHouseWarnings(t *testing.T, body string) string {
	t.Helper()
	if body == "" {
		return body
	}
	value, err := pyjson.DecodeString(body)
	if err != nil {
		return body
	}
	object, ok := value.(*pyjson.Object)
	if !ok {
		return body
	}
	raw, present := object.Get("warnings")
	if !present {
		return body
	}
	list, ok := raw.([]pyjson.Value)
	if !ok {
		return body
	}
	filtered := make([]pyjson.Value, 0, len(list))
	for _, entry := range list {
		text, ok := entry.(string)
		if !ok {
			filtered = append(filtered, entry)
			continue
		}
		stale := false
		for table := range clickHouseOrgTableKnownPythonOnlyStale {
			if text == fmt.Sprintf("ClickHouse table %s missing or has no org_id column; skipped.", table) {
				stale = true
				break
			}
		}
		if !stale {
			filtered = append(filtered, entry)
		}
	}
	object.Set("warnings", filtered)
	encoded, err := pyjson.Marshal(object)
	if err != nil {
		return body
	}
	return string(encoded)
}

// withoutClickHouseTablesAfterThePythonFreeze removes, from a delete-org
// response body's clickhouse.tables, each table that
// clickHouseOrgTablesAfterThePythonFreeze names (orgdeletion_clickhouse_
// oracle_test.go): a table a migration added after the Python list was
// frozen. Go finds its org tables live from system.columns, so its body
// names such a table; the frozen Python body never can. That the table IS
// Go-only, and that nothing else is, is proven separately
// (TestClickHouseOrgTableDiscoveryMatchesThePythonMigrationRegex).
//
// Only the table's KEY is taken out, and only when its count is 0. A count
// above 0 also changes clickhouse.total, which this rule does not rewrite:
// that case is returned as a problem, not hidden. Every other key, and the
// total, are still compared. A body with no clickhouse.tables object passes
// through unchanged.
func withoutClickHouseTablesAfterThePythonFreeze(body string) (string, []string) {
	if body == "" {
		return body, nil
	}
	value, err := pyjson.DecodeString(body)
	if err != nil {
		return body, nil
	}
	object, ok := value.(*pyjson.Object)
	if !ok {
		return body, nil
	}
	rawClickHouse, present := object.Get("clickhouse")
	if !present {
		return body, nil
	}
	clickHouse, ok := rawClickHouse.(*pyjson.Object)
	if !ok {
		return body, nil
	}
	rawTables, present := clickHouse.Get("tables")
	if !present {
		return body, nil
	}
	tables, ok := rawTables.(*pyjson.Object)
	if !ok {
		return body, nil
	}
	// A table added after the freeze is Go-only; a table dropped after it is Python-only. Either way the
	// key is taken out of whichever body holds it, at count 0 only.
	reasons := map[string]string{}
	names := make([]string, 0, len(clickHouseOrgTablesAfterThePythonFreeze)+len(clickHouseOrgTablesDroppedAfterThePythonFreeze))
	for name, migration := range clickHouseOrgTablesAfterThePythonFreeze {
		names, reasons[name] = append(names, name), migration
	}
	for name, migration := range clickHouseOrgTablesDroppedAfterThePythonFreeze {
		names, reasons[name] = append(names, name), migration
	}
	sort.Strings(names)
	var problems []string
	removed := false
	for _, name := range names {
		count, present := tables.Get(name)
		if !present {
			continue
		}
		if !pyjson.Equal(count, pyjson.IntOf(0)) {
			problems = append(problems, fmt.Sprintf(
				"clickhouse.tables.%s is %s: a table added after the Python freeze (%s) holds rows of this organization, so clickhouse.total differs from the frozen Python body by that count; this rule only takes out a key whose count is 0",
				name, pyjson.Str(count), reasons[name]))
			continue
		}
		tables.Delete(name)
		removed = true
	}
	if !removed {
		return body, problems
	}
	encoded, err := pyjson.Marshal(object)
	if err != nil {
		return body, append(problems, "encode the body without the tables after the Python freeze: "+err.Error())
	}
	return string(encoded), problems
}

// dropClickHouseTablesAfterThePythonFreeze is
// withoutClickHouseTablesAfterThePythonFreeze for an oracle's Normalize: a
// problem fails the test.
func dropClickHouseTablesAfterThePythonFreeze(t *testing.T, body string) string {
	t.Helper()
	out, problems := withoutClickHouseTablesAfterThePythonFreeze(body)
	if len(problems) > 0 {
		t.Fatalf("tables after the Python freeze:\n  %s", strings.Join(problems, "\n  "))
	}
	return out
}

// The rule takes out the key of a table added after the Python freeze and
// nothing else, and reports a count above 0 by name.
func TestTablesAfterThePythonFreezeLeaveADeleteOrgBodyOnlyAtCountZero(t *testing.T) {
	if len(clickHouseOrgTablesAfterThePythonFreeze) == 0 {
		t.Skip("no table after the Python freeze: the rule has nothing to take out")
	}
	var table string
	for name := range clickHouseOrgTablesAfterThePythonFreeze {
		if table == "" || name < table {
			table = name
		}
	}
	python := `{"organization_id":"o","clickhouse":{"total":1,"tables":{"backfill_log":1,"work_items":0}},"warnings":[]}`
	goBody := `{"organization_id":"o","clickhouse":{"total":1,"tables":{"backfill_log":1,"` + table + `":0,"work_items":0}},"warnings":[]}`

	gotGo, problems := withoutClickHouseTablesAfterThePythonFreeze(goBody)
	if len(problems) != 0 {
		t.Fatalf("a count of 0: %v", problems)
	}
	gotPython, problems := withoutClickHouseTablesAfterThePythonFreeze(python)
	if len(problems) != 0 || gotPython != python {
		t.Fatalf("a body without the table changed: %q %v", gotPython, problems)
	}
	wantGo, err := pyjson.DecodeString(python)
	if err != nil {
		t.Fatal(err)
	}
	haveGo, err := pyjson.DecodeString(gotGo)
	if err != nil {
		t.Fatal(err)
	}
	if !pyjson.Equal(wantGo, haveGo) {
		t.Fatalf("the Go body without the table = %s, want the Python body %s", gotGo, python)
	}

	// A table that is NOT in the list stays: the comparison still sees it.
	other := `{"clickhouse":{"total":0,"tables":{"a_table_in_no_list":0}}}`
	if got, problems := withoutClickHouseTablesAfterThePythonFreeze(other); got != other || len(problems) != 0 {
		t.Fatalf("a table in no list was changed: %q %v", got, problems)
	}

	// A count above 0 is a problem by name, and the key stays.
	withRows := `{"clickhouse":{"total":4,"tables":{"backfill_log":1,"` + table + `":3}}}`
	got, problems := withoutClickHouseTablesAfterThePythonFreeze(withRows)
	if len(problems) != 1 || !strings.HasPrefix(problems[0], "clickhouse.tables."+table+" is 3: ") {
		t.Fatalf("a count above 0: %q", problems)
	}
	if !strings.Contains(got, `"`+table+`"`) {
		t.Fatalf("the key with rows was taken out: %s", got)
	}

	// Not a delete-org body: unchanged.
	for _, body := range []string{"", "not json", `[1]`, `{"clickhouse":null}`, `{"clickhouse":{"tables":[]}}`, `{"detail":"Forbidden"}`} {
		if got, problems := withoutClickHouseTablesAfterThePythonFreeze(body); got != body || len(problems) != 0 {
			t.Fatalf("body %q changed to %q %v", body, got, problems)
		}
	}
}

// repoRoot walks up from THIS file to the directory holding go.mod (the repo root).
func repoRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := moduleroot.Caller(0)
	if !ok {
		t.Fatal("cannot locate this test's source file")
	}
	directory := filepath.Dir(file)
	for {
		if info, statErr := os.Stat(filepath.Join(directory, "go.mod")); statErr == nil && !info.IsDir() {
			return directory
		}
		parent := filepath.Dir(directory)
		if parent == directory {
			t.Fatalf("no go.mod above %s", file)
		}
		directory = parent
	}
}

// compareAuditJSONWithSpacingGap compares audit_logs json columns as raw
// stored text for the rows where holds, in created_at order, through the
// venue's named spacing-gap check: the Go admin routes store these
// columns compact (pyjson.Marshal) where Python stores json.dumps text.
// That gap is ticketed with the admin route owner; the check fails when
// it closes, so this call is then replaced by a direct comparison.
func compareAuditJSONWithSpacingGap(t *testing.T, ctx context.Context, golden *venueoracle.Golden, venue *venueoracle.Venue, where string, columns ...string) {
	t.Helper()
	compareAuditJSONWithSpacingGapGoFiltered(t, ctx, golden, venue, where, "", columns...)
}

// compareAuditJSONWithSpacingGapGoFiltered is compareAuditJSONWithSpacingGap
// with goOnly appended to the WHERE of both planes' queries but not to the
// golden label, so a declared Go-only row kind is excluded without re-keying
// the frozen Python rows.
func compareAuditJSONWithSpacingGapGoFiltered(t *testing.T, ctx context.Context, golden *venueoracle.Golden, venue *venueoracle.Venue, where, goOnly string, columns ...string) {
	t.Helper()
	for _, column := range columns {
		query := fmt.Sprintf(`SELECT coalesce(string_agg(coalesce(%s::text, '<null>'), E'\x1e' ORDER BY created_at), '')
FROM audit_logs WHERE %s%s`, column, where, goOnly)
		// The Python plane's rows: read from its database while recording, frozen
		// otherwise (the spacing gap is compared here, not byte for byte).
		python := golden.InspectRows(t, "audit_logs."+column+" JSON text where "+where)
		goText := venueoracle.TableRows(t, ctx, venue.AdminURI(t, venue.GoDB), query)
		venueoracle.CompareJSONSpacingGap(t, "audit_logs."+column, splitRows(python), splitRows(goText))
	}
}

func splitRows(joined string) []string {
	if joined == "" {
		return nil
	}
	return strings.Split(joined, venueoracle.JSONRowSeparator)
}

// orgClaimGap is the known divergence ticket of the named requests: their bearer's org claim is one the legacy HS256
// path trusted (product rule 1). The legacy answer stays the wanted one; each is skipped until the answers agree.
func orgClaimGap(ticket string, names ...string) venueoracle.KnownDivergence {
	return venueoracle.KnownDivergence{Match: func(request venueoracle.Request) bool { return slices.Contains(names, request.Name) }, Ticket: ticket}
}
