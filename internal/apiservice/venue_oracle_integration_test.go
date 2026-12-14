//go:build integration

package apiservice

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/full-chaos/dev-health-ops/internal/apiservice/accessrouting"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	chclickhouse "github.com/full-chaos/dev-health-ops/internal/storage/clickhouse"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/venueoracle"
)

// The venue oracle (internal/testsupport/venueoracle) for this service's
// routes: the REAL Python api and the REAL dho api (configure(), as the api
// role after the River migration) answer the same requests against two
// copies of one seeded Postgres database. Responses must match byte for
// byte, and the rows a write touches must match afterwards.

// timestampFieldPattern matches created_at/updated_at/last_drift_sync_at
// JSON string values (team/identity admin responses, CHAOS-6310) so the
// venue oracle diff can blank them before comparing bodies.
var timestampFieldPattern = regexp.MustCompile(`"(created_at|updated_at|last_drift_sync_at)":"[^"]*"`)

// importedDiscoveredAtPattern matches discovered_at values written by the
// wall-clock (POST /teams/import) rather than by seedDriftReview, whose rows
// all carry a fixed 2026-09-01 date and stay compared exactly.
var importedDiscoveredAtPattern = regexp.MustCompile(`"discovered_at":"(?:2026-09-(?:0[2-9]|[1-3][0-9])|2026-1[0-2]|2027|202[89]|20[3-9][0-9])[^"]*"`)

// venueEncryptionKey is the one SETTINGS_ENCRYPTION_KEY both planes share:
// the Python plane encrypts the seeded credentials, the Go plane decrypts.
const venueEncryptionKey = "venue-protected-routes-settings-encryption-key"

func venueRoot() string {
	_, file, _, _ := moduleroot.Caller(0)
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}

// TestVenueOracleProtectedRoutes is the write-and-read differential.
func TestVenueOracleProtectedRoutes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	spec := venueGolden("protected-routes", t.Name(), "5fd0b6e79fcef9f4c38233d0b2010bbbbdcf58c3d877be490aaa13b4ff9f06e3")
	// Generated ids and the run's clock readings (collected_at, ingestion_id)
	// are placeholders in the golden on both planes.
	spec.Scrub = scrubCustomerPushTokens
	golden := venueoracle.OpenGolden(t, spec)
	pin := venueoracle.OpenGoPin(t, venueoracle.GoPinSpec{Path: "testdata/venue/protected-routes.go-pin.json", SHA256: "be019df7230d32ab1ffe4d699672ff66fd3a09e6839b52a75ac7ed858647b2a8", Ruling: protectedRoutesPinRuling})
	publicPin := venueoracle.OpenGoPin(t, venueoracle.GoPinSpec{Path: "testdata/venue/protected-routes-public.go-pin.json", SHA256: protectedPublicPinSHA256, Ruling: publicRowRuling})
	sent := &sentReports{}
	endpoint := httptest.NewServer(sent)
	t.Cleanup(endpoint.Close)
	var seed venueFixture
	members := newMembersStub(t)
	venue := venueoracle.Start(t, ctx, venueoracle.Options{
		Golden: golden,
		Root:   venueRoot(), Logger: quietLogger(), OrglessSuperusers: protectedOrglessSuperusers,
		PythonEnv: []string{"EXPECTED_WORKER_GROUPS=" + venueWorkerGroups, "TELEMETRY_ENDPOINT=" + endpoint.URL + "/py", "SETTINGS_ENCRYPTION_KEY=" + venueEncryptionKey},
		Seed: func(t *testing.T, ctx context.Context, admin *pgxpool.Pool, venue *venueoracle.Venue) map[string]map[string]any {
			// Python's collect_usage_stats counts a Postgres repos table the
			// Alembic schema does not create; a stand-in lets its /report run
			// at all, so the rest of the report path can be compared. The name is held
			// in a constant: this is a Postgres table, not the ClickHouse chain table
			// the repos census guards.
			const usageStatsTable = "repos"
			if _, err := admin.Exec(ctx, fmt.Sprintf("CREATE TABLE public.%s (id uuid PRIMARY KEY)", usageStatsTable)); err != nil {
				t.Fatal(err)
			}
			seed = venueSeed(t, ctx, admin)
			seedMemberCredentials(t, ctx, admin, venue, seed.orgA, members.server.URL)
			return seed.tokenSpecs()
		},
	})

	cfg := config.Config{
		APIAddress: "127.0.0.1:0", RiverDatabaseSchema: "river", APIDatabaseRole: venue.Roles["api"],
		APIDatabaseURI:   secrets.NewValue(venue.GoAPIDatabaseURI(t)),
		APIClickHouseURI: secrets.NewValue(venue.GoAPIClickHouseURI(t)),
		APIJWTIssuer:     "dev-health-ops", APIJWTAudience: "dev-health-api",
		CORSAllowedOrigins:    []string{"http://localhost:3000"},
		ValkeyURI:             secrets.NewValue(venue.ValkeyURI),
		TelemetryEndpoint:     endpoint.URL + "/go",
		SettingsEncryptionKey: secrets.NewValue(venueEncryptionKey),
	}
	groups := venueGroupList()
	cfg.APIExpectedWorkerGroups = &groups
	base := startVenueAPI(t, ctx, cfg, venue)

	// team_sync_policies has no Python or Go write route in this venue's
	// sequence (policies are set through the drift-review routes, out of
	// scope here), so the FLAG_FOR_REVIEW import case seeds the same policy
	// row into BOTH ClickHouse databases before any request runs: team
	// "qa4" (created below by the CRUD sequence) is under FLAG_FOR_REVIEW,
	// so importing it must write drift changes and leave the catalog row.
	for _, database := range []string{venue.PythonClickHouseDB, venue.GoClickHouseDB} {
		seedConn, err := chclickhouse.Open(ctx, chclickhouse.DefaultConfig(venue.AdminClickHouseURI(t, database)))
		if err != nil {
			t.Fatal(err)
		}
		if err := seedConn.Exec(ctx, `INSERT INTO team_sync_policies (org_id, team_id, sync_policy, managed_fields, updated_by, updated_at)
			VALUES ($1, 'qa4', 1, ['name', 'description', 'members', 'project_keys', 'repo_patterns'], 'venue-seed', now64(6))`, seed.orgA.String()); err != nil {
			t.Fatal(err)
		}
		_ = seedConn.Close()
	}

	seedDriftReview(t, ctx, venue, seed.orgA.String(), seed.orgB.String())

	requests := venueRequests(seed, venue.Tokens)
	var receipt strings.Builder
	pythonResponses := golden.Python(t, venue, requests)
	for index, answer := range pythonResponses {
		if planAcrEntitlement(requests[index], answer.Body) && !strings.Contains(answer.Body, `"agent_context_runtime":false`) {
			t.Fatalf("frozen answer %q of a team or enterprise plan does not hold agent_context_runtime false", requests[index].Name)
		}
	}
	planAcrInspected := 0
	golden.RetireRows(t, "python provider requests", teamsRuling)
	var orglessRefused []string
	var goStreamDeltas []requestEntries
	var streamBefore []string
	receipt.WriteString(venueoracle.Diff(t, base, requests, pythonResponses, venueoracle.DiffOptions{
		Golden: golden,
		// D6145: the org-less caller's refusals (me, patch) answer 403 where Python answered another status.
		OrglessTokens: map[string]bool{venue.Tokens["no_org"]: true}, MaxOrglessRefusals: 2,
		OnOrglessRefused: func(request venueoracle.Request) { orglessRefused = append(orglessRefused, request.Name) },
		// Composes TWO independent normalizations, each scoped to its own
		// known cause: normalizeRuled's own rules, and the team/identity
		// admin timestamp blanking (CHAOS-6310 -- each plane mints its own
		// ReplacingMergeTree row's now(), a construction-time value never
		// meant to agree, exactly what Normalize's own doc comment
		// describes). r1 finding #6 (the apostrophe-quoting gap) is fixed
		// as of r2 -- unknownTeamIDsDetail now uses the shared
		// pythonparity.StrRepr encoder (CHAOS-6322, #2850) -- so the
		// byte-for-byte body comparison no longer needs a per-request
		// exception for it.
		Normalize: normalizeProtected,
		Inspect: func(request venueoracle.Request, goResponse venueoracle.Response) {
			if goResponse.Status == http.StatusOK && planAcrEntitlement(request, goResponse.Body) {
				planAcrInspected++
				if !strings.Contains(goResponse.Body, `"agent_context_runtime":true`) {
					t.Errorf("%s: the entitlements of a team or enterprise plan lack agent_context_runtime true: %s", request.Name, goResponse.Body)
				}
			}
			if strings.HasPrefix(request.Name, "report: ") && goResponse.Status == http.StatusOK {
				assertPerTableCounts(t, ctx, venue.AdminURI(t, venue.GoDB), goResponse.Body)
			}
			if request.Path == productTelemetryEventsPath {
				after := parseStreamEntries(venueoracle.StreamEntries(t, ctx, venue.ValkeyURI, "product-telemetry:*", "ingestion_id"))
				goStreamDeltas = append(goStreamDeltas, requestEntries{request: request.Name, entries: newStreamEntries(streamBefore, after)})
				streamBefore = after
			}
		},
		Retire: retiredProtectedRequest,
		Pin:    pin,
		Retirements: []venueoracle.Retirement{
			{Match: func(request venueoracle.Request) bool { return protectedPublicRetired[request.Name] }, Pin: publicPin},
		},
		KnownDivergences: []venueoracle.KnownDivergence{
			{Match: func(request venueoracle.Request) bool { return request.Name == "ent: bad org claim" }, Ticket: venueoracle.NotUUIDOrgClaimGap},
		},
		// A HEAD probe has no body to normalize, but its content-length is the
		// length of the ruled GET body.
		SkipContentLength: func(request venueoracle.Request) bool {
			return request.Method == http.MethodHead && (request.Path == "/health" || request.Path == "/health/workers")
		},
	}))
	if len(orglessRefused) != 2 {
		t.Errorf("org-less refusals declared: %v, want exactly 2", orglessRefused)
	}
	if planAcrInspected == 0 {
		t.Error("no entitlements answer of a team or enterprise plan was inspected for agent_context_runtime")
	}
	// publicRowRuling: the stranger-org telemetry event Go accepts lands on no stream (it is dropped).
	for _, delta := range goStreamDeltas {
		if protectedPublicRetired[delta.request] && len(delta.entries) != 0 {
			t.Errorf("%s: go wrote stream entries %q, want none", delta.request, delta.entries)
		}
	}
	// The provider traffic the member routes caused (method, path, sorted
	// query): the member routes are retired, so Go's traffic is pinned.
	goProviderRequests := members.take()
	if len(goProviderRequests) == 0 {
		t.Errorf("the member routes made no provider request")
	}
	fmt.Fprintf(&receipt, "member-route provider requests (%d): %s\n", len(goProviderRequests),
		pinMark(pin.Check(t, "member-route provider requests", strings.Join(goProviderRequests, "\n"))))
	// The rows the writes touched are identical on both copies.
	compareRows(t, ctx, golden, venue, &receipt, "organizations", `SELECT id::text, slug, name, coalesce(description, '<null>'), tier, is_active,
		updated_at > created_at, settings::text FROM organizations ORDER BY slug`)
	compareRows(t, ctx, golden, venue, &receipt, "settings", `SELECT org_id, category, key, CASE WHEN key = 'telemetry_last_report_at' AND value ~ '^2026-09-01' THEN value
		WHEN key = 'telemetry_last_report_at' AND value <> 'garbage' THEN 'reported' ELSE coalesce(value, '<null>') END, is_encrypted,
		coalesce(description, '<null>') FROM settings ORDER BY org_id, category, key`)
	compareRows(t, ctx, golden, venue, &receipt, "audit_logs", `SELECT org_id::text, coalesce(user_id::text, '<null>'), action, resource_type, resource_id, description,
		regexp_replace(changes::text, '"collected_at": "[^"]*"', '"collected_at": "<t>"'), request_metadata::text, status
		FROM audit_logs ORDER BY org_id`)
	goStream := venueoracle.StreamEntries(t, ctx, venue.ValkeyURI, "product-telemetry:*", "ingestion_id")
	// The intake drops an event that breaks a value rule and refuses an org hash that is not the web
	// shape, so Go stores fewer entries than the frozen Python plane for the requests the ruling
	// retired. Only the entries of those requests are set aside (Go's are pinned); every other
	// entry of every stream is still compared with the frozen Python rows.
	pyStream := golden.InspectRows(t, "product-telemetry stream entries")
	if pyStream == "" {
		t.Errorf("product-telemetry stream entries are empty")
	}
	writes, err := acceptedStreamWrites(requests, pythonResponses)
	if err != nil {
		t.Fatal(err)
	}
	pyOther, goOther, goRetired, err := splitProductTelemetryStreams(pyStream, writes, goStreamDeltas, goStream, retiredProductTelemetryRequests)
	if err != nil {
		t.Errorf("product-telemetry stream entries: %v", err)
	} else if pyOther != goOther {
		t.Errorf("product-telemetry stream entries of the requests the ruling did not retire differ after the requests:\n python: %s\n go:     %s", pyOther, goOther)
	}
	fmt.Fprintf(&receipt, "product-telemetry stream entries (not retired): %s\n", venueoracle.Mark(err == nil && pyOther == goOther))
	fmt.Fprintf(&receipt, "product-telemetry stream entries (retired requests): %s\n",
		pinMark(pin.Check(t, "product-telemetry stream entries (retired requests)", goRetired)))
	goSent := sent.bodies("/go")
	pySent := golden.CompareRows(t, "telemetry reports sent", goSent)
	if pySent == "" {
		t.Errorf("sent telemetry reports are empty")
	}
	fmt.Fprintf(&receipt, "telemetry reports sent: %s\n", venueoracle.Mark(pySent == goSent && pySent != ""))
	// The live intake path: every recorded pt: request that Go accepts is retired, so one Go-only
	// request proves an accepted event (202, items_received 1) and its Valkey stream entry.
	acceptedBody := venueoracle.B64(acceptedTelemetryEvent)
	accepted := venueoracle.Do(t, base, venueoracle.Request{Name: "pt: accepted bounded event", Method: http.MethodPost, Path: productTelemetryEventsPath,
		Headers: map[string]string{"Content-Type": "application/json"}, Body: acceptedBody})
	problem := acceptedTelemetryProblem(accepted.Status, accepted.Body)
	if problem != "" {
		t.Errorf("pt: accepted bounded event: %s", problem)
	}
	acceptedEntries := newStreamEntries(parseStreamEntries(goStream), parseStreamEntries(venueoracle.StreamEntries(t, ctx, venue.ValkeyURI, "product-telemetry:*", "ingestion_id")))
	entryProblem := acceptedEntryProblem(acceptedEntries)
	if entryProblem != "" {
		t.Errorf("pt: accepted bounded event stream entry: %s", entryProblem)
	}
	fmt.Fprintf(&receipt, "%-58s go-only     go=%d %s\n", "pt: accepted bounded event", accepted.Status, venueoracle.Mark(problem == "" && entryProblem == ""))
	// The fixture's qa and design teams have two holders, so their drift and
	// member happy paths answer 409; one team with one holder and a project
	// key pins those paths, Go-only, after every Python-compared request and
	// Postgres snapshot.
	for _, request := range soloTeamRequests(venue.Tokens) {
		response := golden.Project(t, venueoracle.Do(t, base, request))
		response.Body = normalizeProtected(request, response.Body)
		fmt.Fprintf(&receipt, "%-58s go-only     go=%d %s\n", request.Name, response.Status,
			pinMark(pin.Check(t, request.Name, venueoracle.PinText(response))))
	}
	// CHAOS-6310: the team + identity admin CRUD routes write ClickHouse,
	// not Postgres -- same shape, a ClickHouse reader instead of a
	// Postgres one. FINAL resolves each plane's own ReplacingMergeTree
	// merge state, the same discipline the Python readers use.
	pinCHRows(t, ctx, golden, pin, venue, &receipt, "teams",
		`SELECT id, name, coalesce(description, '<null>'), manual_members, project_keys,
			repo_patterns, is_active, provider, native_team_key FROM teams FINAL
		WHERE org_id != '' ORDER BY id`)
	// CHAOS-6311: POST /teams/import's drift-projector writes, compared as
	// raw text. Timestamps are excluded (each plane mints its own now()).
	pinCHRows(t, ctx, golden, pin, venue, &receipt, "team_provider_observations",
		`SELECT provider, native_team_key, team_id, coalesce(name, '<null>'), coalesce(description, '<null>'),
			members_json, project_keys_json, repo_patterns_json, is_active, coalesce(parent_team_id, '<null>')
		FROM team_provider_observations FINAL WHERE org_id != '' ORDER BY provider, native_team_key`)
	pinCHRows(t, ctx, golden, pin, venue, &receipt, "team_drift_changes",
		`SELECT change_id, entity_type, entity_id, provider, coalesce(native_team_key, '<null>'), change_type,
			coalesce(field, '<null>'), old_value_json, new_value_json, status, coalesce(decided_by, '<null>')
		FROM team_drift_changes FINAL WHERE org_id != '' ORDER BY change_id`)
	pinCHRows(t, ctx, golden, pin, venue, &receipt, "team_memberships",
		`SELECT provider, team_id, member_id, coalesce(raw_provider_user_id, '<null>'), coalesce(raw_email, '<null>'), identity_facets,
			source, is_primary, specificity, priority, valid_from, valid_to IS NULL, toUInt8(ifNull(valid_to > valid_from, 0))
		FROM team_memberships FINAL WHERE org_id != '' ORDER BY provider, team_id, member_id, source, valid_from`)
	pinCHRows(t, ctx, golden, pin, venue, &receipt, "manual_attribution_fallbacks",
		`SELECT provider, scope_type, scope_id, team_id, team_name, reason, priority, valid_from, valid_to IS NULL,
			coalesce(created_by, '<null>'), created_at FROM manual_attribution_fallbacks FINAL WHERE org_id != '' ORDER BY provider, scope_type, scope_id`)
	pinCHRows(t, ctx, golden, pin, venue, &receipt, "team_drift_changes (seeded review rows, decided fields)",
		`SELECT change_id, entity_type, entity_id, status, coalesce(decided_by, '<null>'), decided_at IS NOT NULL, first_seen_at, last_seen_at > toDateTime64('2026-09-10', 6)
		FROM team_drift_changes FINAL WHERE org_id != '' AND change_id LIKE 'c-%' ORDER BY org_id, change_id`)
	compareCHRows(t, ctx, golden, venue, &receipt, "team_sync_policies",
		`SELECT team_id, sync_policy, managed_fields, coalesce(updated_by, '<null>')
		FROM team_sync_policies FINAL WHERE org_id != '' ORDER BY team_id`)
	pinCHRows(t, ctx, golden, pin, venue, &receipt, "identities",
		`SELECT canonical_id, coalesce(display_name, '<null>'), coalesce(email, '<null>'),
			provider_identities, team_ids, is_active FROM identities FINAL
		WHERE org_id != '' ORDER BY canonical_id`)
	venueoracle.FinishPins(t, pin, publicPin)
	golden.Finish(t)
	if path := os.Getenv("DEV_HEALTH_VENUE_RECEIPT"); path != "" {
		_ = os.WriteFile(path, []byte(receipt.String()), 0o600)
	}
	t.Log("\n" + receipt.String())
}

// startVenueAPI runs configure() as a deploy does and returns the api's
// base URL once readiness is true as the api role.
func startVenueAPI(t *testing.T, ctx context.Context, cfg config.Config, venue *venueoracle.Venue) string {
	t.Helper()
	return startVenueAPIWith(t, ctx, cfg, venue, nil)
}

// startVenueAPIWith is startVenueAPI with adjust applied to the built Deps
// before the routes are composed. The api verifies the venue's tokens as user
// access tokens by the route's endpoint-profile row, with the venue's issuer key
// as the only key, and reads each token's session in the auth schema of the Go
// copy (venueoracle.WriteAuthSessions), as production does.
func startVenueAPIWith(t *testing.T, ctx context.Context, cfg config.Config, venue *venueoracle.Venue, adjust func(*Deps)) string {
	t.Helper()
	venue.WriteAuthSessions(t, ctx)
	ownedVenueAPI(t, ctx, venue)
	routed := func(deps *Deps) {
		if venue.TokenIssuer != nil {
			if err := accessrouting.RouteUserTokens(deps.Auth, venue.TokenIssuer.Verifier(t), noop.NewMeterProvider().Meter("venue"), quietLogger()); err != nil {
				t.Fatal(err)
			}
		}
		if adjust != nil {
			adjust(deps)
		}
	}
	registry := health.NewRegistry(5 * time.Second)
	components, err := configureWith(ctx, cfg, registry, quietLogger(), routed)
	if err != nil {
		t.Fatal(err)
	}
	for _, component := range components {
		if err := component.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		for index := len(components) - 1; index >= 0; index-- {
			_ = components[index].Shutdown(context.Background())
		}
	})
	if ready := registry.CheckRequired(ctx); !ready.Ready {
		t.Fatalf("dho api not ready as the api role: %+v %s", ready, venue.DiagnoseAPIRole(t, ctx))
	}
	for _, component := range components {
		if server, ok := component.(interface{ Address() string }); ok {
			return "http://" + server.Address()
		}
	}
	t.Fatal("configure started no HTTP server")
	return ""
}

// ownedVenueAPI gives the venue's go-api the users-owned start (the three proxies on) and its api role the
// sessions-owned refresh_tokens grant readiness then holds it to (postgres.APIPosture(true)); the venue grants
// postgres.APIPosture(false).
func ownedVenueAPI(t *testing.T, ctx context.Context, venue *venueoracle.Venue) {
	t.Helper()
	ownedUsersProxies(t)
	admin, err := pgxpool.New(ctx, venue.AdminURI(t, venue.GoDB))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	role := pgx.Identifier{venue.Roles["api"]}.Sanitize()
	for _, statement := range []string{
		"REVOKE INSERT, UPDATE ON public.refresh_tokens FROM " + role,
		"GRANT UPDATE (revoked_at) ON public.refresh_tokens TO " + role,
	} {
		if _, err := admin.Exec(ctx, statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
}

func compareRows(t *testing.T, ctx context.Context, golden *venueoracle.Golden, venue *venueoracle.Venue, receipt *strings.Builder, name, query string) {
	t.Helper()
	goRows := venueoracle.TableRows(t, ctx, venue.AdminURI(t, venue.GoDB), query)
	pyRows := golden.CompareRows(t, name, goRows)
	if pyRows == "" {
		t.Errorf("%s after the writes are empty", name)
	}
	fmt.Fprintf(receipt, "%s rows after writes: %s\n", name, venueoracle.Mark(pyRows == goRows && pyRows != ""))
}

// venueWorkerGroups is EXPECTED_WORKER_GROUPS on both planes: a blank entry
// and a duplicate included.
const venueWorkerGroups = "ops, sync,, heavy ,ops"

func venueGroupList() []string {
	var out []string
	for _, group := range strings.Split(venueWorkerGroups, ",") {
		if group = strings.TrimSpace(group); group != "" {
			out = append(out, group)
		}
	}
	return out
}

// normalizeRuled blanks values that differ by decision or by construction,
// not by defect: the Celery leg of /health/workers (the Go api
// reports "retired"; Python inspects its broker), a random ingestion id,
// the build version and the report time.
func normalizeRuled(body string) string {
	for _, field := range []string{`"celery":"`, `"ingestion_id":"`, `"version":"`, `"collected_at":"`} {
		for start := 0; ; {
			index := strings.Index(body[start:], field)
			if index < 0 {
				break
			}
			valueStart := start + index + len(field)
			end := strings.Index(body[valueStart:], `"`)
			if end < 0 {
				break
			}
			body = body[:valueStart] + "<ruled>" + body[valueStart+end:]
			start = valueStart + len("<ruled>")
		}
	}
	return normalizeCounts(body)
}

// normalizeCounts blanks /telemetry/report's seven totals: Go counts per
// table where Python's query multiplies the tables (ruled); the Go values
// are checked against direct counts instead.
func normalizeCounts(body string) string {
	for _, field := range []string{"total_organizations", "active_organizations", "total_users", "active_users",
		"total_repos", "total_sync_configs", "active_syncs_24h"} {
		key := `"` + field + `":`
		if index := strings.Index(body, key); index >= 0 {
			start := index + len(key)
			for start < len(body) && body[start] == ' ' {
				start++
			}
			end := start
			for end < len(body) && body[end] >= '0' && body[end] <= '9' {
				end++
			}
			body = body[:start] + `"<count>"` + body[end:]
		}
	}
	return body
}

// sentReports records the bodies POSTed to the TELEMETRY_ENDPOINT stand-in,
// by path (/py or /go).
type sentReports struct {
	mu     sync.Mutex
	byPath map[string][]string
}

func (s *sentReports) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	s.mu.Lock()
	if s.byPath == nil {
		s.byPath = map[string][]string{}
	}
	s.byPath[r.URL.Path] = append(s.byPath[r.URL.Path], normalizeRuled(string(raw)))
	s.mu.Unlock()
	w.WriteHeader(http.StatusAccepted)
}

func (s *sentReports) bodies(path string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.byPath[path], " | ")
}

// assertPerTableCounts checks /telemetry/report's totals against per-table
// counts read directly (the ruled non-parity with Python's cross product).
func assertPerTableCounts(t *testing.T, ctx context.Context, uri, body string) {
	t.Helper()
	var report map[string]any
	if err := json.Unmarshal([]byte(body), &report); err != nil {
		t.Fatalf("report body: %v", err)
	}
	pool, err := pgxpool.New(ctx, uri)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	for field, query := range map[string]string{
		"total_organizations":  `SELECT count(*) FROM organizations`,
		"total_users":          `SELECT count(*) FROM users`,
		"active_users":         `SELECT count(*) FROM users WHERE is_active`,
		"total_sync_configs":   `SELECT count(*) FROM sync_configurations`,
		"active_organizations": `SELECT count(*) FROM organizations WHERE is_active`,
		"total_repos":          `SELECT 0::bigint`, // ruled: repositories live in ClickHouse
		"active_syncs_24h":     `SELECT count(*) FROM sync_configurations WHERE is_active AND last_sync_at >= now() - interval '24 hours'`,
	} {
		var want int64
		if err := pool.QueryRow(ctx, query).Scan(&want); err != nil {
			t.Fatal(err)
		}
		got, ok := report[field].(float64)
		if !ok {
			t.Errorf("report %s = %v, want a number", field, report[field])
			continue
		}
		if int64(got) != want {
			t.Errorf("report %s = %v, want the per-table count %d", field, report[field], want)
		}
	}
}

// compareCHRows is compareRows' ClickHouse sibling (CHAOS-6310): each
// plane has its own ClickHouse database (venue.PythonClickHouseDB /
// venue.GoClickHouseDB), never a shared one, for the same reason the
// Postgres pair is two databases -- comparing state one plane's writes
// could otherwise corrupt for the other.
func compareCHRows(t *testing.T, ctx context.Context, golden *venueoracle.Golden, venue *venueoracle.Venue, receipt *strings.Builder, name, query string) {
	t.Helper()
	goRows := venueoracle.CHRows(t, ctx, venue.AdminClickHouseURI(t, venue.GoClickHouseDB), query)
	pyRows := golden.CompareRows(t, name, goRows)
	if pyRows == "" {
		t.Errorf("%s after the writes are empty", name)
	}
	fmt.Fprintf(receipt, "%s rows after writes: %s\n", name, venueoracle.Mark(pyRows == goRows && pyRows != ""))
}

// teamsRuling retired the Python reference of the teams and identities admin
// routes: team ids carry a provider prefix (custom: for an admin team), a
// bare id resolves to its one holder for a read and a write (two holders are
// a 409), and team_uuid derives from the id. The rule tests in
// internal/api/teamsidentity and internal/providersync own that contract;
// the pin shows any change in Go's answers.
const teamsRuling = "chris D5685/D5711/D5712/D5714/D5717 (team id carry, CHAOS-8939/CHAOS-8940); pm 11-18 (pending-changes honours team_id, CHAOS-6426; a bare id with two holders answers 409, so the filtered-to-qa row is pinned at 409)"

// productTelemetryRuling retired the Python reference of ten product-telemetry
// intake requests: the intake now bounds payload keys and string values, drops
// only the event that breaks a rule, and bounds the org hash that names the
// stream key (CHAOS-10945; stricter than Python, D6129). The rule tests in
// internal/api/producttelemetry own that contract.
const productTelemetryRuling = "CHAOS-10945 intake value rules, stricter than Python (D6129)"

// telemetryOptInRuling retired the Python reference of two telemetry opt-in requests: a plain member may no longer write
// the org-wide setting (CHAOS-13591).
const telemetryOptInRuling = "CHAOS-13591 (acp ruling: telemetry opt-in/opt-out need org admin or owner; venue golden gets 2 expected DIFFs)"

// loneSurrogateRuling names the 3 product-telemetry requests whose answer moved to 422 string_unicode when go-api
// began refusing a lone surrogate at the request body boundary (CHAOS-12282; legacy Python kept it or answered 500).
const loneSurrogateRuling = "CHAOS-12282 lone surrogate refused at the go-api body boundary: 422 string_unicode (deliberate departure: legacy kept it or answered 500)"

// protectedRoutesPinRuling is the one line the pin file states: all rulings.
const protectedRoutesPinRuling = teamsRuling + "; " + productTelemetryRuling + "; " + telemetryOptInRuling + "; " + loneSurrogateRuling

// retiredTelemetryOptInRequests are the requests whose answer moved from 200 to 403 under telemetryOptInRuling.
var retiredTelemetryOptInRequests = map[string]bool{"tel: opt-in member": true, "tel: opt-in again": true}

// retiredProductTelemetryRequests are the requests the intake's value rules
// answer differently from the frozen Python plane.
var retiredProductTelemetryRequests = map[string]bool{
	"pt: valid anonymous":               true,
	"pt: valid org hash + names":        true,
	"pt: empty org hash":                true,
	"pt: ts forms":                      true,
	"pt: nan payload":                   true,
	"pt: lone surrogate payload":        true,
	"pt: lone surrogate org hash":       true,
	"pt: lone surrogate org hash snake": true,
	"pt: paired surrogate org hash":     true,
	"pt: wrong types":                   true,
}

// retiredProtectedRequest reports a request whose Python reference a ruling
// retired: the teams and identities admin groups and the product-telemetry
// intake requests above.
func retiredProtectedRequest(request venueoracle.Request) bool {
	return retiredTeamsRequest(request) || retiredProductTelemetryRequests[request.Name] || retiredTelemetryOptInRequests[request.Name]
}

// retiredTeamsRequest reports a request of the teams and identities admin
// groups.
func retiredTeamsRequest(request venueoracle.Request) bool {
	for _, group := range []string{"teams:", "teams import:", "identities:", "drift:", "members:"} {
		if strings.HasPrefix(request.Name, group) {
			return true
		}
	}
	return false
}

// pinCHRows is compareCHRows for a table the retired routes write: Go's rows
// are pinned and the frozen Python snapshot is retired.
func pinCHRows(t *testing.T, ctx context.Context, golden *venueoracle.Golden, pin *venueoracle.GoPin, venue *venueoracle.Venue, receipt *strings.Builder, name, query string) {
	t.Helper()
	goRows := golden.Project(t, venueoracle.Response{Body: venueoracle.CHRows(t, ctx, venue.AdminClickHouseURI(t, venue.GoClickHouseDB), query)}).Body
	golden.RetireRows(t, name, teamsRuling)
	if goRows == "" {
		t.Errorf("%s after the writes are empty", name)
	}
	fmt.Fprintf(receipt, "%s rows after writes: %s\n", name, pinMark(pin.Check(t, name+" rows", goRows)))
}

func pinMark(same bool) string {
	if same {
		return "PINNED"
	}
	return "PIN-DIFF"
}

// licensingEntitlementsPath is the licensing entitlements route the "ent:" requests read.
const licensingEntitlementsPath = "/api/v1/licensing/entitlements/"

// planAcrTiers mark an entitlements answer for a team or enterprise plan. agent_context_runtime comes with those plans
// (owner rule "paid plans only"), where the frozen Python build answered it false as an explicit-purchase feature. Such
// a Go answer must hold it true (Inspect) and the frozen one false (checked before Diff); the comparison then reads the
// Go value as false, and every other answer compares as it is.
var planAcrTiers = []string{`"tier":"team"`, `"tier":"enterprise"`}

func planAcrEntitlement(request venueoracle.Request, body string) bool {
	if !strings.HasPrefix(request.Path, licensingEntitlementsPath) {
		return false
	}
	for _, tier := range planAcrTiers {
		if strings.Contains(body, tier) {
			return true
		}
	}
	return false
}

func normalizeProtected(request venueoracle.Request, body string) string {
	if planAcrEntitlement(request, body) {
		body = strings.Replace(body, `"agent_context_runtime":true`, `"agent_context_runtime":false`, 1)
	}
	body = normalizeRuled(body)
	body = timestampFieldPattern.ReplaceAllString(body, `"$1":"<time>"`)
	body = importedDiscoveredAtPattern.ReplaceAllString(body, `"discovered_at":"<time>"`)
	return body
}

// soloTeamRequests create a team with one holder and a project key, then run
// the infer, drift approve and dismiss, and member confirm happy paths on it
// (its drift rows are seeded by seedDriftReview).
func soloTeamRequests(tokens map[string]string) []venueoracle.Request {
	headers := map[string]string{"Authorization": "Bearer " + tokens["admin"], "Content-Type": "application/json"}
	get := map[string]string{"Authorization": "Bearer " + tokens["admin"]}
	teams := "/api/v1/admin/teams"
	return []venueoracle.Request{
		{Name: "solo: create a team with a project key", Method: "POST", Path: teams, Headers: headers,
			Body: venueoracle.B64(`{"team_id":"solo","name":"Solo","project_keys":["design"]}`)},
		{Name: "solo: infer members from its project key", Method: "GET", Path: teams + "/solo/infer-members?credential_name=jira-ok", Headers: get},
		{Name: "solo: approve a name change", Method: "POST", Path: teams + "/solo/approve-changes", Headers: headers,
			Body: venueoracle.B64(`{"change_ids":["c-name-solo"]}`)},
		{Name: "solo: dismiss a description change", Method: "POST", Path: teams + "/solo/dismiss-changes", Headers: headers,
			Body: venueoracle.B64(`{"change_ids":["c-desc-solo"]}`)},
		{Name: "solo: get after the decisions", Method: "GET", Path: teams + "/solo", Headers: get},
		{Name: "solo: confirm a new member", Method: "POST", Path: teams + "/solo/confirm-members", Headers: headers,
			Body: venueoracle.B64(`{"team_id":"solo","links":[{"provider_identity":"sol-gh","provider":"github","canonical_id":"sol","action":"create"}]}`)},
	}
}

// publicRowRuling retires the Python answer of a request to a public row (no accepted credential class) that names a
// stranger org in X-Org-Id.
const publicRowRuling = "a public row verifies no bearer, so OrgScope (policy/scope.go:128) sees an anonymous caller and does not check X-Org-Id; the row serves no org data and the telemetry POST is the anonymous stream; prod behaves so today"

// protectedPublicRetired are the requests publicRowRuling retired.
var protectedPublicRetired = map[string]bool{"probe: GET /health stranger org": true, "probe: GET /ready stranger org": true,
	"probe: GET /health/workers stranger org": true, "pt: stranger org header": true}

const (
	protectedPublicPinSHA256 = "dd35f8f365cec8af4b488d59adcc511ef3dccaf1240f86f9d7464ec3c6d6f27f"
)
