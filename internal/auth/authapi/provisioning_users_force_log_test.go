package authapi

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/full-chaos/dev-health-ops/internal/auth/identity"
	"github.com/full-chaos/dev-health-ops/internal/auth/requestid"
	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
	"github.com/full-chaos/dev-health-ops/internal/storage/postgres/authschema"
)

// forceDeleteLine runs a force delete whose erase answers result through the user-admin routes built over the
// production logger (logging.NewJSON at Info, its redactor included) and returns the count line it wrote.
func forceDeleteLine(t *testing.T, result identity.AdminForceDeleteResult) map[string]any {
	t.Helper()
	f := newUsersAdminFixture(t)
	f.usersAdmin.forceResult = &result
	var logs bytes.Buffer
	routes, err := UsersAdminRoutes(ProvisioningDeps{Users: f.users, Reader: noRows{}, Organizations: f.orgs,
		ProfileRows:      docWithRows(t, append([]string{PatternOrgRename}, usersAdminPaths...)...),
		UsersAdminStores: UsersAdminStores{UsersAdmin: f.usersAdmin, PlatformRoles: f.roles}, Workload: f.w.workload,
		Logger: logging.NewJSON(&logs, slog.LevelInfo),
		Meter:  sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader())).Meter("test")})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	for _, route := range routes {
		mux.Handle(route.Method+" "+route.Pattern, requestid.Middleware(route.Handler))
	}
	header, _ := f.w.mint("workload+jwt", nil)
	request := httptest.NewRequest(http.MethodPost, usersDeletePath, strings.NewReader(forceBody(f)))
	for k, v := range header {
		request.Header.Set(k, v)
	}
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("force delete: %d %s, want 200", response.Code, response.Body)
	}
	var found []map[string]any
	for _, raw := range strings.Split(logs.String(), "\n") {
		var line map[string]any
		if json.Unmarshal([]byte(raw), &line) == nil && line["msg"] == "users force delete erased the user" {
			found = append(found, line)
		}
	}
	if len(found) != 1 {
		t.Fatalf("count lines at Info %v, want one; log: %s", found, logs.String())
	}
	return found[0]
}

// The production logger keeps the four counts as numbers under their documented keys: a key with a protected word
// (impersonation_sessions holds "session") would be written as [REDACTED].
func TestUsersForceDeleteLogsTheCountsThroughTheProductionLogger(t *testing.T) {
	t.Parallel()
	line := forceDeleteLine(t, identity.AdminForceDeleteResult{WasActive: true, NulledByErase: []identity.NulledColumn{
		{Table: "billing_audit_log", Column: "actor_id", Rows: 1},
		{Table: "impersonation_sessions", Column: "admin_user_id", Rows: 2},
		{Table: "impersonation_sessions", Column: "target_user_id", Rows: 3},
		{Table: "refunds", Column: "initiated_by", Rows: 4},
	}})
	want := map[string]any{"billing_audit_log.actor_id": float64(1), "impersonation.admin_user_id": float64(2),
		"impersonation.target_user_id": float64(3), "refunds.initiated_by": float64(4)}
	if line["level"] != "INFO" || line["rows_nulled_by_erase"] != float64(10) || !reflect.DeepEqual(line["nulled_by_erase"], want) {
		t.Errorf("count line %v, want level INFO, rows_nulled_by_erase 10 and nulled_by_erase %v", line, want)
	}
}

// Every column the erase sets to NULL has a log key that the production logger keeps: each column gets its own
// count (1, 2, ...), and the line must carry each count as a number under a key that is not protected. A column with
// no key, or with a key the redactor hides, fails here by its name.
func TestEveryErasedColumnHasALogKeyTheProductionLoggerKeeps(t *testing.T) {
	t.Parallel()
	columns := authschema.UserEraseNullColumns()
	result := identity.AdminForceDeleteResult{WasActive: true}
	byCount := map[float64]string{}
	for i, c := range columns {
		result.NulledByErase = append(result.NulledByErase, identity.NulledColumn{Table: c.Table, Column: c.Column, Rows: int64(i + 1)})
		byCount[float64(i+1)] = c.Table + "." + c.Column
	}
	nulled, _ := forceDeleteLine(t, result)["nulled_by_erase"].(map[string]any)
	logged := map[float64]bool{}
	for key, value := range nulled {
		count, ok := value.(float64)
		if !ok || key == "" || logging.ProtectedKey(key) {
			t.Errorf("log key %q = %v: no key, or the production logger hides it", key, value)
			continue
		}
		logged[count] = true
	}
	for count, column := range byCount {
		if !logged[count] {
			t.Errorf("column %s: no count under a kept log key", column)
		}
		if nulledLogKeys[column] == "" {
			t.Errorf("column %s: no entry in nulledLogKeys", column)
		}
	}
	if len(nulled) != len(columns) {
		t.Errorf("nulled_by_erase has %d keys %v, want one per erased column (%d)", len(nulled), nulled, len(columns))
	}
}
