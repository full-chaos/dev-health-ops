package apiservice

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/constant"
	"go/types"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/tools/go/packages"

	"github.com/full-chaos/dev-health-ops/internal/api/policy"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/moduleroot"
)

// With AUTH_SSO_DOMAIN_PROOFS off on go-api no SSO domain proof client is built, so sso.Routes gets a nil Domains and the
// four domain proof routes are not registered on any listener: every path answers what it answers without them.
//
// The listeners are the ones startup assembles: configureWith's components (public, internal, billing-edge, built through
// the intake gate and the scope middlewares) and shell.Execute's operator server. Each listener has a pinned control that
// must reach its own route with its exact status, and every domain probe must get the listener's own no-route answer.
func TestSSODomainRoutesAreNotMountedWithTheSwitchOff(t *testing.T) {
	switchOff := mountedDeps(t, nil)
	switchOff.SSODomains = nil
	for _, route := range append(Routes(switchOff, quietLogger()), InternalRoutes(switchOff, quietLogger())...) {
		if strings.Contains(route.Pattern, "/sso/domains") {
			t.Errorf("%s %s is registered with the switch off", route.Method, route.Pattern)
		}
	}
	sites, domainValues := listenerTypedCensus(t)
	if got, want := strings.Join(sites, ","), "apiservice.NewEdgeServer,apiservice.NewInternalServer,apiservice.newServer,shell.Execute"; got != want {
		t.Fatalf("the HTTP server constructor sites are %s, want %s: assemble and probe the new listener too", got, want)
	}
	// The route literals of the switch-gated sso.Routes block and the auth-service client paths are the only "sso/domains"
	// values in go-api; one anywhere else is a route no fixed probe would reach.
	if got, want := strings.Join(domainValues, "\n"), strings.Join(goAPIDomainValues, "\n"); got != want {
		t.Errorf("the go-api \"sso/domains\" constant values are:\n%s\nwant:\n%s", got, want)
	}

	logs := &syncBuffer{}
	listeners := startupListeners(t, slog.New(slog.NewJSONHandler(logs, nil)))
	controls := map[string]listenerControl{
		"api-http":          ssoUnmountedAPIControl,
		"internal-http":     {http.MethodGet, "/api/v1/internal/acr/health", http.StatusUnauthorized, "/api/v1/internal/acr/health"},
		"billing-edge-http": {http.MethodPost, "/api/v1/billing/webhooks/stripe", http.StatusBadRequest, "/api/v1/billing/webhooks/stripe"},
		"operator":          {http.MethodGet, "/healthz", http.StatusOK, ""},
	}
	if got, want := strings.Join(listenerNames(listeners), ","), strings.Join(listenerNames(controls), ","); got != want {
		t.Fatalf("startup assembled the listeners %s; this cell has controls for %s", got, want)
	}
	probes := []struct{ method, path string }{
		{http.MethodGet, "/api/v1/auth/sso/domains"},
		{http.MethodPost, "/api/v1/auth/sso/domains"},
		{http.MethodPost, "/api/v1/auth/sso/domains/corp.example.test/verify"},
		{http.MethodDelete, "/api/v1/auth/sso/domains/corp.example.test"},
	}
	for _, name := range listenerNames(listeners) {
		handler, control := listeners[name], controls[name]
		if failure := controlFailure(t, handler, logs, control); failure != "" {
			t.Errorf("%s: %s", name, failure)
		}
		for _, probe := range probes {
			wantStatus, wantBody, _ := serveUnmountProbe(t, handler, logs, probe.method, strings.Replace(probe.path, "/sso/domains", "/sso/zz-unmounted-14968", 1))
			gotStatus, gotBody, gotRoute := serveUnmountProbe(t, handler, logs, probe.method, probe.path)
			if gotStatus != wantStatus || gotBody != wantBody || (name != "operator" && gotRoute != httpapi.UnmatchedRoute) {
				t.Errorf("%s: %s %s answered %d via route %q, want the listener's no-route answer %d via %q; the SSO domain proof routes must stay unmounted until their switch and rows land",
					name, probe.method, probe.path, gotStatus, gotRoute, wantStatus, httpapi.UnmatchedRoute)
			}
		}
	}
}

var goAPIDomainValues = []string{
	"internal/api/authprovision/ssodomain.go: /internal/v1/sso/domains/delete x2",
	"internal/api/authprovision/ssodomain.go: /internal/v1/sso/domains/issue x2",
	"internal/api/authprovision/ssodomain.go: /internal/v1/sso/domains/list x2",
	"internal/api/authprovision/ssodomain.go: /internal/v1/sso/domains/verify x2",
	"internal/api/sso/sso.go: /sso/domains x2",
	"internal/api/sso/sso.go: /sso/domains/{domain} x1",
	"internal/api/sso/sso.go: /sso/domains/{domain}/verify x1",
}

type listenerControl struct {
	method, path string
	status       int
	route        string
}

// ssoUnmountedAPIControl is the api listener's control: an anonymous GET of the SSO provider list.
var ssoUnmountedAPIControl = listenerControl{http.MethodGet, "/api/v1/auth/sso/providers", http.StatusUnauthorized, "/api/v1/auth/sso/providers"}

// controlFailure checks one listener control: the control request must answer the control's status via the control's
// access-log route. It returns "" when the control holds, else the failure text.
func controlFailure(t *testing.T, handler http.Handler, logs *syncBuffer, control listenerControl) string {
	t.Helper()
	status, _, route := serveUnmountProbe(t, handler, logs, control.method, control.path)
	if status != control.status || route != control.route {
		return fmt.Sprintf("control %s %s answered %d via route %q, want %d via route %q (a 405 fallback or a missing route measures nothing)",
			control.method, control.path, status, route, control.status, control.route)
	}
	return ""
}

// TestSSOUnmountedControlCatchesMethodFallbackPlant plants the api listener's control route out of its method: the GET
// route of the control pattern is replaced in place (it stays the pattern's first route) by a POST route with
// MethodFallback and the same handler, and the pattern's own POST route is dropped (a pattern registers each method once).
// GET is then no route of the listener; it reaches the handler only through the method fallback. The control check must
// report that listener: a control that still answers through a fallback measures nothing.
func TestSSOUnmountedControlCatchesMethodFallbackPlant(t *testing.T) {
	auth, err := policy.NewAuthenticator(newProbeStore(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	routes := Routes(Deps{Pool: &pgxpool.Pool{}, Guard: policy.NewGuard(auth, quietLogger()), Auth: auth}, quietLogger())
	control := ssoUnmountedAPIControl
	build := func(routes []httpapi.Route) (http.Handler, *syncBuffer) {
		t.Helper()
		logs := &syncBuffer{}
		server, err := NewServer(apiTestConfig(), slog.New(slog.NewJSONHandler(logs, nil)), routes, policy.NewScope(auth, quietLogger()).Layers()...)
		if err != nil {
			t.Fatal(err)
		}
		return server.Handler(), logs
	}
	if handler, logs := build(routes); controlFailure(t, handler, logs, control) != "" {
		t.Fatalf("the unplanted api listener fails its own control: %s", controlFailure(t, handler, logs, control))
	}

	planted, moved, dropped := make([]httpapi.Route, 0, len(routes)), 0, 0
	for _, route := range routes {
		switch {
		case route.Pattern == control.path && route.Method == http.MethodGet:
			route.Method, route.MethodFallback = http.MethodPost, true
			moved++
		case route.Pattern == control.path && route.Method == http.MethodPost:
			dropped++
			continue
		}
		planted = append(planted, route)
	}
	if moved != 1 || dropped != 1 {
		t.Fatalf("the plant moved %d GET and dropped %d POST routes of %s, want 1 and 1", moved, dropped, control.path)
	}
	handler, logs := build(planted)
	if failure := controlFailure(t, handler, logs, control); failure == "" {
		status, _, route := serveUnmountProbe(t, handler, logs, control.method, control.path)
		t.Errorf("the current control check passed a MethodFallback plant: %s %s is no route of the planted api listener (the pattern's first route is POST with MethodFallback), yet it answered %d via route %q and the check reported nothing",
			control.method, control.path, status, route)
	}
}

// startupListeners runs the production assembly (configureWith, every optional listener on) and builds the operator server
// as shell.Execute does; each returned handler is the listener's own.
func startupListeners(t *testing.T, logger *slog.Logger) map[string]http.Handler {
	t.Helper()
	ownedUsersProxies(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	registry := health.NewRegistry(time.Second)
	cfg := reachableDatabase(config.Config{APIAddress: "127.0.0.1:0", APIInternalAddress: "127.0.0.1:0", APIBillingEdgeAddress: "127.0.0.1:0"})
	components, err := configureWith(ctx, cfg, registry, logger, nil)
	t.Cleanup(func() {
		for index := len(components) - 1; index >= 0; index-- {
			_ = components[index].Shutdown(context.Background())
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]http.Handler{}
	for _, component := range components {
		if server, ok := component.(interface {
			Name() string
			Handler() http.Handler
		}); ok {
			out[server.Name()] = server.Handler()
		}
	}
	operator, err := health.NewServer(health.ServerOptions{Address: "127.0.0.1:0", Registry: registry, Service: "api", Version: "test"})
	if err != nil {
		t.Fatal(err)
	}
	out["operator"] = operator.Handler()
	return out
}

// serveUnmountProbe sends one request with no credential; route is the listener's own access-log route for it ("" when it logs none).
func serveUnmountProbe(t *testing.T, handler http.Handler, logs *syncBuffer, method, path string) (int, string, string) {
	t.Helper()
	logs.Reset()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(method, path, strings.NewReader("{}")))
	route := ""
	for _, raw := range bytes.Split(logs.Bytes(), []byte("\n")) {
		var line struct {
			Msg   string `json:"msg"`
			Route string `json:"route"`
		}
		if json.Unmarshal(raw, &line) == nil && line.Msg == "http request" {
			route = line.Route
		}
	}
	return recorder.Code, strings.TrimSpace(recorder.Body.String()), route
}

// goAPIListenerScope is the go-api code the typed census loads: the listener packages, the route areas they mount and the
// shell that builds the operator server.
var goAPIListenerScope = []string{"./internal/apiservice/...", "./internal/api/...", "./internal/platform/shell", "./internal/platform/health", "./internal/auth/httpapi"}

// listenerTypedCensus type-checks goAPIListenerScope (production files only). sites names each function (or package-level
// initializer) that refers to httpapi.NewServer or health.NewServer, by the object the reference resolves to, whatever
// name the file imports the package under. domainValues counts every constant string expression holding "sso/domains"
// (a literal, a constant or a folded concatenation) as "file: value xN".
func listenerTypedCensus(t *testing.T) (sites, domainValues []string) {
	t.Helper()
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := packages.Load(&packages.Config{
		Mode: packages.NeedName | packages.NeedFiles | packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo,
		Dir:  root,
	}, goAPIListenerScope...)
	if err != nil {
		t.Fatal(err)
	}
	constructors := map[string]bool{
		"github.com/full-chaos/dev-health-ops/internal/auth/httpapi.NewServer":    true,
		"github.com/full-chaos/dev-health-ops/internal/platform/health.NewServer": true,
	}
	found, values := map[string]bool{}, map[string]int{}
	for _, pkg := range loaded {
		for _, e := range pkg.Errors {
			t.Fatalf("load %s: %v", pkg.PkgPath, e)
		}
		if pkg.TypesInfo == nil {
			t.Fatalf("load %s: no type information", pkg.PkgPath)
		}
		for expr, tv := range pkg.TypesInfo.Types {
			if tv.Value != nil && tv.Value.Kind() == constant.String && strings.Contains(constant.StringVal(tv.Value), "sso/domains") {
				file, _ := filepath.Rel(root, pkg.Fset.Position(expr.Pos()).Filename)
				values[file+": "+constant.StringVal(tv.Value)]++
			}
		}
		for _, file := range pkg.Syntax {
			for _, decl := range file.Decls {
				site := pkg.Name + ".<package-level>"
				if fn, ok := decl.(*ast.FuncDecl); ok {
					site = pkg.Name + "." + fn.Name.Name
				}
				ast.Inspect(decl, func(n ast.Node) bool {
					if id, ok := n.(*ast.Ident); ok {
						if fn, ok := pkg.TypesInfo.Uses[id].(*types.Func); ok && fn.Pkg() != nil && constructors[fn.Pkg().Path()+"."+fn.Name()] {
							found[site] = true
						}
					}
					return true
				})
			}
		}
	}
	if len(found) == 0 || len(values) == 0 {
		t.Fatalf("the typed census found %d constructor sites and %d domain values: it read nothing", len(found), len(values))
	}
	for _, key := range listenerNames(values) {
		domainValues = append(domainValues, fmt.Sprintf("%s x%d", key, values[key]))
	}
	return listenerNames(found), domainValues
}

func listenerNames[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func (b *syncBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]byte(nil), b.buf.Bytes()...)
}
