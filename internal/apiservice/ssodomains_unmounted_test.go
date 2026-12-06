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

	"github.com/full-chaos/dev-health-ops/internal/api/billing"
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
	routesByListener := controlRoutes(switchOff)
	probes := []struct{ method, path string }{
		{http.MethodGet, "/api/v1/auth/sso/domains"},
		{http.MethodPost, "/api/v1/auth/sso/domains"},
		{http.MethodPost, "/api/v1/auth/sso/domains/corp.example.test/verify"},
		{http.MethodDelete, "/api/v1/auth/sso/domains/corp.example.test"},
	}
	for _, name := range listenerNames(listeners) {
		handler, control := listeners[name], controls[name]
		if failure := controlFailure(t, handler, logs, control, routesByListener[name]); failure != "" {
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

// controlRoutes is each listener's route list as the static arm reads it: the builders configureWith mounts (Routes,
// InternalRoutes, billing.EdgeRoutes) over the given Deps; nil for the operator listener (status-only, see controlFailure).
func controlRoutes(deps Deps) map[string][]httpapi.Route {
	return map[string][]httpapi.Route{
		"api-http":          Routes(deps, quietLogger()),
		"internal-http":     InternalRoutes(deps, quietLogger()),
		"billing-edge-http": billing.EdgeRoutes(billing.Deps{Pool: deps.Pool, Logger: quietLogger()}),
		"operator":          nil,
	}
}

// ssoUnmountedAPIControl is the api listener's control: an anonymous GET of the SSO provider list.
var ssoUnmountedAPIControl = listenerControl{http.MethodGet, "/api/v1/auth/sso/providers", http.StatusUnauthorized, "/api/v1/auth/sso/providers"}

// controlFailure checks one listener control and returns "" when it holds, else the failure text. Every listener: the
// control request answers the control's status via the control's access-log route. An httpapi listener (routes, its own
// route list, non-nil) also passes controlStaticArm and controlLiveArm, so a control that only reaches its handler through
// a MethodFallback route fails. The operator listener (health.NewServer: its own ServeMux, no httpapi routes and no
// MethodFallback) is checked by status only.
func controlFailure(t *testing.T, handler http.Handler, logs *syncBuffer, control listenerControl, routes []httpapi.Route) string {
	t.Helper()
	var failures []string
	status, _, route := serveUnmountProbe(t, handler, logs, control.method, control.path)
	if status != control.status || route != control.route {
		failures = append(failures, fmt.Sprintf("control %s %s answered %d via route %q, want %d via route %q (a 405 fallback or a missing route measures nothing)",
			control.method, control.path, status, route, control.status, control.route))
	}
	if routes != nil {
		for _, failure := range []string{controlStaticArm(routes, control), controlLiveArm(t, handler, logs, control)} {
			if failure != "" {
				failures = append(failures, failure)
			}
		}
	}
	return strings.Join(failures, "; ")
}

// controlStaticArm: the listener's own route list registers the control method on the control pattern (its access-log
// route), and the pattern's first route has no MethodFallback (that route would take the control method unregistered).
func controlStaticArm(routes []httpapi.Route, control listenerControl) string {
	registered, first := false, -1
	for index, route := range routes {
		if route.Pattern != control.route {
			continue
		}
		if first < 0 {
			first = index
		}
		if route.Method == control.method {
			registered = true
		}
	}
	switch {
	case first < 0:
		return fmt.Sprintf("static: no route of the listener has the control pattern %s", control.route)
	case !registered:
		return fmt.Sprintf("static: the listener registers no %s %s route", control.method, control.route)
	case routes[first].MethodFallback:
		return fmt.Sprintf("static: the first route of %s (%s) has MethodFallback", control.route, routes[first].Method)
	}
	return ""
}

// controlLiveArm: a method no route registers (CUSTOM) on the control path gets the router's own 405: an Allow header
// that lists the control method, the body {"detail":"Method Not Allowed"}, and the control's access-log route.
func controlLiveArm(t *testing.T, handler http.Handler, logs *syncBuffer, control listenerControl) string {
	t.Helper()
	logs.Reset()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest("CUSTOM", control.path, strings.NewReader("{}")))
	allow, body, route := recorder.Header().Get("Allow"), strings.TrimSpace(recorder.Body.String()), accessRoute(logs)
	allowed := false
	for _, method := range strings.Split(allow, ",") {
		if strings.TrimSpace(method) == control.method {
			allowed = true
		}
	}
	if recorder.Code != http.StatusMethodNotAllowed || !allowed || body != notAllowedBody || route != control.route {
		return fmt.Sprintf("live: CUSTOM %s answered %d Allow %q body %s via route %q, want the router's own 405 with Allow listing %s, body %s, via route %q",
			control.path, recorder.Code, allow, body, route, control.method, notAllowedBody, control.route)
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
	if handler, logs := build(routes); controlFailure(t, handler, logs, control, routes) != "" {
		t.Fatalf("the unplanted api listener fails its own control: %s", controlFailure(t, handler, logs, control, routes))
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
	static, live := controlStaticArm(planted, control), controlLiveArm(t, handler, logs, control)
	failure := controlFailure(t, handler, logs, control, planted)
	if failure == "" || static == "" || live == "" {
		status, _, route := serveUnmountProbe(t, handler, logs, control.method, control.path)
		t.Errorf("the control check must catch the MethodFallback plant by each arm alone (%s %s answered %d via route %q): static arm %q, live arm %q, whole check %q",
			control.method, control.path, status, route, static, live, failure)
	}
	t.Logf("the MethodFallback plant is caught by the static arm (%s) and by the live arm (%s)", static, live)
}

// assembledRoutes runs configureWith as startupListeners does and returns each httpapi listener's route list built by the
// calls configureWith makes, over the Deps value it mounts them from: its adjust hook keeps a pointer to that value, which
// after configureWith returns is the one Routes, InternalRoutes and billing.EdgeRoutes received.
func assembledRoutes(t *testing.T) map[string][]httpapi.Route {
	t.Helper()
	ownedUsersProxies(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg := reachableDatabase(config.Config{APIAddress: "127.0.0.1:0", APIInternalAddress: "127.0.0.1:0", APIBillingEdgeAddress: "127.0.0.1:0"})
	var assembled *Deps
	components, err := configureWith(ctx, cfg, health.NewRegistry(time.Second), quietLogger(), func(deps *Deps) { assembled = deps })
	t.Cleanup(func() {
		for index := len(components) - 1; index >= 0; index-- {
			_ = components[index].Shutdown(context.Background())
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if assembled == nil {
		t.Fatal("configureWith did not call adjust")
	}
	deps := *assembled
	return map[string][]httpapi.Route{
		"api-http":      Routes(deps, quietLogger()),
		"internal-http": InternalRoutes(deps, quietLogger()),
		"billing-edge-http": billing.EdgeRoutes(billing.Deps{
			Pool: deps.Pool, Stripe: deps.Stripe, Config: deps.BillingConfig, Logger: quietLogger(),
			WebhookSecret: deps.StripeWebhookSecret, LicensePrivateKey: deps.LicensePrivateKey, StripeKey: deps.StripeSecretKey, Producer: deps.Producer,
			PlatformRoles: deps.platformRoles(), TierIntents: deps.TierIntents,
		}),
	}
}

// controlRouteKeys lists routes as "METHOD pattern" (+ " fallback" for a MethodFallback route), sorted.
func controlRouteKeys(routes []httpapi.Route) []string {
	out := make([]string, 0, len(routes))
	for _, route := range routes {
		key := route.Method + " " + route.Pattern
		if route.MethodFallback {
			key += " fallback"
		}
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

// TestSSOUnmountedStaticArmReadsStartupRoutes: the route list the real cell gives the static arm for each httpapi listener
// must be the one the startup assembly mounts on that listener (same routes, same MethodFallback flags).
func TestSSOUnmountedStaticArmReadsStartupRoutes(t *testing.T) {
	switchOff := mountedDeps(t, nil)
	switchOff.SSODomains = nil
	read, startup := controlRoutes(switchOff), assembledRoutes(t)
	for _, name := range []string{"api-http", "internal-http", "billing-edge-http"} {
		got, want := controlRouteKeys(read[name]), controlRouteKeys(startup[name])
		if strings.Join(got, "\n") == strings.Join(want, "\n") {
			continue
		}
		in := map[string]bool{}
		for _, key := range want {
			in[key] = true
		}
		var only []string
		for _, key := range got {
			if !in[key] {
				only = append(only, key)
			}
		}
		t.Errorf("%s: the static arm reads %d routes, startup mounts %d; %d only in the list the static arm reads (first: %q)",
			name, len(got), len(want), len(only), strings.Join(append(only, "")[:1], ""))
	}
}

// apiPlants builds the api listener as methodRoutes does and two plants of its control route: the GET route of the
// control pattern becomes POST with MethodFallback in place and the pattern's POST route is dropped; in mimic the moved
// route's handler answers CUSTOM with the router's own 405 (Allow, envelope, route), in plain it is unchanged.
func apiPlants(t *testing.T) (routes, mimic, plain []httpapi.Route, build func([]httpapi.Route) (http.Handler, *syncBuffer)) {
	t.Helper()
	auth, err := policy.NewAuthenticator(newProbeStore(), quietLogger())
	if err != nil {
		t.Fatal(err)
	}
	routes = Routes(Deps{Pool: &pgxpool.Pool{}, Guard: policy.NewGuard(auth, quietLogger()), Auth: auth}, quietLogger())
	control := ssoUnmountedAPIControl
	for _, route := range routes {
		switch {
		case route.Pattern == control.path && route.Method == http.MethodGet:
			original := route.Handler
			route.Method, route.MethodFallback = http.MethodPost, true
			plain = append(plain, route)
			route.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == "CUSTOM" {
					w.Header().Set("Allow", "GET, POST")
					WriteError(w, r, httpapi.CodeMethodNotAllowed)
					return
				}
				original.ServeHTTP(w, r)
			})
			mimic = append(mimic, route)
		case route.Pattern == control.path && route.Method == http.MethodPost:
		default:
			mimic, plain = append(mimic, route), append(plain, route)
		}
	}
	if len(mimic) != len(routes)-1 || len(plain) != len(routes)-1 {
		t.Fatalf("the plants hold %d and %d routes, want %d", len(mimic), len(plain), len(routes)-1)
	}
	build = func(routes []httpapi.Route) (http.Handler, *syncBuffer) {
		t.Helper()
		logs := &syncBuffer{}
		server, err := NewServer(apiTestConfig(), slog.New(slog.NewJSONHandler(logs, nil)), routes, policy.NewScope(auth, quietLogger()).Layers()...)
		if err != nil {
			t.Fatal(err)
		}
		return server.Handler(), logs
	}
	return routes, mimic, plain, build
}

// fallback405 is a listener with one MethodFallback route on /zz/control whose handler answers every method with 405, the
// given Allow header and body; its control is fallback405Control.
func fallback405(t *testing.T, allow, body string) (http.Handler, *syncBuffer) {
	t.Helper()
	logs := &syncBuffer{}
	cfg := apiTestConfig()
	cfg.APIBillingEdgeAddress = "127.0.0.1:0"
	server, err := NewEdgeServer(cfg, slog.New(slog.NewJSONHandler(logs, nil)), []httpapi.Route{{Method: http.MethodGet, Pattern: "/zz/control", MethodFallback: true,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if allow != "" {
				w.Header().Set("Allow", allow)
			}
			w.WriteHeader(http.StatusMethodNotAllowed)
			_, _ = w.Write([]byte(body))
		})}})
	if err != nil {
		t.Fatal(err)
	}
	return server.Handler(), logs
}

var fallback405Control = listenerControl{http.MethodGet, "/zz/control", http.StatusMethodNotAllowed, "/zz/control"}

// TestSSOUnmountedControlCatchesFallbackHandler405: a MethodFallback handler that answers CUSTOM with the router's own 405
// (the same writer, Allow and route) must fail the control check of the listener it is planted in, with the route list
// the real cell would read for that listener.
func TestSSOUnmountedControlCatchesFallbackHandler405(t *testing.T) {
	routes, mimic, _, build := apiPlants(t)
	handler, logs := build(mimic)
	if failure := controlFailure(t, handler, logs, ssoUnmountedAPIControl, routes); failure == "" {
		t.Errorf("the control check passed a MethodFallback handler that writes the router's 405 itself (live arm alone: %q)",
			controlLiveArm(t, handler, logs, ssoUnmountedAPIControl))
	}
}

// TestSSOUnmountedControlRefusesMissingInputs: a missing route list for an httpapi listener, empty control fields and an
// empty Allow token must each fail the check, never pass it.
func TestSSOUnmountedControlRefusesMissingInputs(t *testing.T) {
	_, _, plain, build := apiPlants(t)
	t.Run("no route list for an httpapi listener", func(t *testing.T) {
		handler, logs := build(plain)
		if failure := controlFailure(t, handler, logs, ssoUnmountedAPIControl, nil); failure == "" {
			t.Error("a nil route list for an httpapi listener control skipped both arms")
		}
	})
	t.Run("empty control fields", func(t *testing.T) {
		if failure := controlStaticArm([]httpapi.Route{{}}, listenerControl{}); failure == "" {
			t.Error("the static arm matched an empty control to an empty route")
		}
	})
	t.Run("empty Allow token for a control with no method", func(t *testing.T) {
		handler, logs := fallback405(t, "", notAllowedBody)
		control := fallback405Control
		control.method = ""
		if failure := controlLiveArm(t, handler, logs, control); failure == "" {
			t.Error("the live arm matched an empty Allow token to an empty control method")
		}
	})
}

// TestSSOUnmountedLiveArmComparesRawBody: the live arm takes the router's 405 body byte for byte; one byte more fails it.
func TestSSOUnmountedLiveArmComparesRawBody(t *testing.T) {
	handler, logs := fallback405(t, http.MethodGet, notAllowedBody)
	if failure := controlLiveArm(t, handler, logs, fallback405Control); failure != "" {
		t.Fatalf("the exact body is refused: %s", failure)
	}
	for _, extra := range []string{"\n", " "} {
		handler, logs = fallback405(t, http.MethodGet, notAllowedBody+extra)
		if failure := controlLiveArm(t, handler, logs, fallback405Control); failure == "" {
			t.Errorf("the live arm accepted the 405 body with %q appended", extra)
		}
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
	return recorder.Code, strings.TrimSpace(recorder.Body.String()), accessRoute(logs)
}

// accessRoute is the route of the last access-log line in logs ("" when there is none).
func accessRoute(logs *syncBuffer) string {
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
	return route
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
