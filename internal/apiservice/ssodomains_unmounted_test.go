package apiservice

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/constant"
	"go/printer"
	"go/token"
	"go/types"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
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
	var domainPatterns []string
	for _, route := range Routes(mountedDeps(t, nil), quietLogger()) {
		if strings.Contains(route.Pattern, "/sso/domains") {
			domainPatterns = append(domainPatterns, route.Pattern)
		}
	}
	if len(domainPatterns) != 4 {
		t.Fatalf("the switch-on routes hold %d SSO domain proof patterns %q, want 4", len(domainPatterns), domainPatterns)
	}
	switchOff := mountedDeps(t, nil)
	switchOff.SSODomains = nil
	for _, route := range append(Routes(switchOff, quietLogger()), InternalRoutes(switchOff, quietLogger())...) {
		if strings.Contains(route.Pattern, "/sso/domains") {
			t.Errorf("%s %s is registered with the switch off", route.Method, route.Pattern)
		}
	}
	sites, domainValues, _, valueUses := listenerTypedCensus(t, nil)
	if got, want := strings.Join(sites, ","), ssoUnmountedConstructorSites; got != want {
		t.Fatalf("the HTTP server constructor sites are %s, want %s: assemble and probe the new listener too", got, want)
	}
	for _, use := range valueUses {
		t.Errorf("%s: want each listener constructor and site function called by its own name, so the sites above count every listener", use)
	}
	// The route literals of the switch-gated sso.Routes block and the auth-service client paths are the only "sso/domains"
	// values in go-api; one anywhere else is a route no fixed probe would reach.
	if got, want := strings.Join(domainValues, "\n"), strings.Join(goAPIDomainValues, "\n"); got != want {
		t.Errorf("the go-api \"sso/domains\" constant values are:\n%s\nwant:\n%s", got, want)
	}

	logs := &syncBuffer{}
	listeners, routesByListener := startupListeners(t, slog.New(slog.NewJSONHandler(logs, nil)))
	controls := map[string]listenerControl{
		"api-http":          ssoUnmountedAPIControl,
		"internal-http":     {http.MethodGet, "/api/v1/internal/acr/health", http.StatusUnauthorized, "/api/v1/internal/acr/health"},
		"billing-edge-http": {http.MethodPost, "/api/v1/billing/webhooks/stripe", http.StatusBadRequest, "/api/v1/billing/webhooks/stripe"},
		"operator":          {http.MethodGet, "/healthz", http.StatusOK, ""},
	}
	if got, want := strings.Join(listenerNames(listeners), ","), strings.Join(listenerNames(controls), ","); got != want {
		t.Fatalf("startup assembled the listeners %s; this cell has controls for %s", got, want)
	}
	for _, name := range listenerNames(listeners) {
		if name != "operator" && len(routesByListener[name]) == 0 {
			t.Fatalf("%s: no route list from the startup assembly; an httpapi listener control needs its listener's own routes", name)
		}
	}
	// No registered pattern of any listener may match a path of an SSO domain proof route: each startup route pattern and
	// each of the operator mux's patterns (health.Server.Handler) is unified with each domain pattern, and the joint path is
	// confirmed against both in a fresh http.ServeMux.
	operatorPatterns := []string{"/healthz", "/readyz", "/metrics"}
	patternsByListener := map[string][]string{}
	for _, name := range listenerNames(listeners) {
		patterns := operatorPatterns
		if name != "operator" {
			patterns = nil
			for _, route := range routesByListener[name] {
				patterns = append(patterns, route.Pattern)
			}
		}
		patternsByListener[name] = patterns
	}
	for _, failure := range ssoOverlapFailures(t, patternsByListener, domainPatterns) {
		t.Error(failure)
	}
	probes := []struct{ method, path string }{
		{http.MethodGet, "/api/v1/auth/sso/domains"},
		{http.MethodPost, "/api/v1/auth/sso/domains"},
		{http.MethodPost, "/api/v1/auth/sso/domains/corp.example.test/verify"},
		{http.MethodDelete, "/api/v1/auth/sso/domains/corp.example.test"},
	}
	for _, name := range listenerNames(listeners) {
		handler, control := listeners[name], controls[name]
		if failure := controlFailure(t, handler, logs, control, routesByListener[name], name == "operator"); failure != "" {
			t.Errorf("%s: %s", name, failure)
		}
		unmatched := httpapi.UnmatchedRoute
		if name == "operator" {
			unmatched = ""
			if pattern := operatorPattern(t, handler, control.method, control.path); pattern != control.path {
				t.Errorf("operator: the mux matched control %s %s to pattern %q, want %q", control.method, control.path, pattern, control.path)
			}
		}
		for _, probe := range probes {
			reference := strings.Replace(probe.path, "/sso/domains", "/sso/zz-unmounted-14968", 1)
			wantStatus, wantBody, wantRoute := serveUnmountProbe(t, handler, logs, probe.method, reference)
			gotStatus, gotBody, gotRoute := serveUnmountProbe(t, handler, logs, probe.method, probe.path)
			if name == "operator" {
				wantRoute, gotRoute = operatorPattern(t, handler, probe.method, reference), operatorPattern(t, handler, probe.method, probe.path)
			}
			if gotStatus != wantStatus || gotBody != wantBody || gotRoute != unmatched || wantRoute != unmatched {
				t.Errorf("%s: %s %s answered %d via route %q (reference %q, body equal to the reference %t), want the listener's no-route answer %d via %q; the SSO domain proof routes must stay unmounted until their switch and rows land",
					name, probe.method, probe.path, gotStatus, gotRoute, wantRoute, gotBody == wantBody, wantStatus, unmatched)
			}
		}
	}
}

// ssoUnmountedConstructorSites is each function that refers to an HTTP server constructor, with its reference count.
const ssoUnmountedConstructorSites = "apiservice.NewEdgeServer x1,apiservice.NewInternalServer x1,apiservice.newServer x1,shell.Execute x1"

// ssoOverlapFailures returns one line for each listener pattern that matches a path of an SSO domain proof pattern.
func ssoOverlapFailures(t *testing.T, patternsByListener map[string][]string, domainPatterns []string) []string {
	t.Helper()
	var failures []string
	for _, name := range listenerNames(patternsByListener) {
		for _, pattern := range patternsByListener[name] {
			for _, domain := range domainPatterns {
				if path, overlap := patternsOverlap(t, pattern, domain); overlap {
					failures = append(failures, fmt.Sprintf("%s: %s is registered with the switch off and matches %s, a path of the SSO domain proof route %s", name, pattern, path, domain))
				}
			}
		}
	}
	return failures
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

// routesFromDeps is each httpapi listener's route list as configureWith mounts it: the calls it passes to newServer,
// NewInternalServer and NewEdgeServer, over the Deps value it mounts them from (the billing.Deps literal is configureWith's,
// field for field; TestSSOUnmountedStartupMountsTheBuilderRoutes pins both).
func routesFromDeps(deps Deps) map[string][]httpapi.Route {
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

// ssoUnmountedAPIControl is the api listener's control: an anonymous GET of the SSO provider list.
var ssoUnmountedAPIControl = listenerControl{http.MethodGet, "/api/v1/auth/sso/providers", http.StatusUnauthorized, "/api/v1/auth/sso/providers"}

// controlFailure checks one listener control and returns "" when it holds, else the failure text. Every listener: the
// control request answers the control's status via the control's access-log route. An httpapi listener also passes
// controlStaticArm over its own route list (none = a failure) and controlLiveArm, so a control that only reaches its
// handler through a MethodFallback route fails. statusOnly is for the operator listener alone (health.NewServer: its own
// ServeMux, no httpapi routes and no MethodFallback). A control with an empty field fails.
func controlFailure(t *testing.T, handler http.Handler, logs *syncBuffer, control listenerControl, routes []httpapi.Route, statusOnly bool) string {
	t.Helper()
	if control.method == "" || control.path == "" || control.status == 0 || (!statusOnly && control.route == "") {
		return fmt.Sprintf("control %+v has an empty field", control)
	}
	var failures []string
	status, _, route := serveUnmountProbe(t, handler, logs, control.method, control.path)
	if status != control.status || route != control.route {
		failures = append(failures, fmt.Sprintf("control %s %s answered %d via route %q, want %d via route %q (a 405 fallback or a missing route measures nothing)",
			control.method, control.path, status, route, control.status, control.route))
	}
	switch {
	case statusOnly:
	case len(routes) == 0:
		failures = append(failures, "no route list: an httpapi listener control is checked against its listener's own routes")
	default:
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
	if control.method == "" || control.route == "" {
		return fmt.Sprintf("static: the control %+v has no method or no route", control)
	}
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
// that lists the control method, the body {"detail":"Method Not Allowed"} byte for byte (the bytes WriteError writes), and
// the control's access-log route.
func controlLiveArm(t *testing.T, handler http.Handler, logs *syncBuffer, control listenerControl) string {
	t.Helper()
	if control.method == "" || control.route == "" {
		return fmt.Sprintf("live: the control %+v has no method or no route", control)
	}
	logs.Reset()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest("CUSTOM", control.path, strings.NewReader("{}")))
	allow, body, route := recorder.Header().Get("Allow"), recorder.Body.String(), accessRoute(logs)
	allowed := false
	for _, method := range strings.Split(allow, ",") {
		if method = strings.TrimSpace(method); method != "" && method == control.method {
			allowed = true
		}
	}
	if recorder.Code != http.StatusMethodNotAllowed || !allowed || body != notAllowedBody || route != control.route {
		return fmt.Sprintf("live: CUSTOM %s answered %d Allow %q body %q via route %q, want the router's own 405 with Allow listing %s, body %q (exact bytes), via route %q",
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
	if handler, logs := build(routes); controlFailure(t, handler, logs, control, routes, false) != "" {
		t.Fatalf("the unplanted api listener fails its own control: %s", controlFailure(t, handler, logs, control, routes, false))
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
	failure := controlFailure(t, handler, logs, control, planted, false)
	if failure == "" || static == "" || live == "" {
		status, _, route := serveUnmountProbe(t, handler, logs, control.method, control.path)
		t.Errorf("the control check must catch the MethodFallback plant by each arm alone (%s %s answered %d via route %q): static arm %q, live arm %q, whole check %q",
			control.method, control.path, status, route, static, live, failure)
	}
	t.Logf("the MethodFallback plant is caught by the static arm (%s) and by the live arm (%s)", static, live)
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

// startupRefusedBeforeRouting is, per httpapi listener, every route of its list whose probe a layer in front of the
// router answers (no route recorded) instead of the route: on api-http the origin check refuses the register POST.
var startupRefusedBeforeRouting = map[string][]string{
	"api-http":          {"POST /api/v1/auth/register (403)"},
	"internal-http":     nil,
	"billing-edge-http": nil,
}

var routeWildcard = regexp.MustCompile(`\{[A-Za-z_][A-Za-z0-9_]*(\.\.\.)?\}`)

// startupRouteProbeFailure probes every route of routes on handler (wildcards filled with "zz-probe-1"): each must answer
// through its own pattern (its access-log route), except exactly the routes of refused, which a layer in front of the
// router answers (route unmatched or none logged, not the router's own 404 or 405). A route answered by another route or
// by the router's 404 / 405 is missing. It returns "" when both hold, else the failure text.
func startupRouteProbeFailure(t *testing.T, handler http.Handler, logs *syncBuffer, routes []httpapi.Route, refused []string) string {
	t.Helper()
	if len(routes) == 0 {
		return "no route list"
	}
	var missing, before []string
	for _, route := range routes {
		path := strings.ReplaceAll(routeWildcard.ReplaceAllString(route.Pattern, "zz-probe-1"), "{$}", "")
		status, _, got := serveUnmountProbe(t, handler, logs, route.Method, path)
		switch {
		case got == route.Pattern:
		case (got == httpapi.UnmatchedRoute || got == "") && status != http.StatusNotFound && status != http.StatusMethodNotAllowed:
			before = append(before, fmt.Sprintf("%s %s (%d)", route.Method, route.Pattern, status))
		default:
			missing = append(missing, fmt.Sprintf("%s %s (%d via route %q)", route.Method, route.Pattern, status, got))
		}
	}
	var failures []string
	if len(missing) > 0 {
		failures = append(failures, fmt.Sprintf("%d of the %d routes do not answer through their own pattern (first: %s)", len(missing), len(routes), missing[0]))
	}
	if got, want := strings.Join(before, ", "), strings.Join(refused, ", "); got != want {
		failures = append(failures, fmt.Sprintf("answered before routing: [%s], want exactly [%s]", got, want))
	}
	return strings.Join(failures, "; ")
}

// TestSSOUnmountedStaticArmReadsStartupRoutes: the route list the static arm reads for each httpapi listener is the one
// the startup assembly mounts there. The lists come from startupListeners (configureWith's own Deps); every route on them
// must answer on that startup listener through its own pattern, so a route the list holds and the listener lacks (the
// router's own 404 or 405) fails here, and the routes a layer in front of the router answers must be exactly
// startupRefusedBeforeRouting. A route the listener mounts and the list lacks cannot be seen from a request (httpapi.Server
// keeps no route table, net/http's ServeMux has no walk); TestSSOUnmountedStartupMountsTheBuilderRoutes pins that
// configureWith mounts exactly the builder calls the list repeats.
func TestSSOUnmountedStaticArmReadsStartupRoutes(t *testing.T) {
	logs := &syncBuffer{}
	listeners, read := startupListeners(t, slog.New(slog.NewJSONHandler(logs, nil)))
	for _, name := range []string{"api-http", "internal-http", "billing-edge-http"} {
		if failure := startupRouteProbeFailure(t, listeners[name], logs, read[name], startupRefusedBeforeRouting[name]); failure != "" {
			t.Errorf("%s: %s", name, failure)
		}
	}
}

// TestSSOUnmountedStartupRouteProbeCatchesAnExtraRefusal wraps the startup api listener in a layer that answers one more
// listed route (403) before routing: the probe must report it; the unwrapped listener passes.
func TestSSOUnmountedStartupRouteProbeCatchesAnExtraRefusal(t *testing.T) {
	logs := &syncBuffer{}
	listeners, read := startupListeners(t, slog.New(slog.NewJSONHandler(logs, nil)))
	handler, routes := listeners["api-http"], read["api-http"]
	if failure := startupRouteProbeFailure(t, handler, logs, routes, startupRefusedBeforeRouting["api-http"]); failure != "" {
		t.Fatalf("the unwrapped api listener fails the probe: %s", failure)
	}
	extra := ssoUnmountedAPIControl
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == extra.method && r.URL.Path == extra.path {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		handler.ServeHTTP(w, r)
	})
	failure := startupRouteProbeFailure(t, wrapped, logs, routes, startupRefusedBeforeRouting["api-http"])
	if !strings.Contains(failure, extra.method+" "+extra.path+" (403)") {
		t.Errorf("the probe missed %s %s answered before routing: %q", extra.method, extra.path, failure)
	}
	t.Logf("the extra refusal is reported: %s", failure)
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
// (the same writer, Allow and route) must fail the control check of the listener it is planted in, with that listener's
// own route list (as the real cell reads startup's). The live arm cannot tell such a handler from the router; the static
// arm sees the MethodFallback route.
func TestSSOUnmountedControlCatchesFallbackHandler405(t *testing.T) {
	_, mimic, _, build := apiPlants(t)
	handler, logs := build(mimic)
	if failure := controlFailure(t, handler, logs, ssoUnmountedAPIControl, mimic, false); failure == "" {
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
		if failure := controlFailure(t, handler, logs, ssoUnmountedAPIControl, nil, false); failure == "" {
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
// as shell.Execute does; each returned handler is the listener's own. routes holds each httpapi listener's route list:
// configureWith's adjust hook keeps a pointer to its own Deps, and routesFromDeps repeats configureWith's mount calls over
// that value (after configureWith returns it is the value those calls received; NewIntakeGate sets Limits before them).
// The operator listener (health.NewServer) has no httpapi routes.
func startupListeners(t *testing.T, logger *slog.Logger) (map[string]http.Handler, map[string][]httpapi.Route) {
	t.Helper()
	ownedUsersProxies(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	registry := health.NewRegistry(time.Second)
	cfg := reachableDatabase(config.Config{APIAddress: "127.0.0.1:0", APIInternalAddress: "127.0.0.1:0", APIBillingEdgeAddress: "127.0.0.1:0"})
	var assembled *Deps
	components, err := configureWith(ctx, cfg, registry, logger, func(deps *Deps) { assembled = deps })
	t.Cleanup(func() {
		for index := len(components) - 1; index >= 0; index-- {
			_ = components[index].Shutdown(context.Background())
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if assembled == nil {
		t.Fatal("configureWith did not call adjust: no Deps to build the listeners' route lists from")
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
	return out, routesFromDeps(*assembled)
}

// serveUnmountProbe sends one request with no credential; route is the listener's own access-log route for it ("" when it
// logs none). The body is returned byte for byte.
func serveUnmountProbe(t *testing.T, handler http.Handler, logs *syncBuffer, method, path string) (int, string, string) {
	t.Helper()
	logs.Reset()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(method, path, strings.NewReader("{}")))
	return recorder.Code, recorder.Body.String(), accessRoute(logs)
}

// operatorPattern is the pattern the operator listener's mux matches for a request ("" for none). The operator handler is
// health.Server.Handler, a fresh *http.ServeMux of three fixed patterns, the same function shell.Execute serves; a handler
// that is not a mux fails the cell, so a wrapped operator handler is never read as unrouted.
func operatorPattern(t *testing.T, handler http.Handler, method, path string) string {
	t.Helper()
	mux, ok := handler.(*http.ServeMux)
	if !ok {
		t.Errorf("the operator handler is a %T, not the *http.ServeMux whose patterns this cell reads", handler)
		return fmt.Sprintf("<%T>", handler)
	}
	_, pattern := mux.Handler(httptest.NewRequest(method, path, nil))
	return pattern
}

// patternsOverlap reports a request path that matches both http.ServeMux path patterns a and b, if one exists. It unifies
// the patterns segment by segment (a literal takes the other's wildcard, two wildcards take "x", a {name...} wildcard or a
// trailing slash takes the rest of the other) and confirms the joint path against each pattern alone in a fresh ServeMux.
// A literal segment is read as net/http reads it: decoded after the split (url.PathUnescape, the raw text on an error), so
// %76 is v and a %2F stays in its segment; the joint path escapes each segment again. A pattern the ServeMux refuses fails
// the cell by name.
func patternsOverlap(t *testing.T, a, b string) (string, bool) {
	t.Helper()
	wild := func(s string) bool { return strings.HasPrefix(s, "{") && strings.HasSuffix(s, "}") }
	rest := func(segments []string, i int) bool {
		return strings.HasSuffix(segments[i], "...}") || (segments[i] == "" && i == len(segments)-1 && i > 0)
	}
	decode := func(s string) string {
		if decoded, err := url.PathUnescape(s); err == nil {
			return decoded
		}
		return s
	}
	fill := func(segments []string) []string {
		out := make([]string, 0, len(segments))
		for _, s := range segments {
			if wild(s) {
				s = "x"
			} else {
				s = decode(s)
			}
			out = append(out, s)
		}
		return out
	}
	as := strings.Split(strings.TrimPrefix(strings.ReplaceAll(a, "{$}", ""), "/"), "/")
	bs := strings.Split(strings.TrimPrefix(strings.ReplaceAll(b, "{$}", ""), "/"), "/")
	var joint []string
	for i := 0; ; i++ {
		if i >= len(as) || i >= len(bs) {
			if len(as) != len(bs) {
				return "", false
			}
			break
		}
		if rest(as, i) {
			joint = append(joint, fill(bs[i:])...)
			break
		}
		if rest(bs, i) {
			joint = append(joint, fill(as[i:])...)
			break
		}
		switch x, y := as[i], bs[i]; {
		case !wild(x):
			if !wild(y) && decode(x) != decode(y) {
				return "", false
			}
			joint = append(joint, decode(x))
		case !wild(y):
			joint = append(joint, decode(y))
		default:
			joint = append(joint, "x")
		}
	}
	escaped := make([]string, 0, len(joint))
	for _, segment := range joint {
		escaped = append(escaped, url.PathEscape(segment))
	}
	path := "/" + strings.Join(escaped, "/")
	matches := func(pattern string) (matched bool) {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("the http.ServeMux refuses the pattern %q: %v", pattern, r)
				matched = false
			}
		}()
		mux := http.NewServeMux()
		mux.Handle(pattern, http.NotFoundHandler())
		_, got := mux.Handler(httptest.NewRequest(http.MethodGet, path, nil))
		return got != ""
	}
	return path, matches(a) && matches(b)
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

// loadListenerScope type-checks goAPIListenerScope (production files only) from the module root. overlay maps an absolute
// file path to the content the load reads in place of the file on disk (nil: the files on disk); nothing is written.
func loadListenerScope(t *testing.T, overlay map[string][]byte) (string, []*packages.Package) {
	t.Helper()
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := packages.Load(&packages.Config{
		Mode:    packages.NeedName | packages.NeedFiles | packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo,
		Dir:     root,
		Overlay: overlay,
	}, goAPIListenerScope...)
	if err != nil {
		t.Fatal(err)
	}
	for _, pkg := range loaded {
		for _, e := range pkg.Errors {
			t.Fatalf("load %s: %v", pkg.PkgPath, e)
		}
		if pkg.TypesInfo == nil {
			t.Fatalf("load %s: no type information", pkg.PkgPath)
		}
	}
	return root, loaded
}

// listenerTypedCensus loads goAPIListenerScope with overlay and runs censusListenerScope on it.
func listenerTypedCensus(t *testing.T, overlay map[string][]byte) (sites, domainValues, mounts, valueUses []string) {
	t.Helper()
	root, loaded := loadListenerScope(t, overlay)
	return censusListenerScope(t, root, loaded)
}

// censusListenerScope reads the loaded listener scope. sites names each function (or package-level initializer) that
// refers to httpapi.NewServer or health.NewServer, by the object the reference resolves to, whatever name the file imports
// the package under. domainValues counts every constant string expression holding "sso/domains" (a literal, a constant or
// a folded concatenation; a constant group's inherited initializer counts once per constant), as "file: value xN".
// valueUses names each use of a tracked function (the two constructors and the four site functions) that is not the
// function of a call, as "file:line: pkg.Func is used as a value in site": an alias called twice is one identifier use, so
// the site counts cannot see it.
func censusListenerScope(t *testing.T, root string, loaded []*packages.Package) (sites, domainValues, mounts, valueUses []string) {
	t.Helper()
	constructors := map[string]bool{
		"github.com/full-chaos/dev-health-ops/internal/auth/httpapi.NewServer":    true,
		"github.com/full-chaos/dev-health-ops/internal/platform/health.NewServer": true,
	}
	tracked := map[string]bool{
		"github.com/full-chaos/dev-health-ops/internal/auth/httpapi.NewServer":       true,
		"github.com/full-chaos/dev-health-ops/internal/platform/health.NewServer":    true,
		"github.com/full-chaos/dev-health-ops/internal/apiservice.newServer":         true,
		"github.com/full-chaos/dev-health-ops/internal/apiservice.NewInternalServer": true,
		"github.com/full-chaos/dev-health-ops/internal/apiservice.NewEdgeServer":     true,
		"github.com/full-chaos/dev-health-ops/internal/platform/shell.Execute":       true,
	}
	found, values := map[string]int{}, map[string]int{}
	mounted := map[string]string{"newServer": "", "NewInternalServer": "", "NewEdgeServer": ""}
	for _, pkg := range loaded {
		// An implicit initializer repeats the previous spec's expression node, which Types holds once with the last
		// inheritor's value: count those constants by name, the inherited expressions not at all.
		inherited := map[ast.Expr]bool{}
		var named []*ast.Ident
		for _, file := range pkg.Syntax {
			ast.Inspect(file, func(n ast.Node) bool {
				decl, ok := n.(*ast.GenDecl)
				if !ok || decl.Tok != token.CONST {
					return true
				}
				var last *ast.ValueSpec
				for _, spec := range decl.Specs {
					spec := spec.(*ast.ValueSpec)
					if len(spec.Values) > 0 {
						last = spec
						continue
					}
					named = append(named, spec.Names...)
					if last != nil && !inherited[last.Values[0]] {
						for _, value := range last.Values {
							inherited[value] = true
						}
						named = append(named, last.Names...)
					}
				}
				return true
			})
		}
		for expr, tv := range pkg.TypesInfo.Types {
			if !inherited[expr] && tv.Value != nil && tv.Value.Kind() == constant.String && strings.Contains(constant.StringVal(tv.Value), "sso/domains") {
				file, _ := filepath.Rel(root, pkg.Fset.Position(expr.Pos()).Filename)
				values[file+": "+constant.StringVal(tv.Value)]++
			}
		}
		for _, name := range named {
			if c, ok := pkg.TypesInfo.Defs[name].(*types.Const); ok && c.Val().Kind() == constant.String && strings.Contains(constant.StringVal(c.Val()), "sso/domains") {
				file, _ := filepath.Rel(root, pkg.Fset.Position(name.Pos()).Filename)
				values[file+": "+constant.StringVal(c.Val())]++
			}
		}
		for _, file := range pkg.Syntax {
			callees := map[*ast.Ident]bool{}
			ast.Inspect(file, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok {
					switch fun := call.Fun.(type) {
					case *ast.Ident:
						callees[fun] = true
					case *ast.SelectorExpr:
						callees[fun.Sel] = true
					}
				}
				return true
			})
			for _, decl := range file.Decls {
				site := pkg.Name + ".<package-level>"
				if fn, ok := decl.(*ast.FuncDecl); ok {
					site = pkg.Name + "." + fn.Name.Name
				}
				if site == "apiservice.configureWith" {
					ast.Inspect(decl, func(n ast.Node) bool {
						if call, ok := n.(*ast.CallExpr); ok && len(call.Args) >= 3 {
							if id, ok := call.Fun.(*ast.Ident); ok {
								if fn, ok := pkg.TypesInfo.Uses[id].(*types.Func); ok && fn.Pkg() != nil && fn.Pkg().Path() == pkg.PkgPath {
									if _, tracked := mounted[fn.Name()]; tracked {
										mounted[fn.Name()] += mountArgument(call.Args[2])
									}
								}
							}
						}
						return true
					})
				}
				ast.Inspect(decl, func(n ast.Node) bool {
					if id, ok := n.(*ast.Ident); ok {
						if fn, ok := pkg.TypesInfo.Uses[id].(*types.Func); ok && fn.Pkg() != nil && constructors[fn.Pkg().Path()+"."+fn.Name()] {
							found[site]++
						}
						if fn, ok := pkg.TypesInfo.Uses[id].(*types.Func); ok && fn.Pkg() != nil && fn.Signature().Recv() == nil && tracked[fn.Pkg().Path()+"."+fn.Name()] && !callees[id] {
							position := pkg.Fset.Position(id.Pos())
							rel, _ := filepath.Rel(root, position.Filename)
							valueUses = append(valueUses, fmt.Sprintf("%s:%d: %s.%s is used as a value in %s", rel, position.Line, fn.Pkg().Name(), fn.Name(), site))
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
	for _, name := range listenerNames(mounted) {
		mounts = append(mounts, name+": "+mounted[name])
	}
	// A site is a function and its reference count, not a file:line: two constructor references in one function (a second
	// listener) change the count, and a line move changes nothing.
	for _, key := range listenerNames(found) {
		sites = append(sites, fmt.Sprintf("%s x%d", key, found[key]))
	}
	sort.Strings(valueUses)
	return sites, domainValues, mounts, valueUses
}

// mountArgument renders a route list argument: a call with its arguments, a composite literal argument as its type and its
// sorted "Key: value" fields.
func mountArgument(expr ast.Expr) string {
	call, ok := expr.(*ast.CallExpr)
	if !ok {
		return types.ExprString(expr)
	}
	var args []string
	for _, arg := range call.Args {
		if lit, ok := arg.(*ast.CompositeLit); ok {
			var fields []string
			for _, element := range lit.Elts {
				if kv, ok := element.(*ast.KeyValueExpr); ok {
					fields = append(fields, types.ExprString(kv.Key)+": "+types.ExprString(kv.Value))
				} else {
					fields = append(fields, types.ExprString(element))
				}
			}
			sort.Strings(fields)
			args = append(args, types.ExprString(lit.Type)+"{"+strings.Join(fields, ", ")+"}")
			continue
		}
		args = append(args, types.ExprString(arg))
	}
	return types.ExprString(call.Fun) + "(" + strings.Join(args, ", ") + ")"
}

// configureWithMounts is what configureWith passes each httpapi listener as its route list. routesFromDeps repeats these
// calls (billing.Deps field for field, its Logger aside); change both together.
var configureWithMounts = []string{
	`NewEdgeServer: billing.EdgeRoutes(billing.Deps{Config: deps.BillingConfig, LicensePrivateKey: deps.LicensePrivateKey, Logger: logger.With(slog.String("listener", "billing-edge")), PlatformRoles: deps.platformRoles(), Pool: deps.Pool, Producer: deps.Producer, Stripe: deps.Stripe, StripeKey: deps.StripeSecretKey, TierIntents: deps.TierIntents, WebhookSecret: deps.StripeWebhookSecret})`,
	`NewInternalServer: InternalRoutes(deps, logger.With(slog.String("listener", "internal")))`,
	`newServer: Routes(deps, logger)`,
}

// TestSSOUnmountedStartupMountsTheBuilderRoutes pins configureWith's route list arguments (typed census over the go-api
// listener scope): each listener gets exactly the builder call routesFromDeps repeats, so the static arm's lists cannot
// miss a route configureWith adds to a listener outside those calls.
func TestSSOUnmountedStartupMountsTheBuilderRoutes(t *testing.T) {
	_, _, mounts, _ := listenerTypedCensus(t, nil)
	if got, want := strings.Join(mounts, "\n"), strings.Join(configureWithMounts, "\n"); got != want {
		t.Errorf("configureWith mounts:\n%s\nwant (and routesFromDeps repeats):\n%s", got, want)
	}
}

// aliasPlantEdgeSource and aliasPlantShellSource are the overlay files of TestSSOUnmountedCensusRefusesAliasedConstructors: each
// takes a tracked function as a value and calls the value twice.
const aliasPlantEdgeSource = `package apiservice

import (
	"log/slog"

	"github.com/full-chaos/dev-health-ops/internal/platform/config"
)

func aliasPlant(cfg config.Config, logger *slog.Logger) {
	build := NewEdgeServer
	_, _ = build(cfg, logger, nil)
	_, _ = build(cfg, logger, nil)
}
`

const aliasPlantShellSource = `package shell

import "context"

func aliasPlant(spec Spec, streams IO) int {
	run := Execute
	return run(context.Background(), spec, nil, nil, streams) + run(context.Background(), spec, nil, nil, streams)
}
`

// TestSSOUnmountedCensusRefusesAliasedConstructors plants three value uses in one overlay load (no file is written):
// shell.go, printed from the first load, takes health.NewServer as a value and calls it twice; a new apiservice file does
// the same with NewEdgeServer and a new shell file with Execute. Each site still counts x1, so the census must name each
// value use by file, function and site. Control: with no overlay there is no value use and the sites are the main cell's.
func TestSSOUnmountedCensusRefusesAliasedConstructors(t *testing.T) {
	root, loaded := loadListenerScope(t, nil)
	sites, _, _, valueUses := censusListenerScope(t, root, loaded)
	if got := strings.Join(sites, ","); got != ssoUnmountedConstructorSites || len(valueUses) != 0 {
		t.Fatalf("control (no overlay): sites %s and value uses %q, want %s and no value use", got, valueUses, ssoUnmountedConstructorSites)
	}
	shellPath := filepath.Join(root, "internal", "platform", "shell", "shell.go")
	var shellSource bytes.Buffer
	for _, pkg := range loaded {
		for _, file := range pkg.Syntax {
			if pkg.Fset.Position(file.Package).Filename == shellPath {
				if err := (&printer.Config{Mode: printer.UseSpaces | printer.TabIndent, Tabwidth: 8}).Fprint(&shellSource, pkg.Fset, file); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	anchor := "operatorHTTP, err := health.NewServer("
	if count := strings.Count(shellSource.String(), anchor); count != 1 {
		t.Fatalf("the printed %s holds the anchor %q %d times, want 1", shellPath, anchor, count)
	}
	alias := "newOperator := health.NewServer\n\t_, _ = newOperator(health.ServerOptions{})\n\toperatorHTTP, err := newOperator("
	overlay := map[string][]byte{shellPath: []byte(strings.Replace(shellSource.String(), anchor, alias, 1))}
	overlay[filepath.Join(root, "internal", "apiservice", "zz_alias_plant.go")] = []byte(aliasPlantEdgeSource)
	overlay[filepath.Join(root, "internal", "platform", "shell", "zz_alias_plant.go")] = []byte(aliasPlantShellSource)
	_, _, _, valueUses = listenerTypedCensus(t, overlay)
	want := []struct{ file, function, site string }{
		{"internal/apiservice/zz_alias_plant.go", "apiservice.NewEdgeServer", "apiservice.aliasPlant"},
		{"internal/platform/shell/shell.go", "health.NewServer", "shell.Execute"},
		{"internal/platform/shell/zz_alias_plant.go", "shell.Execute", "shell.aliasPlant"},
	}
	t.Logf("the census names the value uses %q", valueUses)
	if len(valueUses) != len(want) {
		t.Errorf("the census names %d value uses %q, want %d (one per plant): an alias called twice is one identifier use", len(valueUses), valueUses, len(want))
	}
	for _, w := range want {
		line := regexp.MustCompile("^" + regexp.QuoteMeta(w.file) + ":[0-9]+: " + regexp.QuoteMeta(w.function+" is used as a value in "+w.site) + "$")
		named := false
		for _, use := range valueUses {
			named = named || line.MatchString(use)
		}
		if !named {
			t.Errorf("the census does not name %s used as a value in %s (%s), want a line matching %s", w.function, w.site, w.file, line)
		}
	}
}

// TestSSOUnmountedOverlapDecodesPercentEscapes: net/http decodes each literal pattern segment after the split, so the
// pattern segment %76erify serves the path segment verify. The overlap helper and the overlap check must see it; a %2F in
// a segment does not split it, and another literal does not overlap.
func TestSSOUnmountedOverlapDecodesPercentEscapes(t *testing.T) {
	verify := "/api/v1/auth/sso/domains/{domain}/verify"
	for _, c := range []struct {
		pattern string
		overlap bool
	}{
		{"/api/v1/auth/sso/domains/{domain}/%76erify", true},
		{"/api/v1/auth/sso/domains%2Fx/verify", false},
		{"/api/v1/auth/sso/domains/{domain}/verifx", false},
	} {
		if path, overlap := patternsOverlap(t, c.pattern, verify); overlap != c.overlap {
			t.Errorf("patternsOverlap(%s, %s) = %t (path %q), want %t", c.pattern, verify, overlap, path, c.overlap)
		}
	}
	var domainPatterns []string
	for _, route := range Routes(mountedDeps(t, nil), quietLogger()) {
		if strings.Contains(route.Pattern, "/sso/domains") {
			domainPatterns = append(domainPatterns, route.Pattern)
		}
	}
	if !slices.Contains(domainPatterns, verify) {
		t.Fatalf("the switch-on SSO domain proof patterns are %q, want %s among them", domainPatterns, verify)
	}
	planted := "/api/v1/auth/sso/domains/acme.test/%76erify"
	want := fmt.Sprintf("internal-http: %s is registered with the switch off and matches /api/v1/auth/sso/domains/acme.test/verify, a path of the SSO domain proof route %s", planted, verify)
	if got := strings.Join(ssoOverlapFailures(t, map[string][]string{"internal-http": {planted}}, domainPatterns), "\n"); got != want {
		t.Errorf("the overlap check over internal-http %s reports:\n%s\nwant:\n%s", planted, got, want)
	}
	control := "/api/v1/auth/sso/domains/acme.test/verifx"
	if got := ssoOverlapFailures(t, map[string][]string{"internal-http": {control}}, domainPatterns); len(got) != 0 {
		t.Errorf("control: the overlap check over internal-http %s reports %q, want nothing", control, got)
	}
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

// TestSSOUnmountedCensusCountsImplicitConstants plants, in one overlay load, a constant with no initializer after
// PathSSODomainDelete in ssodomain.go: it inherits the delete path, so the census must count it (x3, not x2).
func TestSSOUnmountedCensusCountsImplicitConstants(t *testing.T) {
	root, loaded := loadListenerScope(t, nil)
	path := filepath.Join(root, "internal", "api", "authprovision", "ssodomain.go")
	var source bytes.Buffer
	for _, pkg := range loaded {
		for _, file := range pkg.Syntax {
			if pkg.Fset.Position(file.Package).Filename == path {
				if err := (&printer.Config{Mode: printer.UseSpaces | printer.TabIndent, Tabwidth: 8}).Fprint(&source, pkg.Fset, file); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	anchor := "PathSSODomainDelete = \"/internal/v1/sso/domains/delete\"\n"
	if count := strings.Count(source.String(), anchor); count != 1 {
		t.Fatalf("the printed %s holds the anchor %q %d times, want 1", path, anchor, count)
	}
	overlay := map[string][]byte{path: []byte(strings.Replace(source.String(), anchor, anchor+"\tPathSSODomainDeleteAgain\n", 1))}
	_, domainValues, _, _ := listenerTypedCensus(t, overlay)
	want := slices.Clone(goAPIDomainValues)
	for i, value := range want {
		if value == "internal/api/authprovision/ssodomain.go: /internal/v1/sso/domains/delete x2" {
			want[i] = strings.TrimSuffix(value, "x2") + "x3"
		}
	}
	if got := strings.Join(domainValues, "\n"); got != strings.Join(want, "\n") {
		t.Errorf("with the implicit constant planted the census values are:\n%s\nwant:\n%s", got, strings.Join(want, "\n"))
	}
}

// TestSSOUnmountedCensusCountsIotaInheritedValues plants, in one overlay load, an explicit initializer that depends on iota
// and a constant that inherits it: each constant's own value counts once.
func TestSSOUnmountedCensusCountsIotaInheritedValues(t *testing.T) {
	root, err := moduleroot.Root()
	if err != nil {
		t.Fatal(err)
	}
	plant := "package authprovision\n\nconst (\n\tzzIotaDomainA = \"/internal/v1/sso/domains/zz-\" + string(rune('a'+iota))\n\tzzIotaDomainB\n)\n"
	overlay := map[string][]byte{filepath.Join(root, "internal", "api", "authprovision", "zz_iota_plant.go"): []byte(plant)}
	_, domainValues, _, _ := listenerTypedCensus(t, overlay)
	want := slices.Clone(goAPIDomainValues)
	for _, value := range []string{"zz- x1", "zz-a x1", "zz-b x1"} {
		want = append(want, "internal/api/authprovision/zz_iota_plant.go: /internal/v1/sso/domains/"+value)
	}
	key := func(line string) string { return line[:strings.LastIndex(line, " x")] }
	sort.Slice(want, func(i, j int) bool { return key(want[i]) < key(want[j]) })
	if got := strings.Join(domainValues, "\n"); got != strings.Join(want, "\n") {
		t.Errorf("with the iota constants planted the census values are:\n%s\nwant:\n%s", got, strings.Join(want, "\n"))
	}
}
