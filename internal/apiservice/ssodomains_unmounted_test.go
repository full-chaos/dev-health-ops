package apiservice

import (
	"bytes"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/billing"
	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
)

// go-api builds no SSO domain proof client yet, so sso.Routes gets a nil Domains and the four domain proof routes are not
// registered on any listener: every path answers what main answers. The routes mount with their switch and rows (CHAOS-14958).
func TestSSODomainRoutesAreNotMounted(t *testing.T) {
	for _, route := range mountedRoutes(t) {
		if strings.Contains(route.Pattern, "/sso/domains") {
			t.Errorf("%s %s %s is in the route census", route.Listener, route.Method, route.Pattern)
		}
	}
	walked := map[string]func(*testing.T, *slog.Logger) http.Handler{
		"newServer":         publicListener,
		"NewInternalServer": internalListener,
		"NewEdgeServer":     edgeListener,
	}
	if got, want := serverConstructors(t), listenerNames(walked); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("the go-api functions that call httpapi.NewServer are %v; this cell walks %v: walk the new listener too", got, want)
	}
	deps := mountedDeps(t, nil)
	controls := map[string]httpapi.Route{
		"newServer":         {Method: http.MethodGet, Pattern: "/api/v1/auth/sso/providers"},
		"NewInternalServer": InternalRoutes(deps, quietLogger())[0],
		"NewEdgeServer":     billing.EdgeRoutes(billing.Deps{Pool: deps.Pool, Logger: quietLogger()})[0],
	}
	probes := []httpapi.Route{
		{Method: http.MethodGet, Pattern: "/api/v1/auth/sso/domains"},
		{Method: http.MethodPost, Pattern: "/api/v1/auth/sso/domains"},
		{Method: http.MethodPost, Pattern: "/api/v1/auth/sso/domains/corp.example.test/verify"},
		{Method: http.MethodDelete, Pattern: "/api/v1/auth/sso/domains/corp.example.test"},
	}
	for _, name := range listenerNames(walked) {
		var lines bytes.Buffer
		handler := walked[name](t, slog.New(slog.NewJSONHandler(&lines, nil)))
		route := servedRoute(t, handler, &lines, controls[name])
		if route == httpapi.UnmatchedRoute || route == "" {
			t.Errorf("%s: control %s %s matched no route (%q): the walk would measure nothing", name, controls[name].Method, controls[name].Pattern, route)
		}
		t.Logf("%s: control route %q", name, route)
		for _, probe := range probes {
			if route := servedRoute(t, handler, &lines, probe); route != httpapi.UnmatchedRoute {
				t.Errorf("%s: %s %s is served by route %q; the SSO domain proof routes must stay unmounted until their switch and rows land", name, probe.Method, probe.Pattern, route)
			}
		}
	}
}

func publicListener(t *testing.T, logger *slog.Logger) http.Handler {
	server, err := NewServer(config.Config{APIAddress: "127.0.0.1:0"}, logger, Routes(mountedDeps(t, nil), quietLogger()))
	if err != nil {
		t.Fatal(err)
	}
	return server.Handler()
}

func internalListener(t *testing.T, logger *slog.Logger) http.Handler {
	server, err := NewInternalServer(config.Config{APIInternalAddress: "127.0.0.1:0"}, logger, InternalRoutes(mountedDeps(t, nil), quietLogger()))
	if err != nil {
		t.Fatal(err)
	}
	return server.Handler()
}

func edgeListener(t *testing.T, logger *slog.Logger) http.Handler {
	deps := mountedDeps(t, nil)
	server, err := NewEdgeServer(config.Config{APIBillingEdgeAddress: "127.0.0.1:0"}, logger, billing.EdgeRoutes(billing.Deps{Pool: deps.Pool, Logger: quietLogger()}))
	if err != nil {
		t.Fatal(err)
	}
	return server.Handler()
}

// servedRoute sends one request with no credential and returns the route of the listener's own access-log line for it
// ("unmatched" when no route matched); a mounted route answers its own pattern whatever its status.
func servedRoute(t *testing.T, handler http.Handler, lines *bytes.Buffer, probe httpapi.Route) string {
	t.Helper()
	lines.Reset()
	path := probe.Pattern
	if i := strings.Index(path, " "); i >= 0 {
		path = path[i+1:]
	}
	for strings.Contains(path, "{") {
		start, end := strings.Index(path, "{"), strings.Index(path, "}")
		path = path[:start] + "x" + path[end+1:]
	}
	method := probe.Method
	if method == "" {
		method = http.MethodGet
	}
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(method, path, strings.NewReader("{}")))
	route, seen := "", 0
	for _, raw := range bytes.Split(lines.Bytes(), []byte("\n")) {
		var line struct {
			Msg   string `json:"msg"`
			Route string `json:"route"`
		}
		if json.Unmarshal(raw, &line) == nil && line.Msg == "http request" {
			route, seen = line.Route, seen+1
		}
	}
	if seen != 1 {
		t.Fatalf("%s %s: %d access-log lines, want 1", method, path, seen)
	}
	return route
}

// serverConstructors names the functions of this package's production files that call httpapi.NewServer.
func serverConstructors(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := parser.ParseFile(token.NewFileSet(), file, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range parsed.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "NewServer" {
					if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "httpapi" {
						found[fn.Name.Name] = true
					}
				}
				return true
			})
		}
	}
	if len(found) == 0 {
		t.Fatal("no function calls httpapi.NewServer: the source walk read nothing")
	}
	return listenerNames(found)
}

func listenerNames[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
