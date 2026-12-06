package apiservice

import (
	"bytes"
	"context"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
)

// go-api builds no SSO domain proof client yet, so sso.Routes gets a nil Domains and the four domain proof routes are not
// registered on any listener: every path answers what main answers. The routes mount with their switch and rows (CHAOS-14958).
//
// The listeners are the ones startup assembles: configureWith's components (public, internal, billing-edge, built through
// the intake gate and the scope middlewares) and shell.Execute's operator server. Each listener has a pinned control that
// must reach its own route with its exact status, and every domain probe must get the listener's own no-route answer.
func TestSSODomainRoutesAreNotMounted(t *testing.T) {
	for _, route := range mountedRoutes(t) {
		if strings.Contains(route.Pattern, "/sso/domains") {
			t.Errorf("%s %s %s is in the route census", route.Listener, route.Method, route.Pattern)
		}
	}
	if got, want := strings.Join(listenerConstructorSites(t), ","), "apiservice.NewEdgeServer,apiservice.NewInternalServer,apiservice.newServer,shell.Execute"; got != want {
		t.Fatalf("the HTTP server constructor call sites are %s, want %s: assemble and probe the new listener too", got, want)
	}

	logs := &syncBuffer{}
	listeners := startupListeners(t, slog.New(slog.NewJSONHandler(logs, nil)))
	controls := map[string]listenerControl{
		"api-http":          {http.MethodGet, "/api/v1/auth/sso/providers", http.StatusUnauthorized, "/api/v1/auth/sso/providers"},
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
		status, _, route := serveUnmountProbe(t, handler, logs, control.method, control.path)
		if status != control.status || route != control.route {
			t.Errorf("%s: control %s %s answered %d via route %q, want %d via route %q (a 405 fallback or a missing route measures nothing)",
				name, control.method, control.path, status, route, control.status, control.route)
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

type listenerControl struct {
	method, path string
	status       int
	route        string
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

// listenerConstructorSites names each function (or package-level initializer) of go-api's listener packages that calls
// httpapi.NewServer or health.NewServer, resolving the import path whatever name the file imports it under.
func listenerConstructorSites(t *testing.T) []string {
	t.Helper()
	constructors := map[string]bool{
		"github.com/full-chaos/dev-health-ops/internal/auth/httpapi":    true,
		"github.com/full-chaos/dev-health-ops/internal/platform/health": true,
	}
	found := map[string]bool{}
	for _, dir := range []string{".", "../platform/shell"} {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range files {
			if strings.HasSuffix(file, "_test.go") {
				continue
			}
			parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			imported := map[string]string{}
			for _, spec := range parsed.Imports {
				path, _ := strconv.Unquote(spec.Path.Value)
				name := filepath.Base(path)
				if spec.Name != nil {
					name = spec.Name.Name
				}
				imported[name] = path
			}
			calls := func(node ast.Node) bool {
				hit := false
				ast.Inspect(node, func(n ast.Node) bool {
					if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "NewServer" {
						if pkg, ok := sel.X.(*ast.Ident); ok && constructors[imported[pkg.Name]] {
							hit = true
						}
					}
					return true
				})
				return hit
			}
			for _, decl := range parsed.Decls {
				switch decl := decl.(type) {
				case *ast.FuncDecl:
					if calls(decl) {
						found[parsed.Name.Name+"."+decl.Name.Name] = true
					}
				case *ast.GenDecl:
					if calls(decl) {
						found[parsed.Name.Name+".<package-level>"] = true
					}
				}
			}
		}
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
