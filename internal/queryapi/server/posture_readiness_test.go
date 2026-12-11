package server

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	postgresstore "github.com/full-chaos/dev-health-ops/internal/storage/postgres"
)

func TestQueryAPIPostureCheckIsOptIn(t *testing.T) {
	t.Parallel()
	for name, value := range map[string]string{"unset": "", "blank": "   \t"} {
		env := func(key string) string {
			if key == "QUERY_API_DATABASE_ROLE" {
				return value
			}
			return ""
		}
		if check, _ := queryAPIPostureCheck(env, nil); check != nil {
			t.Errorf("%s: a deployment that names no role must not be checked", name)
		}
	}
	named := func(key string) string {
		if key == "QUERY_API_DATABASE_ROLE" {
			return " dev_health_query_api "
		}
		return ""
	}
	check, stop := queryAPIPostureCheck(named, nil)
	defer stop()
	if check == nil {
		t.Fatal("a deployment that names a role must be checked")
	}
	// With no pool the check cannot pass: naming a role and having no way to
	// verify it is not ready.
	if err := check(context.Background()); err == nil {
		t.Fatal("the check passed with no Postgres pool")
	}
}

func TestQueryAPIPostureReadinessClassesAFailureAndPassesOtherwise(t *testing.T) {
	t.Parallel()
	if err := queryAPIPostureReadiness(context.Background(), nil); err != nil {
		t.Fatalf("no check configured: %v", err)
	}
	if err := queryAPIPostureReadiness(context.Background(), func(context.Context) error { return nil }); err != nil {
		t.Fatalf("a passing check: %v", err)
	}
	cause := errors.New("saved_reports: missing [INSERT] for role \"r\" at dial tcp 10.0.0.1:5432")
	err := queryAPIPostureReadiness(context.Background(), func(context.Context) error { return cause })
	var dependency *readyzDependencyError
	if !errors.As(err, &dependency) || dependency.Class != readyzClassPosture || !errors.Is(err, cause) {
		t.Fatalf("a failing check must be a %q dependency error wrapping its cause: %v", readyzClassPosture, err)
	}
	if got := readyzDependencyClass(err); got != readyzClassPosture {
		t.Fatalf("/readyz would report class %q, want %q", got, readyzClassPosture)
	}
}

// readQueryRouteSources returns every non-test query_route*.go file of the package, sorted and
// concatenated, so text moved between the /query wiring files is still seen by the source guards.
func readQueryRouteSources(t *testing.T) (text, files string) {
	t.Helper()
	paths, err := filepath.Glob("query_route*.go")
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(paths)
	var joined strings.Builder
	var names []string
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		joined.Write(raw)
		names = append(names, path)
	}
	if len(names) == 0 {
		t.Fatal("no query_route*.go source file found")
	}
	return joined.String(), strings.Join(names, ", ")
}

// buildQueryRoute needs a live ClickHouse to run, so the wiring of the check
// into /readyz is pinned at the call site: the readiness func it hands back
// must be built WITH the posture check, or naming QUERY_API_DATABASE_ROLE
// would gate nothing.
func TestBuildQueryRouteWiresThePostureCheckIntoReadiness(t *testing.T) {
	t.Parallel()
	text, files := readQueryRouteSources(t)
	// One posture check per process (it proves the role in the background from its
	// construction), handed to BOTH the combined check and the per-class probes dho
	// query-api registers.
	for _, call := range []string{
		"posture, stopPosture := queryAPIPostureCheck(getenv, pgPool)",
		"readinessCheck(chClient, pgPool, posture)",
		"Probes:     readinessProbes(chClient, pgPool, posture),",
	} {
		if strings.Count(text, call) != 1 {
			t.Fatalf("%s must contain %q exactly once", files, call)
		}
	}
}

// The per-class probes dho query-api registers (one required readiness check each) are
// the checks readinessCheck runs, in its order: clickhouse, postgres, and the
// role-posture one only when the deployment named a role. Their names are the only thing
// an unauthenticated /readyz says about a failure.
func TestReadinessProbesAreTheCheckedDependenciesByClass(t *testing.T) {
	t.Parallel()
	names := func(probes []ReadinessProbe) string {
		var out []string
		for _, probe := range probes {
			out = append(out, probe.Name)
		}
		return strings.Join(out, ",")
	}
	if got, want := names(readinessProbes(fakePinger{}, fakePinger{}, nil)), "query_clickhouse,query_postgres"; got != want {
		t.Fatalf("probes = %s, want %s", got, want)
	}
	posture := errors.New("saved_reports: missing [INSERT] for role")
	withPosture := readinessProbes(fakePinger{}, fakePinger{}, func(context.Context) error { return posture })
	if got, want := names(withPosture), "query_clickhouse,query_postgres,query_role_posture"; got != want {
		t.Fatalf("probes with a role posture check = %s, want %s", got, want)
	}
	if err := withPosture[2].Check(context.Background()); err == nil || readyzDependencyClass(err) != readyzClassPosture {
		t.Fatalf("role-posture probe error = %v, class %q", err, readyzDependencyClass(err))
	}
	// Each probe fails with its own class when its dependency does.
	failing := readinessProbes(fakePinger{errors.New("ch")}, fakePinger{errors.New("pg")}, nil)
	for i, want := range []string{readyzClassClickHouse, readyzClassPostgres} {
		if err := failing[i].Check(context.Background()); err == nil || readyzDependencyClass(err) != want {
			t.Errorf("probe %s: error %v, class %q, want %q", failing[i].Name, err, readyzDependencyClass(err), want)
		}
	}
}

type fakePinger struct{ err error }

func (f fakePinger) Ping(context.Context) error { return f.err }

// readinessCheck's composition, by behaviour: the posture check is a real part
// of it (a failing posture makes /readyz fail with its own class, a passing or
// absent one does not), and an earlier dependency's failure keeps its own class.
func TestReadinessCheckComposesThePostureCheck(t *testing.T) {
	t.Parallel()
	posture := errors.New("saved_reports: missing [INSERT] for role")
	cases := []struct {
		name      string
		ch, pg    error
		posture   func(context.Context) error
		wantClass string
	}{
		{name: "all healthy, no posture check", posture: nil},
		{name: "all healthy, posture passes", posture: func(context.Context) error { return nil }},
		{name: "posture fails", posture: func(context.Context) error { return posture }, wantClass: readyzClassPosture},
		{name: "clickhouse wins over posture", ch: errors.New("ch"), posture: func(context.Context) error { return posture }, wantClass: readyzClassClickHouse},
		{name: "postgres wins over posture", pg: errors.New("pg"), posture: func(context.Context) error { return posture }, wantClass: readyzClassPostgres},
	}
	for _, test := range cases {
		check := readinessCheck(fakePinger{test.ch}, fakePinger{test.pg}, test.posture)
		err := check(context.Background())
		if test.wantClass == "" {
			if err != nil {
				t.Errorf("%s: %v, want ready", test.name, err)
			}
			continue
		}
		if got := readyzDependencyClass(err); err == nil || got != test.wantClass {
			t.Errorf("%s: error %v (class %q), want class %q", test.name, err, got, test.wantClass)
		}
	}
}

func TestQueryAPIRiverSchemaDefaultsLikeEveryOtherService(t *testing.T) {
	t.Parallel()
	for name, test := range map[string]struct{ env, want string }{
		"unset":    {"", "river"},
		"blank":    {"  \t", "river"},
		"explicit": {" custom_river ", "custom_river"},
	} {
		get := func(key string) string {
			if key == "RIVER_DATABASE_SCHEMA" {
				return test.env
			}
			return ""
		}
		if got := queryAPIRiverSchema(get); got != test.want {
			t.Errorf("%s: schema %q, want %q", name, got, test.want)
		}
	}
}

// silentPostgresPool is a pool whose server accepts every connection and never
// answers: the shape of a posture query that is slow (1.4-1.9 s on the
// production catalog) or wedged. A probe that waits on the query pays for it.
func silentPostgresPool(t *testing.T) (*pgxpool.Pool, *atomic.Int32) {
	t.Helper()
	accepted := &atomic.Int32{}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			t.Cleanup(func() { _ = connection.Close() })
		}
	}()
	pool, err := pgxpool.New(context.Background(),
		"postgres://query_api:x@"+listener.Addr().String()+"/db?sslmode=disable&connect_timeout=30")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool, accepted
}

// The readiness contract (D2549/D2588): the probe answers within its budget and
// NEVER waits on a live expensive check. With a posture query that cannot
// answer, /readyz must fail closed at once (the query_role_posture check), not hold the
// probe until the handler's own 3 s bound (longer than the kubelet's 2 s probe
// timeout). It answers again, ready, only once the background run has proven
// the role -- which a silent server never does, so it must stay unready.
func TestReadyzAnswersWithinTheProbeBudgetWhileThePostureQueryIsSlow(t *testing.T) {
	pool, _ := silentPostgresPool(t)
	env := func(key string) string {
		if key == "QUERY_API_DATABASE_ROLE" {
			return "devhealth_query_api"
		}
		return ""
	}
	probeCheck, stopProbeCheck := queryAPIPostureCheck(env, pool)
	defer stopProbeCheck()
	probes := readinessProbes(fakePinger{}, fakePinger{}, probeCheck)

	// A probe that does not wait on the live posture check answers at once from the background run's state ("not yet
	// proven"). One that waits stays on the context handed to it: the check is called directly with a 30 s context, far
	// above the 10 s failure-only guard, so a wait is seen as "still running after the guard" (the readyz handler's own 3 s
	// bound would end it with the same 503 body, which is why the check is called here and not only through /readyz).
	// No time bound sits on the passing path. On the guard the call is cancelled FIRST, then joined for at most 10 s.
	check, stop := queryAPIPostureCheck(env, pool)
	defer stop()
	checkCtx, cancelCheck := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelCheck()
	for probe := 1; probe <= 3; probe++ {
		checked := make(chan error, 1)
		go func() { checked <- check(checkCtx) }()
		select {
		case err := <-checked:
			if !errors.Is(err, postgresstore.ErrUnavailable) || !strings.Contains(err.Error(), "role posture not yet proven") {
				t.Fatalf("probe %d: posture check = %v, want ErrUnavailable naming 'role posture not yet proven' (an unproven role is not ready)", probe, err)
			}
		case <-time.After(10 * time.Second):
			cancelCheck()
			select {
			case <-checked:
			case <-time.After(10 * time.Second):
			}
			t.Fatalf("probe %d: the posture check is still waiting after the 10 s guard: it must not wait on the live check", probe)
		}
	}
	for probe := 1; probe <= 3; probe++ {
		type answer struct {
			code int
			body string
		}
		done := make(chan answer, 1)
		go func() {
			code, body := operatorReadyz(t, probes...)
			done <- answer{code, body}
		}()
		var got answer
		select {
		case got = <-done:
		case <-time.After(10 * time.Second):
			// operatorReadyz takes no context; its registry ends the check at its own bound, so the join below is short.
			select {
			case <-done:
			case <-time.After(10 * time.Second):
			}
			t.Fatalf("probe %d: /readyz is still running after the 10 s guard", probe)
		}
		code, body := got.code, got.body
		if code != http.StatusServiceUnavailable || body != `{"failed_checks":["query_role_posture"],"status":"not_ready"}` {
			t.Fatalf("probe %d: status %d body %q, want 503 naming query_role_posture only (an unproven role is not ready)",
				probe, code, body)
		}
	}
}

// The proof starts at construction (process start), not on the first probe: a
// deployment that names a role begins dialing Postgres for the posture query
// before any /readyz arrives.
func TestPostureProofStartsAtConstructionNotOnTheFirstProbe(t *testing.T) {
	pool, accepted := silentPostgresPool(t)
	env := func(key string) string {
		if key == "QUERY_API_DATABASE_ROLE" {
			return "devhealth_query_api"
		}
		return ""
	}
	check, stop := queryAPIPostureCheck(env, pool)
	defer stop()
	if check == nil {
		t.Fatal("a named role must be checked")
	}
	deadline := time.Now().Add(5 * time.Second)
	for accepted.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no connection reached Postgres with no probe made: the proof did not start at construction")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// CHAOS-8654: the posture check proves the role in the background on pgPool, so every path that
// closes pgPool after the check exists stops the check first (closeRoute), the route's cleanup too.
func TestBuildQueryRouteStopsThePostureCheckBeforeThePoolCloses(t *testing.T) {
	t.Parallel()
	src, err := os.ReadFile("query_route_build.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(src)
	start := strings.Index(text, "posture, stopPosture := queryAPIPostureCheck(getenv, pgPool)")
	end := strings.Index(text, "return handlers, ready, cleanup, nil")
	if start < 0 || end < start {
		t.Fatal("query_route_build.go: posture check construction or the route's return not found")
	}
	tail := text[start:end]
	closer := "closeRoute := func() {\n\t\tstopPosture()\n\t\tpgPool.Close()\n\t}"
	if strings.Count(tail, closer) != 1 {
		t.Fatalf("query_route_build.go must define %q once after the posture check", closer)
	}
	if got := strings.Count(tail, "pgPool.Close()"); got != 1 {
		t.Fatalf("pgPool.Close() appears %d times after the posture check, want only inside closeRoute", got)
	}
	if strings.Count(tail, "cleanup := closeRoute") != 1 {
		t.Fatal("the route's cleanup must be closeRoute")
	}
}
