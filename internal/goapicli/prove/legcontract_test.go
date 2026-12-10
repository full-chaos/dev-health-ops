package prove

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/goapidigest"
	"github.com/full-chaos/dev-health-ops/internal/goapiproof"
)

// TestValidateEndpointFlags_RefusesAComponentThatWouldChangeTheRequest
// runs every endpoint flag through a fragment and a query.
func TestValidateEndpointFlags_RefusesAComponentThatWouldChangeTheRequest(t *testing.T) {
	base := func() flags {
		return flags{registryURL: "http://q:8090/registry", buildInfoURL: "http://q:8090/buildinfo", edgeURL: "http://api:8000/graphql", proofURL: "http://q:8090/query/proof"}
	}
	for _, field := range []string{"registry", "buildinfo", "edge", "proof"} {
		for _, suffix := range []string{"#frag", "#", "?x=1", "?"} {
			f := base()
			switch field {
			case "registry":
				f.registryURL += suffix
			case "buildinfo":
				f.buildInfoURL += suffix
			case "edge":
				f.edgeURL += suffix
			case "proof":
				f.proofURL += suffix
			}
			if err := validateEndpointFlags(f); !errors.Is(err, goapiproof.ErrBaseURLComponents) {
				t.Errorf("%s with %q: err = %v, want ErrBaseURLComponents", field, suffix, err)
			}
		}
	}
	if err := validateEndpointFlags(base()); err != nil {
		t.Fatalf("control: %v", err)
	}
}

// TestRunRefusesACredentialThatIsNotTheNamedOrg drives run() to its
// credential check and pins, per cell, that the run stops there -- no
// GraphQL request reaches the edge -- when a credential names another org.
func TestRunRefusesACredentialThatIsNotTheNamedOrg(t *testing.T) {
	const org = "70d529e0"
	for _, cell := range []struct {
		name              string
		edgeOrg, proofOrg string
	}{
		{"edge credential names another org", "other", org},
		{"proof credential names another org", org, "other"},
	} {
		var graphqlHits atomic.Int32
		args, _ := exitFixture(t, func(w http.ResponseWriter) {
			graphqlHits.Add(1)
			w.WriteHeader(http.StatusOK)
		})
		// exitFixture's own withOrgMinter named both credentials for its own
		// org; override them after it, so runCLI sees the mismatch.
		withOrgMinter(t, cell.edgeOrg, cell.proofOrg)
		err := runCLI(t, append(args, "-dry-run"))
		if !errors.Is(err, goapiproof.ErrCredentialNamesAnotherOrg) {
			t.Errorf("%s: run() err = %v, want %v", cell.name, err, goapiproof.ErrCredentialNamesAnotherOrg)
		}
		if graphqlHits.Load() != 0 {
			t.Errorf("%s: %d GraphQL request(s) reached the edge", cell.name, graphqlHits.Load())
		}
	}
}

// exitFixture is a one-operation deployment: a registry naming every
// known operation (only featureFlags with a matching document), a
// /buildinfo, and an edge that is query-api answering alone: the control
// document is refused, and the featureFlags candidate is answered through
// onGraphQL.
func exitFixture(t *testing.T, onGraphQL func(w http.ResponseWriter)) (args []string, reportPath string) {
	t.Helper()
	const buildSHA = "b18e56fa79cfe20ce0f75df148144b832d92be36"
	withProverCommit(t, buildSHA)
	const org = "70d529e0"
	doc := "query FeatureFlags { featureFlags { key } }"
	digest := goapidigest.Document(doc)
	type registryOp struct {
		Operation      string `json:"operation"`
		DocumentDigest string `json:"document_digest"`
	}
	var ops []registryOp
	for _, name := range goapiproof.KnownOperations() {
		d := "sha256:unused-" + name
		if name == "featureFlags" {
			d = digest
		}
		ops = append(ops, registryOp{Operation: name, DocumentDigest: d})
	}
	registryBody, _ := json.Marshal(struct {
		SchemaDigest string       `json:"schema_digest"`
		Operations   []registryOp `json:"operations"`
	}{SchemaDigest: "sha256:exit", Operations: ops})
	registry := httptest.NewServer(writeStaticJSONHandler(string(registryBody)))
	t.Cleanup(registry.Close)
	buildinfo := httptest.NewServer(writeStaticJSONHandler(`{"commit":"` + buildSHA + `","modified":false}`))
	t.Cleanup(buildinfo.Close)
	edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var parsed struct {
			Query string `json:"query"`
		}
		_ = json.Unmarshal(raw, &parsed)
		w.Header().Set("x-dev-health-build", buildSHA)
		w.Header().Set("x-dev-health-plane", "go")
		w.Header().Set("Content-Type", "application/json")
		if parsed.Query != doc {
			w.WriteHeader(http.StatusNotFound)
			_, _ = fmt.Fprintf(w, `{"errors":[{"message":"This GraphQL document is not registered.","extensions":{"code":%q}}],"data":null}`, goapiproof.UnregisteredDocumentCode)
			return
		}
		onGraphQL(w)
	}))
	t.Cleanup(edge.Close)
	docs, _ := json.Marshal([]map[string]string{{"operation": "featureFlags", "document": doc}})
	docsPath := filepath.Join(t.TempDir(), "documents.json")
	if err := os.WriteFile(docsPath, docs, 0o600); err != nil {
		t.Fatal(err)
	}
	withFakePool(t, &e2ePool{})
	withOrgMinter(t, org, org)
	reportPath = filepath.Join(t.TempDir(), "report.json")
	return []string{
		"-registry-url=" + registry.URL + "/registry",
		"-buildinfo-url=" + buildinfo.URL + "/buildinfo",
		"-edge-url=" + edge.URL + "/graphql",
		"-documents=" + docsPath,
		"-postgres-uri=postgres://fake/ignored",
		"-org=" + org,
		"-artifact-dir=" + t.TempDir(),
		"-recorded-by=harness",
		"-review-evidence=exit-path harness",
		"-report=" + reportPath,
		"-timeout=5s",
	}, reportPath
}

func readGraphQLReport(t *testing.T, path string) report {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read report: %v", err)
	}
	var r report
	if err := json.Unmarshal(raw, &r); err != nil {
		t.Fatalf("decode report: %v (%s)", err, raw)
	}
	// Every report this package's tests read goes through here, so a
	// report written with no mode, on any exit, fails the test that read it.
	switch r.Summary.EdgeMode {
	case goapiproof.EdgeModeGo, goapiproof.EdgeModeUndetermined:
	default:
		t.Fatalf("the report names no edge mode (summary.edge_mode = %q, exit_cause = %q): every exit must say which proof it is a report of\n%s", r.Summary.EdgeMode, r.ExitCause, raw)
	}
	return r
}

// readModeReport reads a report and requires the mode it names.
func readModeReport(t *testing.T, path, mode string) report {
	t.Helper()
	r := readGraphQLReport(t, path)
	if r.Summary.EdgeMode != mode {
		t.Fatalf("report summary edge_mode = %q on exit_cause %q, want %q", r.Summary.EdgeMode, r.ExitCause, mode)
	}
	return r
}

// TestEveryGraphQLExitPathWritesTheReportWithItsCause enumerates each
// way run() can end, from the code: flags refused, a refusal before
// anything is measured, a completed run, a run whose measurement ends in
// a run error, and a SIGTERM delivered mid-run. Every row writes -report
// with its exit_cause and with the mode the command line selected (each
// command line parses: go).
func TestEveryGraphQLExitPathWritesTheReportWithItsCause(t *testing.T) {
	t.Run("flags refused", func(t *testing.T) {
		reportPath := filepath.Join(t.TempDir(), "report.json")
		err := runCLI(t, []string{"-report=" + reportPath, "-org=70d529e0"})
		if err == nil {
			t.Fatal("want a flag refusal")
		}
		if r := readModeReport(t, reportPath, goapiproof.EdgeModeGo); r.ExitCause != exitRefusedBeforeMeasuring || r.ExitDetail == "" {
			t.Fatalf("report = %+v", r)
		}
	})
	t.Run("refused before anything is measured", func(t *testing.T) {
		args, reportPath := exitFixture(t, func(w http.ResponseWriter) { t.Error("a GraphQL request was sent") })
		// exitFixture's own withOrgMinter named both credentials for its
		// own org (the same "70d529e0" literal exitFixture itself uses);
		// override the edge one to a mismatched org here, after
		// exitFixture, so this subtest's runCLI sees the mismatch.
		withOrgMinter(t, "other", "70d529e0")
		if err := runCLI(t, args); !errors.Is(err, goapiproof.ErrCredentialNamesAnotherOrg) {
			t.Fatalf("err = %v", err)
		}
		// The credential is checked by the run's pre-run control probe: the
		// run ends there with its error, and nothing was measured.
		if r := readModeReport(t, reportPath, goapiproof.EdgeModeGo); r.ExitCause != exitCompletedWithRunError || len(r.Outcomes) != 0 {
			t.Fatalf("report = %+v", r)
		}
	})
	t.Run("completed", func(t *testing.T) {
		args, reportPath := exitFixture(t, func(w http.ResponseWriter) { _, _ = w.Write([]byte(`{"data":{"featureFlags":[{"key":"a"}]}}`)) })
		var err error
		captureStdout(t, func() { err = runCLI(t, args) })
		if err != nil {
			t.Fatalf("run: %v", err)
		}
		if r := readModeReport(t, reportPath, goapiproof.EdgeModeGo); r.ExitCause != exitCompleted || r.Summary.Executed != 1 {
			t.Fatalf("report exit_cause=%q executed=%d", r.ExitCause, r.Summary.Executed)
		}
	})
	t.Run("measured, then a run error", func(t *testing.T) {
		args, reportPath := exitFixture(t, func(w http.ResponseWriter) { w.WriteHeader(http.StatusBadGateway) })
		var err error
		captureStdout(t, func() { err = runCLI(t, args) })
		if err == nil {
			t.Fatal("want the run error: nothing was executed")
		}
		r := readModeReport(t, reportPath, goapiproof.EdgeModeGo)
		if r.ExitCause != exitCompletedWithRunError || r.ExitDetail == "" || len(r.Outcomes) == 0 {
			t.Fatalf("report exit_cause=%q detail=%q outcomes=%d", r.ExitCause, r.ExitDetail, len(r.Outcomes))
		}
	})
	t.Run("SIGTERM mid-run", func(t *testing.T) {
		var sent atomic.Bool
		args, reportPath := exitFixture(t, func(w http.ResponseWriter) {
			if sent.CompareAndSwap(false, true) {
				_ = syscall.Kill(os.Getpid(), syscall.SIGTERM)
				time.Sleep(200 * time.Millisecond)
			}
			_, _ = w.Write([]byte(`{"data":{"featureFlags":[{"key":"a"}]}}`))
		})
		var err error
		captureStdout(t, func() { err = runCLI(t, args) })
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want the run stopped by the signal", err)
		}
		if r := readModeReport(t, reportPath, goapiproof.EdgeModeGo); r.ExitCause != exitStoppedBySignal || len(r.Outcomes) == 0 {
			t.Fatalf("report exit_cause=%q outcomes=%d", r.ExitCause, len(r.Outcomes))
		}
	})
}
