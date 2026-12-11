package apiservice

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/platform/config"
)

// transportPin is testdata/transport_pin.json: the response the Go api gives on a route-less app for every
// request in the matrix of Axes (middleware stack: CORS, security headers, request id, unhandled-error shape).
// It is written by the test itself (DHO_PIN_WRITE=1), never by hand; the command is in generated_by.
type transportPin struct {
	GeneratedBy string             `json:"generated_by"`
	Configs     map[string]*string `json:"configs"`
	Axes        struct {
		Config         []string  `json:"config"`
		Method         []string  `json:"method"`
		Origin         []*string `json:"origin"`
		RequestMethod  []*string `json:"access_control_request_method"`
		RequestHeaders []*string `json:"access_control_request_headers"`
		PrivateNetwork []*string `json:"access_control_request_private_network"`
	} `json:"axes"`
	RowLayout []string `json:"row_layout"`
	Responses []struct {
		Status  int                 `json:"status"`
		Body    string              `json:"body"`
		Headers map[string][]string `json:"headers"`
	} `json:"responses"`
	Cases [][7]int `json:"cases"`
}

func loadTransportPin(t *testing.T) transportPin {
	t.Helper()
	raw, err := os.ReadFile("testdata/transport_pin.json")
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	var golden transportPin
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatalf("decode golden: %v", err)
	}
	return golden
}

// serverFor builds the api handler for one golden config through the real
// config.Load, so the origin list is parsed by the production parser.
func serverFor(t *testing.T, origins *string) http.Handler {
	t.Helper()
	env := map[string]string{}
	if origins != nil {
		env["CORS_ALLOWED_ORIGINS"] = *origins
	}
	cfg, err := config.Load(config.Spec{
		Service:   config.APIServiceName,
		LookupEnv: func(key string) (string, bool) { value, ok := env[key]; return value, ok },
	})
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	server, err := NewServer(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), Routes(Deps{}, nil))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	return server.Handler()
}

// transportResponse replays one pinned request against the handler and returns the answer in pin form.
func transportRequest(golden transportPin, handler http.Handler, row [7]int) (*httptest.ResponseRecorder, string) {
	request := httptest.NewRequest(golden.Axes.Method[row[1]], "/api/v1/nope", nil)
	setIf(request, "Origin", golden.Axes.Origin[row[2]])
	setIf(request, "Access-Control-Request-Method", golden.Axes.RequestMethod[row[3]])
	setIf(request, "Access-Control-Request-Headers", golden.Axes.RequestHeaders[row[4]])
	setIf(request, "Access-Control-Request-Private-Network", golden.Axes.PrivateNetwork[row[5]])
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	return recorder, fmt.Sprintf("config=%s %s origin=%v acrm=%v acrh=%v pna=%v", golden.Axes.Config[row[0]], request.Method,
		deref(golden.Axes.Origin[row[2]]), deref(golden.Axes.RequestMethod[row[3]]), deref(golden.Axes.RequestHeaders[row[4]]),
		deref(golden.Axes.PrivateNetwork[row[5]]))
}

func transportHandlers(t *testing.T, golden transportPin) map[string]http.Handler {
	t.Helper()
	handlers := map[string]http.Handler{}
	for _, name := range golden.Axes.Config {
		origins, declared := golden.Configs[name]
		if !declared {
			t.Fatalf("pin config %q has no origin value", name)
		}
		handlers[name] = serverFor(t, origins)
	}
	return handlers
}

// TestTransportPin replays every pinned request against the Go api and requires the same status, body and
// response headers. X-Request-ID is compared for presence only (it is generated fresh when the request
// carries none). DHO_PIN_WRITE=1 rewrites the pin from the Go answers.
func TestTransportPin(t *testing.T) {
	golden := loadTransportPin(t)
	if problem := transportAxesProblem(golden); problem != "" {
		t.Fatalf("the pin is not the matrix written in transport_pin_axes_test.go: %s", problem)
	}

	// The matrix is complete: every combination of the axes appears exactly
	// once, so a trimmed pin cannot pass by covering less.
	want := len(golden.Axes.Config) * len(golden.Axes.Method) * len(golden.Axes.Origin) *
		len(golden.Axes.RequestMethod) * len(golden.Axes.RequestHeaders) * len(golden.Axes.PrivateNetwork)
	if len(golden.Cases) != want || want == 0 {
		t.Fatalf("pin has %d cases, the axes span %d", len(golden.Cases), want)
	}
	seen := make(map[[6]int]bool, len(golden.Cases))
	for _, row := range golden.Cases {
		key := [6]int{row[0], row[1], row[2], row[3], row[4], row[5]}
		if seen[key] {
			t.Fatalf("pin repeats case %v", key)
		}
		seen[key] = true
	}
	handlers := transportHandlers(t, golden)

	if os.Getenv("DHO_PIN_WRITE") == "1" {
		writeTransportPin(t, golden, handlers)
		return
	}
	mismatches := 0
	for _, row := range golden.Cases {
		recorder, label := transportRequest(golden, handlers[golden.Axes.Config[row[0]]], row)
		expected := golden.Responses[row[6]]
		got := normalizedHeaders(recorder.Header())
		if recorder.Code != expected.Status || recorder.Body.String() != expected.Body || !reflect.DeepEqual(got, expected.Headers) {
			mismatches++
			if mismatches <= 5 {
				t.Errorf("%s:\n got  %d %q %v\n want %d %q %v", label, recorder.Code, recorder.Body.String(), got,
					expected.Status, expected.Body, expected.Headers)
			}
		}
	}
	if mismatches > 0 {
		t.Fatalf("%d of %d cases differ from the pin", mismatches, len(golden.Cases))
	}
}

func writeTransportPin(t *testing.T, golden transportPin, handlers map[string]http.Handler) {
	t.Helper()
	type response = struct {
		Status  int                 `json:"status"`
		Body    string              `json:"body"`
		Headers map[string][]string `json:"headers"`
	}
	golden.GeneratedBy = "go: DHO_PIN_WRITE=1 go test ./internal/apiservice -run '^TestTransportPin$'"
	golden.Responses = nil
	index := map[string]int{}
	for i, row := range golden.Cases {
		recorder, _ := transportRequest(golden, handlers[golden.Axes.Config[row[0]]], row)
		answer := response{Status: recorder.Code, Body: recorder.Body.String(), Headers: normalizedHeaders(recorder.Header())}
		key, err := json.Marshal(answer)
		if err != nil {
			t.Fatal(err)
		}
		at, known := index[string(key)]
		if !known {
			at = len(golden.Responses)
			golden.Responses = append(golden.Responses, answer)
			index[string(key)] = at
		}
		golden.Cases[i][6] = at
	}
	raw, err := json.Marshal(golden)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("testdata/transport_pin.json", append(raw, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}

func setIf(request *http.Request, name string, value *string) {
	if value != nil {
		request.Header.Set(name, *value)
	}
}

func deref(value *string) string {
	if value == nil {
		return "<absent>"
	}
	return *value
}

func normalizedHeaders(header http.Header) map[string][]string {
	out := make(map[string][]string, len(header))
	for name, values := range header {
		key := strings.ToLower(name)
		if key == "date" || key == "server" || key == "x-dev-health-plane" || key == "x-dev-health-build" {
			continue // the Go api's own plane/build stamp; asserted by TestServerRawHTTPPin
		}
		if key == "x-request-id" {
			values = []string{"<generated>"}
		}
		sorted := append([]string(nil), values...)
		sort.Strings(sorted)
		out[key] = sorted
	}
	return out
}
