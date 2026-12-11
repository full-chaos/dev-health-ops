package apiservice

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/platform/buildstamp"
	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/version"
)

// rawPin is testdata/raw_http_pin.json.gz (gzip of JSON): the answers of a real `dho api` listener, driven with
// raw HTTP/1.1 request bytes over TCP so no client library normalised the target, the method or a header. It
// covers what a handler-level matrix cannot: request targets the server or mux could rewrite (dot segments,
// repeated slashes, encoded dots and slashes, "*", absolute and authority forms), every method spelling, and
// request-id values. It is written by the test itself (DHO_PIN_WRITE=1), never by hand; the command is in
// generated_by.
type rawPin struct {
	GeneratedBy string `json:"generated_by"`
	Cases       []struct {
		Request string              `json:"request"`
		Method  string              `json:"method"`
		Target  string              `json:"target"`
		Status  int                 `json:"status"`
		Line    string              `json:"status_line"`
		Body    string              `json:"body"`
		Headers map[string][]string `json:"headers"`
	} `json:"cases"`
	Scenarios []struct {
		ID     string   `json:"id"`
		Steps  [][2]any `json:"steps"`
		Expect []string `json:"expect"`
	} `json:"scenarios"`
}

var uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// Header names are compared case-insensitively (RFC 9110; net/http sends canonical names). Date is compared for
// presence (its value is the clock). The Go api sends no Server header; that is asserted, not pinned.

// TestServerRawHTTPPin replays every pinned raw request against a real `dho api` listener and requires the same
// status line, status, body and response headers. A generated X-Request-ID is compared as "a fresh UUID"; an
// echoed one is compared byte for byte. DHO_PIN_WRITE=1 rewrites the pin from the Go answers.
func TestServerRawHTTPPin(t *testing.T) {
	golden := loadRawPin(t)
	if len(golden.Cases) != 103 {
		t.Fatalf("pin has %d cases, want 103", len(golden.Cases))
	}
	address := startRawServer(t)
	write := os.Getenv("DHO_PIN_WRITE") == "1"

	mismatches := 0
	for i, c := range golden.Cases {
		request, err := base64.StdEncoding.DecodeString(c.Request)
		if err != nil {
			t.Fatal(err)
		}
		line, status, body, headers := rawRoundTrip(t, address, request, c.Method)
		got := normalizeRaw(headers)
		if write {
			golden.Cases[i].Line, golden.Cases[i].Status, golden.Cases[i].Body, golden.Cases[i].Headers = line, status, body, latin1Runes(got)
			continue
		}
		if line != c.Line || status != c.Status || body != c.Body || !reflect.DeepEqual(got, normalizeRaw(latin1Bytes(c.Headers))) || len(headers["server"]) != 0 || !stampMatchesAnswerer(c.Headers, headers) {
			mismatches++
			if mismatches <= 8 {
				t.Errorf("%s %.40s:\n got  %s %q %v\n want %s %q %v", c.Method, c.Target, line, body, got, c.Line, c.Body, latin1Bytes(c.Headers))
			}
		}
	}
	if write {
		writeRawPin(t, golden)
		return
	}
	if mismatches > 0 {
		t.Fatalf("%d of %d raw requests differ from the pin", mismatches, len(golden.Cases))
	}
}

// latin1Runes writes header values into the pin one rune per byte, so a value that is not UTF-8 survives JSON.
func latin1Runes(headers map[string][]string) map[string][]string {
	out := make(map[string][]string, len(headers))
	for name, values := range headers {
		for _, value := range values {
			runes := make([]rune, 0, len(value))
			for _, b := range []byte(value) {
				runes = append(runes, rune(b))
			}
			out[name] = append(out[name], string(runes))
		}
	}
	return out
}

// latin1Bytes turns the pin's header values back into the bytes on the wire.
func latin1Bytes(headers map[string][]string) map[string][]string {
	out := make(map[string][]string, len(headers))
	for name, values := range headers {
		for _, value := range values {
			var raw []byte
			for _, r := range value {
				raw = append(raw, byte(r))
			}
			out[name] = append(out[name], string(raw))
		}
	}
	return out
}

func rawRoundTrip(t *testing.T, address string, request []byte, _ string) (string, int, string, map[string][]string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", address, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	if _, err := conn.Write(request); err != nil {
		t.Fatal(err)
	}
	// Every golden request asks for Connection: close, so the response is
	// everything up to EOF. It is parsed from the raw bytes, exactly as the
	// reader parsed the answer, so no header (Connection included) is lost to
	// a client library.
	raw, _ := io.ReadAll(conn)
	return parseRawResponse(t, raw)
}

func parseRawResponse(t *testing.T, raw []byte) (string, int, string, map[string][]string) {
	t.Helper()
	head, body, found := bytes.Cut(raw, []byte("\r\n\r\n"))
	if !found {
		t.Fatalf("no response head in %q", raw)
	}
	lines := strings.Split(string(head), "\r\n")
	fields := strings.SplitN(lines[0], " ", 3)
	if len(fields) < 2 {
		t.Fatalf("bad status line %q", lines[0])
	}
	status, err := strconv.Atoi(fields[1])
	if err != nil {
		t.Fatalf("bad status line %q", lines[0])
	}
	headers := map[string][]string{}
	for _, line := range lines[1:] {
		name, value, _ := strings.Cut(line, ":")
		key := strings.ToLower(strings.TrimSpace(name))
		headers[key] = append(headers[key], strings.TrimSpace(value))
	}
	return lines[0], status, string(bytes.ToValidUTF8(body, []byte("?"))), headers
}

func firstLine(request []byte) []byte {
	line, _, _ := bytes.Cut(request, []byte("\r\n"))
	return line
}

// stampMatchesAnswerer asserts the plane stamp on the answers the handler stack wrote (they carry the security
// headers); a parser refusal is written by net/http before any handler and carries no stamp.
func stampMatchesAnswerer(pinned, goHeaders map[string][]string) bool {
	if len(pinned["strict-transport-security"]) == 0 {
		return len(goHeaders["x-dev-health-plane"]) == 0
	}
	return planeStampDecided(goHeaders)
}

// planeStampDecided: the Go api stamps x-dev-health-plane: go on every
// response so the REST prover can tell which plane answered. The stamp is
// asserted here, not compared.
func planeStampDecided(goHeaders map[string][]string) bool {
	plane := goHeaders["x-dev-health-plane"]
	if len(plane) != 1 || plane[0] != "go" {
		return false
	}
	// The build header names this binary's commit whenever it has one; a
	// binary with no commit stamp carries none (see buildstamp.IsKnownBuild).
	build := goHeaders["x-dev-health-build"]
	commit := strings.TrimSpace(version.Current("api").Commit)
	if !buildstamp.IsKnownBuild(commit) {
		return len(build) == 0
	}
	return len(build) == 1 && build[0] == commit
}

func normalizeRaw(headers map[string][]string) map[string][]string {
	out := map[string][]string{}
	for name, values := range headers {
		key := strings.ToLower(name)
		if key == "server" {
			continue // asserted separately, see serverHeaderDecided
		}
		if key == "x-dev-health-plane" || key == "x-dev-health-build" {
			continue // asserted separately, see planeStampDecided
		}
		copied := append([]string(nil), values...)
		if key == "date" {
			copied = []string{"<present>"}
		}
		if key == "x-request-id" {
			for index, value := range copied {
				if uuidPattern.MatchString(value) {
					copied[index] = "<fresh uuid>"
				}
			}
		}
		sort.Strings(copied)
		out[key] = copied
	}
	return out
}

// TestConnectionScenariosPin replays the pinned multi-step connection scenarios (keep-alive reuse inside and
// past the idle timeout, pipelining, HTTP/1.0 keep-alive, fragmented header delivery) with the same pauses
// against a live dho api listener. net/http answers an HTTP/1.0 request with an HTTP/1.0 status line and closes
// after it; it accepts a header delivered in fragments exactly as it accepts the same bytes in one read.
func TestConnectionScenariosPin(t *testing.T) {
	golden := loadRawPin(t)
	if len(golden.Scenarios) != 6 {
		t.Fatalf("%d scenarios, want 6", len(golden.Scenarios))
	}
	address := startRawServer(t)
	write := os.Getenv("DHO_PIN_WRITE") == "1"
	results := make([][]string, len(golden.Scenarios))
	for i, scenario := range golden.Scenarios {
		t.Run(scenario.ID, func(t *testing.T) {
			t.Parallel()
			got := runScenario(t, address, scenario.Steps)
			if write {
				results[i] = got
				return
			}
			if !reflect.DeepEqual(got, scenario.Expect) {
				t.Fatalf("got %q, want %q", got, scenario.Expect)
			}
		})
	}
	if write {
		t.Cleanup(func() {
			if problem := scenarioWriteProblem(len(golden.Scenarios), results, t.Failed()); problem != "" {
				t.Errorf("the pin is not written: %s", problem)
				return
			}
			for i := range golden.Scenarios {
				golden.Scenarios[i].Expect = results[i]
			}
			writeRawPin(t, golden)
		})
	}
}

// scenarioWriteProblem is "" when a write run may rewrite the pin: every scenario reported a non-empty result
// and nothing failed. A -run filter leaves the skipped scenarios empty; a failed scenario leaves a result that
// is not the Go answer.
func scenarioWriteProblem(scenarios int, results [][]string, failed bool) string {
	switch {
	case scenarios == 0:
		return "no scenarios"
	case failed:
		return "a scenario failed"
	case len(results) != scenarios:
		return fmt.Sprintf("%d results for %d scenarios", len(results), scenarios)
	}
	for i, result := range results {
		if len(result) == 0 {
			return fmt.Sprintf("scenario %d reported no result (a -run filter?)", i)
		}
	}
	return ""
}

func runScenario(t *testing.T, address string, steps [][2]any) []string {
	t.Helper()
	conn, err := net.DialTimeout("tcp", address, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	reader := &scenarioReader{conn: conn}
	var results []string
	for _, step := range steps {
		switch step[0] {
		case "send":
			payload, err := base64.StdEncoding.DecodeString(step[1].(string))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := conn.Write(payload); err != nil {
				results = append(results, "SEND-FAILED")
			}
		case "sleep":
			time.Sleep(time.Duration(step[1].(float64) * float64(time.Second)))
		case "read":
			results = append(results, reader.readResponse())
		default:
			t.Fatalf("unknown step %v", step[0])
		}
	}
	return results
}

// scenarioReader reads one Content-Length-framed response at a time, the
// way a client reads, reporting EOF when the server closed first.
type scenarioReader struct {
	conn net.Conn
	buf  []byte
}

func (r *scenarioReader) readResponse() string {
	_ = r.conn.SetReadDeadline(time.Now().Add(15 * time.Second))
	chunk := make([]byte, 65536)
	for !bytes.Contains(r.buf, []byte("\r\n\r\n")) {
		n, err := r.conn.Read(chunk)
		r.buf = append(r.buf, chunk[:n]...)
		if err != nil && !bytes.Contains(r.buf, []byte("\r\n\r\n")) {
			if len(r.buf) == 0 {
				return "EOF"
			}
			return "PARTIAL"
		}
	}
	head, rest, _ := bytes.Cut(r.buf, []byte("\r\n\r\n"))
	lines := strings.Split(string(head), "\r\n")
	length := 0
	for _, line := range lines[1:] {
		name, value, _ := strings.Cut(line, ":")
		if strings.EqualFold(strings.TrimSpace(name), "content-length") {
			length, _ = strconv.Atoi(strings.TrimSpace(value))
		}
	}
	for len(rest) < length {
		n, err := r.conn.Read(chunk)
		rest = append(rest, chunk[:n]...)
		if err != nil {
			break
		}
	}
	r.buf = append([]byte(nil), rest[min(length, len(rest)):]...)
	return lines[0]
}

func loadRawPin(t *testing.T) rawPin {
	t.Helper()
	file, err := os.Open("testdata/raw_http_pin.json.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	unzipped, err := gzip.NewReader(file)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(unzipped)
	if err != nil {
		t.Fatal(err)
	}
	var golden rawPin
	if err := json.Unmarshal(raw, &golden); err != nil {
		t.Fatal(err)
	}
	return golden
}

func writeRawPin(t *testing.T, golden rawPin) {
	t.Helper()
	golden.GeneratedBy = "go: DHO_PIN_WRITE=1 go test ./internal/apiservice -run '^(TestServerRawHTTPPin|TestConnectionScenariosPin)$'"
	raw, err := json.Marshal(golden)
	if err != nil {
		t.Fatal(err)
	}
	var packed bytes.Buffer
	zipper := gzip.NewWriter(&packed)
	if _, err := zipper.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := zipper.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("testdata/raw_http_pin.json.gz", packed.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

// startRawServer starts the real api listener, configured through the
// production config.Load, on a free port.
func startRawServer(t *testing.T) string {
	// A test binary carries no commit stamp; give it one so the build half
	// of the provenance stamp is pinned by planeStampDecided too.
	previous := version.Commit
	version.Commit = "rawgolden0123456789abcdef0123456789abcdef01"
	t.Cleanup(func() { version.Commit = previous })
	t.Helper()
	cfg, err := config.Load(config.Spec{Service: config.APIServiceName, LookupEnv: func(key string) (string, bool) {
		if key == "DEV_HEALTH_API_ADDR" {
			return "127.0.0.1:0", true
		}
		return "", false
	}})
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewServer(cfg, quietLogger(), Routes(Deps{}, nil))
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Shutdown(context.Background()) })
	return server.Address()
}
