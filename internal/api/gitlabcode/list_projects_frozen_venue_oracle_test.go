package gitlabcode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/api/restcore"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/programoracle"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/venueoracle"
	"regexp"
)

type scripted struct {
	Status  int         `json:"-"`
	Headers [][2]string `json:"-"`
	Body    string      `json:"-"`
}

func (s scripted) MarshalJSON() ([]byte, error) {
	headers := s.Headers
	if headers == nil {
		headers = [][2]string{}
	}
	return json.Marshal([]any{s.Status, headers, []byte(s.Body)})
}

type scenario struct {
	Base string `json:"base"`
	// Group nil is group_name=None: the /projects listing.
	Group      *string `json:"group"`
	Search     string  `json:"search,omitempty"`
	Pattern    string  `json:"pattern,omitempty"`
	Membership bool    `json:"membership,omitempty"`
	Max        *string `json:"max,omitempty"`
	// Loose compares only the exception class of a failure: the text of a
	// transport error is httpx's in Python and Go's here.
	Loose     bool       `json:"loose,omitempty"`
	Responses []scripted `json:"responses"`
}

func ok(body string, headers ...[2]string) scripted { return scripted{200, headers, body} }
func status(code int, body string, headers ...[2]string) scripted {
	return scripted{code, headers, body}
}

// Transport failures: the status field carries the kind the transports raise.
const (
	failConnect  = -1
	failTimeout  = -2
	failProtocol = -3
	failRead     = -4
)

// timeoutError is a net.Error that timed out.
type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func repeat(n int, response scripted) []scripted {
	out := make([]scripted, n)
	for index := range out {
		out[index] = response
	}
	return out
}

func fullPage(offset int) string {
	var items []string
	for index := 0; index < perPage; index++ {
		items = append(items, fmt.Sprintf(`{"id": %d, "name": "p%d", "path_with_namespace": "g/p%d"}`, offset+index, offset+index, offset+index))
	}
	return "[" + strings.Join(items, ", ") + "]"
}

func listScenarios() []scenario {
	base := "http://gitlab.test"
	base0 := base
	two := `[{"id": 1, "name": "api", "path_with_namespace": "grp/api"}, {"id": 2, "name": "web", "path_with_namespace": "grp/sub/web"}]`
	var out []scenario
	add := func(group string, responses ...scripted) {
		out = append(out, scenario{Base: base, Group: &group, Responses: responses})
	}
	add("grp", ok(two))
	add("grp", ok(`[]`))
	add("grp", ok(two, [2]string{"X-Next-Page", "2"}), ok(`[{"id": 3, "name": "three"}]`, [2]string{"X-Next-Page", ""}))
	add("grp", ok(two, [2]string{"X-Next-Page", " 3 "}), ok(`[{"id": 3, "name": "three"}]`))
	add("grp", ok(two, [2]string{"X-Next-Page", "abc"}), ok(`[{"id": 3}]`))
	// Python's int is unbounded, so any page number the header names is
	// requested: past 32 and 64 bits, negative, zero, and int()'s own forms;
	// a value beyond int()'s 4300-digit limit stops.
	for _, header := range []string{"2147483648", "9223372036854775808", "123456789012345678901234567890", "-3", "0", " +0_7 ", strings.Repeat("9", 4300), strings.Repeat("9", 4301)} {
		add("grp", ok(two, [2]string{"X-Next-Page", header}), ok(`[{"id": 3, "name": "three"}]`))
	}
	add("grp", ok(fullPage(0)), ok(`[]`))
	add("grp", ok(fullPage(0)), ok(fullPage(100)), ok(two))
	add("grp", ok(`[1, "x", null, {"id": " 7 ", "name": null, "path": "only-path"}, {"id": 3.9, "name": 5}, {"id": true, "name": [1, "a"]},
{"id": "7.5", "name": ""}, {"id": 123456789012345678901234567890, "name": "big"}, {"id": NaN, "name": {"a": 1}}, {"name": "noid", "path_with_namespace": "grp/noid"},
{"id": "١٢", "name": "arabic"}, {"id": 1e20, "name": "float"}, {"id": 4, "name": "x", "path_with_namespace": "", "path": ""}]`))
	add("grp", ok(`[{"id": 1, "name": "a", "star_count": Infinity}]`))
	add("grp", ok(`[{"id": -Infinity, "name": "a"}]`))
	add("grp", ok(`[{"id": 1, "name": "a", "forks_count": 1e400}]`))
	add("grp", status(401, `{"message": "401 Unauthorized"}`))
	add("grp", status(404, `{"message": "404 Group Not Found"}`))
	add("a/b c", status(404, `{"message": "404 Group Not Found"}`))
	add("grüppe?&#", status(404, `{}`))
	add("grp", status(403, `{"message": "403 Forbidden"}`))
	add("grp", status(403, "bad \xff\xfe bytes"))
	add("grp", repeat(5, status(403, `{}`, [2]string{"Retry-After", "0"}))...)
	add("grp", repeat(5, status(403, `{}`, [2]string{"RateLimit-Remaining", "0"}))...)
	add("grp", append(repeat(4, status(403, `{}`, [2]string{"Retry-After", "x"})), ok(two))...)
	add("grp", repeat(5, status(429, `{}`))...)
	add("grp", repeat(5, status(500, "boom"))...)
	add("grp", status(502, "x"), status(503, "y"), ok(two))
	add("grp", status(501, "not implemented"))
	add("grp", status(418, "teapot"))
	add("grp", status(422, `{"error": "bad"}`))
	add("grp", status(302, "", [2]string{"Location", "https://elsewhere/x"}))
	add("grp", status(301, ""))
	add("grp", ok(`{"message": "not a list"}`))
	add("grp", ok(`"text"`))
	add("grp", ok(`null`))
	add("grp", ok(`3.5`))
	add("grp", ok(`oops`))
	add("grp", ok(``))
	add("grp", ok("[\n{\"id\": 1,}\n]"))
	add("grp", ok(two), ok(two))
	// Corpus gaps the CHAOS-7532 vet named (follow-up): an empty page that still names a next page, a full page whose
	// X-Next-Page is empty, and every JSON type a body can have where a list is expected.
	add("grp", ok(`[]`, [2]string{"X-Next-Page", "2"}), ok(two))
	add("grp", ok(`[]`, [2]string{"X-Next-Page", "2"}), ok(`[]`, [2]string{"X-Next-Page", "3"}), ok(two))
	add("grp", ok(fullPage(0), [2]string{"X-Next-Page", ""}), ok(two))
	add("grp", ok(fullPage(0), [2]string{"X-Next-Page", ""}), ok(fullPage(100)), ok(two))
	add("grp", ok(fullPage(0), [2]string{"X-Next-Page", " "}), ok(two))
	add("grp", ok(fullPage(0), [2]string{"X-Next-Page", "x"}), ok(two))
	add("grp", ok(two, [2]string{"X-Next-Page", ""}), ok(two))
	add("grp", ok(two, [2]string{"X-Next-Page", "2"}, [2]string{"X-Next-Page", "3"}), ok(two), ok(two))
	for _, body := range []string{`true`, `false`, `7`, `0`, `-1`, `1.5`, `1e3`, `"x"`, `""`, `[]`, `{}`, `{"a": [1]}`, `null`} {
		add("grp", ok(body))
	}
	prefix := "grp"
	out = append(out, scenario{Base: "http://gitlab.test/prefix/", Group: &prefix, Responses: []scripted{status(404, "")}})
	out = append(out, listOptionScenarios()...)
	// A timeout and a failure to connect are retried, any other transport
	// error is raised at once (the core's retry filter, shared with GitHub).
	for _, kind := range []int{failConnect, failTimeout, failProtocol, failRead} {
		group := "grp"
		out = append(out, scenario{Base: base0, Group: &group, Loose: true, Responses: repeat(6, scripted{Status: kind})})
		out = append(out, scenario{Base: base0, Group: nil, Loose: true, Responses: []scripted{{Status: kind}, ok(`[{"id": 1, "name": "a"}]`)}})
		out = append(out, scenario{Base: base0, Group: &group, Loose: true, Responses: []scripted{ok(fullPage(0)), {Status: kind}, ok(`[{"id": 1, "name": "a"}]`)}})
	}
	return out
}

// listOptionScenarios are the keyword arguments the credential repo
// listing passes: the membership and group listings, search, pattern and
// max_projects, over pages the cap does and does not reach.
func listOptionScenarios() []scenario {
	base := "http://gitlab.test"
	named := `[{"id": 1, "name": "api", "path_with_namespace": "Grp/API", "description": "the api", "web_url": "http://gitlab.test/grp/api"},
{"id": 2, "name": "web", "path_with_namespace": "grp/sub/web", "description": null, "web_url": null},
{"id": 3, "name": "docs", "path_with_namespace": "other/docs"}, {"id": 4, "name": "\u00c4rger", "path_with_namespace": "grp/\u00c4rger", "description": 5, "web_url": ["x"]}]`
	str := func(s string) *string { return &s }
	var out []scenario
	add := func(group *string, mutate func(*scenario), responses ...scripted) {
		s := scenario{Base: base, Group: group, Responses: responses}
		if mutate != nil {
			mutate(&s)
		}
		out = append(out, s)
	}
	// The membership listing and the group listing, with and without search.
	add(nil, func(s *scenario) { s.Membership = true }, ok(named))
	add(nil, nil, ok(named))
	add(nil, func(s *scenario) { s.Membership = true; s.Search = "ap i&x=y" }, ok(named))
	add(str("grp"), func(s *scenario) { s.Search = "a b/c?d#e~f*g\u00e9" }, ok(named))
	add(str("grp"), func(s *scenario) { s.Search = "" }, ok(named))
	// A pattern is fnmatch-ed against the lowered full name; it lifts the
	// fetch cap and never reaches the server.
	add(nil, func(s *scenario) { s.Pattern = "*api*" }, ok(named))
	add(nil, func(s *scenario) { s.Pattern = "*GRP/*"; s.Membership = true }, ok(named))
	add(nil, func(s *scenario) { s.Pattern = "*[a-c]*" }, ok(named))
	add(nil, func(s *scenario) { s.Pattern = "*zzz*" }, ok(named))
	add(str("grp"), func(s *scenario) { s.Pattern = "*"; s.Search = "s" }, ok(named))
	// max_projects: kept count, the fetch cap and its slice.
	for _, max := range []string{"1", "2", "3", "4", "5", "100", "101", "0", "-1", "-3", "-4", "-9", "99999999999999999999999999", "-99999999999999999999999999"} {
		max := max
		add(nil, func(s *scenario) { s.Max = &max; s.Membership = true }, ok(named))
	}
	for _, max := range []string{"1", "150", "0", "-1", "250"} {
		max := max
		add(nil, func(s *scenario) { s.Max = &max }, ok(fullPage(0)), ok(fullPage(100)), ok(fullPage(200)), ok(named))
	}
	for _, max := range []string{"1", "150", "0", "-1"} {
		max := max
		add(nil, func(s *scenario) { s.Max = &max; s.Pattern = "*p1*" }, ok(fullPage(0)), ok(fullPage(100)), ok(named))
	}
	// Errors carry the listing's own operation text.
	add(nil, nil, status(401, `{}`))
	add(nil, nil, status(404, `{"message": "404 Not Found"}`))
	add(nil, func(s *scenario) { s.Search = "x y" }, status(404, `{}`))
	add(nil, nil, status(403, `{"message": "403 Forbidden"}`))
	add(nil, nil, status(429, `{}`, [2]string{"Retry-After", "1"}), ok(named))
	add(nil, nil, repeat(5, status(500, "boom"))...)
	add(nil, nil, status(418, "teapot"))
	for _, body := range []string{`true`, `false`, `7`, `1.5`, `"x"`, `null`, `{}`} {
		add(nil, nil, ok(body))
		add(nil, func(s *scenario) { s.Membership = true; s.Pattern = "*a*" }, ok(body))
	}
	// max_projects that is an exact multiple of the page size, with more pages behind it, plain and with membership.
	for _, max := range []string{"100", "200", "300", "101", "199", "201"} {
		max := max
		add(nil, func(s *scenario) { s.Max = &max }, ok(fullPage(0)), ok(fullPage(100)), ok(fullPage(200)), ok(fullPage(300)))
		add(str("grp"), func(s *scenario) { s.Max = &max }, ok(fullPage(0)), ok(fullPage(100)), ok(fullPage(200)), ok(fullPage(300)))
		add(nil, func(s *scenario) { s.Max = &max; s.Membership = true }, ok(fullPage(0), [2]string{"X-Next-Page", "2"}), ok(fullPage(100), [2]string{"X-Next-Page", "3"}), ok(fullPage(200)))
	}
	add(nil, nil, ok(`{"not": "a list"}`))
	add(nil, nil, ok(`[1, {"id": 1, "name": "a", "star_count": Infinity}]`))
	add(nil, func(s *scenario) { s.Max = str("1") }, ok(`[{"id": 1, "name": "ok"}, {"id": 2, "name": "b", "star_count": Infinity}]`))
	add(nil, func(s *scenario) { s.Max = str("2") }, ok(`[{"id": 1, "name": "ok"}, {"id": 2, "name": "b", "star_count": Infinity}]`))
	add(nil, func(s *scenario) { s.Pattern = "*ok*" }, ok(`[{"id": 1, "name": "ok"}, {"id": 2, "name": "b", "forks_count": Infinity}]`))
	add(nil, nil, ok(`[{"id": 1, "name": "n", "path_with_namespace": "", "path": "", "description": "", "web_url": ""}, {"id": 2, "description": 0, "web_url": false}, {"id": 3, "description": {"a": [1, null]}, "web_url": 1.5}]`))
	return out
}

// scriptedTransport answers each request with the next scripted response
// and records the URL and token it was sent with.
type scriptedTransport struct {
	responses []scripted
	seen      [][2]string
}

func (s *scriptedTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	s.seen = append(s.seen, [2]string{request.URL.String(), request.Header.Get("PRIVATE-TOKEN")})
	next := scripted{Status: 599}
	if len(s.responses) > 0 {
		next, s.responses = s.responses[0], s.responses[1:]
	}
	switch next.Status {
	case failConnect:
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	case failTimeout:
		return nil, &net.OpError{Op: "read", Net: "tcp", Err: timeoutError{}}
	case failProtocol:
		return nil, errors.New("http: server closed idle connection")
	case failRead:
		return nil, &net.OpError{Op: "read", Net: "tcp", Err: errors.New("connection reset by peer")}
	}
	headers := http.Header{}
	for _, pair := range next.Headers {
		headers.Add(pair[0], pair[1])
	}
	return &http.Response{StatusCode: next.Status, Header: headers, Body: io.NopCloser(bytes.NewReader([]byte(next.Body))), Request: request}, nil
}

// TestListProjectsVenueOracleMatchesFrozenPython requires the Go client to
// send the same requests (URL, page, per_page, token) and to answer the
// same projects, or fail with the same exception text, as the api's own
// GitLabCodeClient.list_projects for the same scripted GitLab responses:
// pagination by X-Next-Page and by page size, _map_project's coercions,
// every status class, the retry attempts, and malformed bodies.
func TestListProjectsVenueOracleMatchesFrozenPython(t *testing.T) {
	scenarios := listScenarios()
	input, err := json.Marshal(scenarios)
	if err != nil {
		t.Fatal(err)
	}
	output := frozenPython(t, "list-projects.golden.json",
		programoracle.Program{Name: "list-projects", Stdin: []byte(input)})[0]
	lines := strings.Split(strings.TrimSpace(string(output)), "\n")
	var want []struct {
		Requests [][2]*string    `json:"requests"`
		Result   json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &want); err != nil || len(want) != len(scenarios) {
		t.Fatalf("decode: %v (%d of %d)\n%s", err, len(want), len(scenarios), output)
	}
	for index, s := range scenarios {
		transport := &scriptedTransport{responses: s.Responses}
		client := Client{BaseURL: s.Base, Token: "tok", HTTP: &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
			Sleep: func(context.Context, time.Duration) error { return nil }}
		options := ListOptions{Group: s.Group, Search: s.Search, Pattern: s.Pattern, Membership: s.Membership}
		if s.Max != nil {
			options.MaxProjects, _ = new(big.Int).SetString(*s.Max, 10)
		}
		projects, err := client.ListProjects(context.Background(), options)
		var got any
		if err != nil {
			class := "error"
			if typed, ok := err.(*Error); ok {
				class = typed.Class
			}
			got = class + ": " + err.Error()
		} else {
			rows := [][]any{}
			for _, project := range projects {
				rows = append(rows, []any{project.ID.String(), project.Name, project.FullName, jsonOf(t, project.Description), jsonOf(t, project.URL)})
			}
			got = rows
		}
		var pythonResult any
		_ = json.Unmarshal(want[index].Result, &pythonResult)
		// CHAOS-7927: a redirect error of Go names the scheme and host of the Location only; Python's text carries the raw
		// header (userinfo, path, query). The recorded Python text is read through the same reduction, so the rest of the
		// message is still compared byte for byte.
		if text, ok := pythonResult.(string); ok {
			pythonResult = reduceRedirectTarget(text)
		}
		// CHAOS-9593: Go hides a base-path segment that is not an accepted form (api, v3, v4, gitlab, github); the recorded
		// Python text shows the plain relative root "prefix" of scenario 65 as it is.
		if text, ok := pythonResult.(string); ok {
			pythonResult = strings.Replace(text, "/prefix/api/v4/", "/[REDACTED]/api/v4/", 1)
		}
		// CHAOS-7948: Go's 404 text names the provider and the operation only; the recorded Python text ends with the request
		// URL. Only that tail (after the last ": ") is cut from the recorded text; the rest is still compared byte for byte.
		if text, ok := pythonResult.(string); ok {
			reduced, problem := reduceNotFoundURLTail(text)
			if problem != "" {
				t.Errorf("scenario %d (%s): %s: %s", index, describe(s), problem, text)
			}
			pythonResult = reduced
		}
		if s.Loose {
			if text, ok := got.(string); ok {
				got, _, _ = strings.Cut(text, ": ")
			}
			if text, ok := pythonResult.(string); ok {
				pythonResult, _, _ = strings.Cut(text, ": ")
			}
			// Go names every transport error it raises at once TransportError;
			// Python names the httpx exception (raised at once, not retried).
			if got == "TransportError" && (pythonResult == "RemoteProtocolError" || pythonResult == "ReadError") {
				got = pythonResult
			}
		}
		gotResult, _ := json.Marshal(got)
		wantResult, _ := json.Marshal(pythonResult)
		if string(gotResult) != string(wantResult) {
			t.Errorf("scenario %d (%s): result\n go     %s\n python %s", index, describe(s), gotResult, wantResult)
		}
		var pythonRequests [][2]string
		for _, request := range want[index].Requests {
			pair := [2]string{}
			if request[0] != nil {
				pair[0] = *request[0]
			}
			if request[1] != nil {
				pair[1] = *request[1]
			}
			pythonRequests = append(pythonRequests, pair)
		}
		if fmt.Sprint(transport.seen) != fmt.Sprint(pythonRequests) {
			t.Errorf("scenario %d (%s): requests\n go     %v\n python %v", index, describe(s), transport.seen, pythonRequests)
		}
	}
	t.Logf("%d scenarios compared", len(scenarios))
	venueoracle.WriteGoOnlyProof(t, "Go's code-host listing against the frozen requests and results of Python's client")
}

// jsonOf is a decoded JSON value as plain Go data, for comparison.
func jsonOf(t *testing.T, value pyjson.Value) any {
	t.Helper()
	text, err := pyjson.Dumps(value)
	if err != nil {
		t.Fatal(err)
	}
	var out any
	if err := json.Unmarshal([]byte(text), &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// describe names a scenario in a failure.
func describe(s scenario) string {
	group := "<none>"
	if s.Group != nil {
		group = *s.Group
	}
	max := "<none>"
	if s.Max != nil {
		max = *s.Max
	}
	return fmt.Sprintf("group=%s search=%q pattern=%q membership=%v max=%s", group, s.Search, s.Pattern, s.Membership, max)
}

// reduceNotFoundURLTail cuts the request URL from the end of a recorded Python 404 text (CHAOS-7948, D7948). Any other text is
// returned as it is. A 404 text whose tail is not a URL, or that has no ": ", is returned unchanged with a problem.
func reduceNotFoundURLTail(text string) (reduced, problem string) {
	if !strings.HasPrefix(text, "NotFoundException: ") || !strings.Contains(text, " resource not found on ") {
		return text, ""
	}
	cut := strings.LastIndex(text, ": ")
	if cut < 0 {
		return text, "a 404 text with no \": \""
	}
	if tail := text[cut+2:]; !strings.HasPrefix(tail, "http://") && !strings.HasPrefix(tail, "https://") {
		return text, "a 404 text whose tail is not a URL"
	}
	return text[:cut], ""
}

func TestReduceNotFoundURLTailTouchesOnly404Texts(t *testing.T) {
	for _, same := range []string{
		"APIException: gitlab server error on project:GET /projects: 500 - boom: http://gitlab.test/api/v4/projects",
		"AuthenticationException: gitlab forbidden on project:GET /projects: http://gitlab.test/x",
		"[[1, \"a\"]]",
	} {
		if got, problem := reduceNotFoundURLTail(same); got != same || problem != "" {
			t.Fatalf("reduceNotFoundURLTail(%q) = %q, %q; want it unchanged", same, got, problem)
		}
	}
	if got, problem := reduceNotFoundURLTail("NotFoundException: gitlab resource not found on project:GET /projects: http://gitlab.test/api/v4/projects?page=1"); got != "NotFoundException: gitlab resource not found on project:GET /projects" || problem != "" {
		t.Fatalf("a 404 text: %q, %q", got, problem)
	}
	for _, bad := range []string{
		"NotFoundException: gitlab resource not found on project:GET /projects: not a url",
		"NotFoundException gitlab resource not found on project",
	} {
		if _, problem := reduceNotFoundURLTail(bad); problem == "" && strings.HasPrefix(bad, "NotFoundException: ") {
			t.Fatalf("no problem raised for %q", bad)
		}
	}
}

var redirectTargetPattern = regexp.MustCompile(`(unexpected redirect on .*?: HTTP \d+ -> )([^;]*)(;)`)

// reduceRedirectTarget replaces the Location of a recorded redirect error text by what Go's text carries (restcore.RedirectTarget).
func reduceRedirectTarget(text string) string {
	return redirectTargetPattern.ReplaceAllStringFunc(text, func(match string) string {
		parts := redirectTargetPattern.FindStringSubmatch(match)
		if parts[2] == "<no Location header>" {
			return match // Python and Go say the same when there is no header
		}
		return parts[1] + restcore.RedirectTarget(parts[2]) + parts[3]
	})
}
