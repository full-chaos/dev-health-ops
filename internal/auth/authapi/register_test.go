package authapi

import (
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/full-chaos/dev-health-ops/internal/auth/httpapi"
	"github.com/full-chaos/dev-health-ops/internal/auth/identity/local"
)

func registerEnv(t *testing.T, value string) {
	t.Helper()
	previous := registerGetenv
	registerGetenv = func(string) string { return value }
	t.Cleanup(func() { registerGetenv = previous })
}

const registerBody = `{"email":"newcomer@example.com","password":"Correct-horse-battery-9","full_name":"New Comer","org_name":"Ignored Org"}`

func TestRegisterRouteIsMountedAsGoAPIsPattern(t *testing.T) {
	registerEnv(t, "")
	c := newCredFixture(t)
	routes, err := CredentialRoutes(CredentialDeps{Flows: &local.Flows{}, Sessions: c.sessions, Users: c.users, Issuer: c.issuer, Limits: mustLimits(t, httpapi.NewMemoryCounters(nil)), Actors: c.actors})
	if err != nil {
		t.Fatal(err)
	}
	for _, route := range routes {
		if route.Method == http.MethodPost && route.Pattern == "/api/v1/auth/register" {
			return
		}
	}
	t.Fatal("POST /api/v1/auth/register is not mounted")
}

func TestRegisterRouteAnswersAcceptedForNewAndTakenAddress(t *testing.T) {
	registerEnv(t, "")
	newcomer, taken := newCredFixture(t), newCredFixture(t)
	a := newcomer.call(http.MethodPost, PatternRegister, registerBody, nil)
	b := taken.call(http.MethodPost, PatternRegister, `{"email":"`+credKnownEmail+`","password":"Correct-horse-battery-9"}`, nil)
	const want = `{"message":"Check your email to continue"}`
	if a.Code != http.StatusAccepted || b.Code != http.StatusAccepted || a.Body.String() != want || b.Body.String() != want {
		t.Fatalf("new %d %s, taken %d %s", a.Code, a.Body, b.Code, b.Body)
	}
	if len(newcomer.fakes.provisioned) != 1 || len(taken.fakes.provisioned) != 0 {
		t.Fatalf("provision calls new %d taken %d, want 1 and 0", len(newcomer.fakes.provisioned), len(taken.fakes.provisioned))
	}
	if _, ok := newcomer.linkFor(local.PurposeEmailVerification); !ok {
		t.Fatal("a new sign-up got no verification link")
	}
	if len(taken.fakes.mails) != 1 || taken.fakes.mails[0].Purpose != local.PurposeAccountExists {
		t.Fatal("a taken address got no account-exists notice")
	}
	if len(a.Result().Cookies()) != 0 {
		t.Fatal("register set a cookie")
	}
}

// shapeOf is "<status> <shape>" of a JSON answer: detail[] for a validation
// list, detail{keys} message for a detail object, detail text for a string,
// {keys} message for a plain object; errors is written errors[].
func shapeOf(t *testing.T, status int, body string) string {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal([]byte(body), &doc); err != nil {
		t.Fatalf("answer is not a JSON object: %v: %.80s", err, body)
	}
	keysOf := func(object map[string]any) (string, string) {
		keys := make([]string, 0, len(object))
		for key := range object {
			if key == "errors" {
				key = "errors[]"
			}
			keys = append(keys, key)
		}
		sort.Strings(keys)
		message, _ := object["message"].(string)
		return "{" + strings.Join(keys, ",") + "}", message
	}
	out := strconv.Itoa(status) + " "
	switch detail := doc["detail"].(type) {
	case []any:
		return out + "detail[]"
	case string:
		return out + "detail " + detail
	case map[string]any:
		keys, message := keysOf(detail)
		return strings.TrimSpace(out + "detail" + keys + " " + message)
	}
	keys, message := keysOf(doc)
	return strings.TrimSpace(out + keys + " " + message)
}

// goAPIForwardedRows are the rows go-api does not answer itself: past validation and the limiter it forwards the
// sign-up to auth-service, so the frozen golden (the Python plane's recording) is not go-api's answer.
var goAPIForwardedRows = map[string]struct{}{"password_policy": {}, "password_over_72_bytes": {}}

func TestRegisterRouteRefusalsMatchTheCheckedInTable(t *testing.T) {
	registerEnv(t, "")
	oracleRows := map[string]struct {
		Name   string `json:"name"`
		Status int    `json:"status"`
		Body   string `json:"body"`
	}{}
	raw, err := os.ReadFile(filepath.Join("..", "..", "apiservice", "authflowvenue", "testdata", "golden", "auth-flow-venue-oracle.json"))
	if err != nil {
		t.Fatal(err)
	}
	var oracle struct {
		Requests []struct {
			Name   string `json:"name"`
			Status int    `json:"status"`
			Body   string `json:"body"`
		} `json:"requests"`
	}
	if err := json.Unmarshal(raw, &oracle); err != nil {
		t.Fatal(err)
	}
	for _, row := range oracle.Requests {
		oracleRows[row.Name] = struct {
			Name   string `json:"name"`
			Status int    `json:"status"`
			Body   string `json:"body"`
		}(row)
	}
	registerSource, err := os.ReadFile(filepath.Join("..", "..", "api", "session", "register.go"))
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]struct{ body, oracle string }{
		"malformed_body":         {`{not json`, "register: malformed json"},
		"invalid_email":          {`{"email":"not an address","password":"Correct-horse-battery-9"}`, "register: invalid email"},
		"password_too_short":     {`{"email":"a@example.com","password":"short"}`, "register: password 7 chars"},
		"password_policy":        {`{"email":"a@example.com","password":"aaaaaaaaaaaa"}`, "register: policy, too short"},
		"password_over_72_bytes": {`{"email":"a@example.com","password":"Aa1-` + strings.Repeat("é", 40) + `"}`, "register: password over 72 bytes"},
	}
	table := registerParityRows(t)
	for id, tc := range cases {
		c := newCredFixture(t)
		r := c.call(http.MethodPost, PatternRegister, tc.body, nil)
		if len(c.fakes.provisioned) != 0 || len(c.fakes.mails) != 0 {
			t.Fatalf("%s provisioned %d, mailed %d", id, len(c.fakes.provisioned), len(c.fakes.mails))
		}
		if strings.Contains(r.Body.String(), "Correct-horse") || strings.Contains(r.Body.String(), "aaaaaaaaaaaa") {
			t.Fatalf("%s echoed the password", id)
		}
		row := oracleRows[tc.oracle]
		if row.Name == "" {
			t.Fatalf("%s: oracle row %q is missing", id, tc.oracle)
		}
		if got := shapeOf(t, r.Code, r.Body.String()); got != table[id].authService {
			t.Fatalf("%s: auth-service answers %q, the table says %q", id, got, table[id].authService)
		}
		if _, forwarded := goAPIForwardedRows[id]; forwarded {
			if table[id].goAPI != "forwarded to auth-service: its answer" && !strings.HasPrefix(table[id].goAPI, "forwarded to auth-service: its answer (") {
				t.Fatalf("%s: go-api forwards this sign-up, the table says %q", id, table[id].goAPI)
			}
			continue
		}
		if got := shapeOf(t, row.Status, row.Body); got != table[id].goAPI {
			t.Fatalf("%s: go-api's frozen answer is %q, the table says %q", id, got, table[id].goAPI)
		}
	}
	taken := newCredFixture(t)
	answer := taken.call(http.MethodPost, PatternRegister, `{"email":"`+credKnownEmail+`","password":"Correct-horse-battery-9"}`, nil)
	if got := shapeOf(t, answer.Code, answer.Body.String()); got != table["email_taken"].authService {
		t.Fatalf("email_taken: auth-service answers %q, the table says %q", got, table["email_taken"].authService)
	}
	if table["email_taken"].goAPI != "forwarded to auth-service: its answer" || !strings.Contains(string(registerSource), "usersowned.Write(w)") {
		t.Fatal("email_taken: go-api's register.go serves a local sign-up body; the table says it forwards")
	}
	c := newCredFixture(t)
	var limited *httptest.ResponseRecorder
	for i := 1; i <= 4; i++ {
		want := http.StatusAccepted
		if i > 3 {
			want = http.StatusTooManyRequests
		}
		r := c.call(http.MethodPost, PatternRegister, registerBody, nil)
		if r.Code != want {
			t.Fatalf("rate_limited call %d = %d, want %d", i, r.Code, want)
		}
		limited = r
	}
	row := oracleRows["limit: register 4/4"]
	if got := shapeOf(t, limited.Code, limited.Body.String()); got != table["rate_limited"].authService {
		t.Fatalf("rate_limited: auth-service answers %q, the table says %q", got, table["rate_limited"].authService)
	}
	if got := shapeOf(t, row.Status, row.Body); got != table["rate_limited"].goAPI {
		t.Fatalf("rate_limited: go-api's frozen answer is %q, the table says %q", got, table["rate_limited"].goAPI)
	}
}

func TestRegisterRouteLimitsThreePerHourPerEndClientAddress(t *testing.T) {
	registerEnv(t, "")
	c := newCredFixture(t)
	h := trustedProxy(t, c.routes)
	post := func(peer, forwarded string) int {
		return send(h, peer, forwarded, http.MethodPost, PatternRegister, registerBody, nil).Code
	}
	for i := 1; i <= 3; i++ {
		if code := post(proxyPeer, "198.51.100.1"); code != http.StatusAccepted {
			t.Fatalf("client one call %d = %d", i, code)
		}
	}
	if code := post(proxyPeer, "198.51.100.1"); code != http.StatusTooManyRequests {
		t.Fatalf("client one call 4 = %d, want 429", code)
	}
	if code := post(proxyPeer, "198.51.100.2"); code != http.StatusAccepted {
		t.Fatalf("client two shares client one's budget: %d", code)
	}
}

func TestRegisterRouteIgnoresAForwardedHeaderFromAnUntrustedPeer(t *testing.T) {
	registerEnv(t, "")
	c := newCredFixture(t)
	h := trustedProxy(t, c.routes)
	for i := 1; i <= 3; i++ {
		if code := send(h, clientPeer, "198.51.100."+string(rune('0'+i)), http.MethodPost, PatternRegister, registerBody, nil).Code; code != http.StatusAccepted {
			t.Fatalf("call %d = %d", i, code)
		}
	}
	if code := send(h, clientPeer, "198.51.100.9", http.MethodPost, PatternRegister, registerBody, nil).Code; code != http.StatusTooManyRequests {
		t.Fatalf("a spoofed header split the budget: %d", code)
	}
}

func TestRegisterRouteLogsNoSecretOrAddress(t *testing.T) {
	registerEnv(t, "")
	c := newCredFixture(t)
	c.fakes.issueErr = errors.New("db down for newcomer@example.com")
	c.call(http.MethodPost, PatternRegister, registerBody, nil)
	c.fakes.issueErr = nil
	c.call(http.MethodPost, PatternRegister, registerBody, nil)
	secret, _ := c.linkFor(local.PurposeEmailVerification)
	out := c.logs.String() + c.fixture.logs.String()
	for _, banned := range []string{"newcomer@example.com", "Correct-horse-battery-9", "New Comer", secret, "db down"} {
		if banned != "" && strings.Contains(out, banned) {
			t.Fatal("a log line carries a secret, a name or an address")
		}
	}
}

func TestRegisterParityTableNamesTheDivergentRows(t *testing.T) {
	registerEnv(t, "")
	rows := registerParityRows(t)
	// public_audit_row_user_registered is same since CHAOS-11400: auth-service writes go-api's row (identity/local
	// TestRegisterWritesGoAPIsPublicAuditRow).
	for id, kind := range map[string]string{"public_audit_row_user_registered": "same", "password_over_72_bytes": "stricter"} {
		row, ok := rows[id]
		if !ok || row.kind != kind || (kind != "same" && (row.reason == "" || row.reason == "-")) {
			t.Fatalf("parity table lacks the named %s row %q (a stricter or divergent row needs a reason)", kind, id)
		}
	}
}

func TestRegisterParityTableNamesARealTestForEveryRow(t *testing.T) {
	t.Parallel()
	registerEnv(t, "")
	declared := func(dir string) map[string]bool {
		pkgs, err := parser.ParseDir(token.NewFileSet(), dir, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		have := map[string]bool{}
		for _, pkg := range pkgs {
			for _, file := range pkg.Files {
				for _, decl := range file.Decls {
					if fn, ok := decl.(*ast.FuncDecl); ok {
						have[fn.Name.Name] = true
					}
				}
			}
		}
		return have
	}
	for id, row := range registerParityRows(t) {
		if row.test == "-" {
			continue
		}
		dir, name := ".", row.test
		if before, after, found := strings.Cut(row.test, ":"); found {
			dir, name = filepath.Join("..", before), after
		}
		if !declared(dir)[name] {
			t.Fatalf("row %q names test %q, which does not exist in %s", id, name, dir)
		}
	}
}

type parityRow struct{ goAPI, authService, kind, reason, test string }

func registerParityRows(t *testing.T) map[string]parityRow {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "ci", "auth_register_refusals.tsv"))
	if err != nil {
		t.Fatal(err)
	}
	rows := map[string]parityRow{}
	for _, line := range strings.Split(string(raw), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		f := strings.Split(line, "\t")
		if len(f) != 6 {
			t.Fatalf("parity row %q has %d columns, want 6", line, len(f))
		}
		rows[f[0]] = parityRow{goAPI: f[1], authService: f[2], kind: f[3], reason: f[4], test: f[5]}
	}
	return rows
}

func TestRegisterRouteCreatesTheOrganizationByDefaultAndNamesItFromOrgName(t *testing.T) {
	c := newCredFixture(t)
	c.call(http.MethodPost, PatternRegister, registerBody, nil)
	c.call(http.MethodPost, PatternRegister, `{"email":"b@example.com","password":"Correct-horse-battery-9"}`, nil)
	c.call(http.MethodPost, PatternRegister, `{"email":"c@example.com","password":"Correct-horse-battery-9","org_name":""}`, nil)
	names := []string{}
	for _, req := range c.fakes.provisioned {
		if req.OrganizationName == nil {
			t.Fatal("a sign-up under the default setting created no organization")
		}
		names = append(names, *req.OrganizationName)
	}
	if len(names) != 3 || names[0] != "Ignored Org" || names[1] != "My Organization" || names[2] != "My Organization" {
		t.Fatalf("organization names = %v", names)
	}
}

func TestRegisterRouteOrganizationSettingParsesAsGoAPIDoes(t *testing.T) {
	cases := map[string]bool{
		"": true, "1": true, "true": true, "yes": true, "on": true, "junk": true, "offf": true,
		"0": false, "false": false, "FALSE": false, "No": false, "off": false, " OFF ": false, "\u2003off\u2003": false,
	}
	for value, wantOrg := range cases {
		registerEnv(t, value)
		c := newCredFixture(t)
		c.call(http.MethodPost, PatternRegister, registerBody, nil)
		if len(c.fakes.provisioned) != 1 {
			t.Fatalf("%q: provisioned %d", value, len(c.fakes.provisioned))
		}
		if got := c.fakes.provisioned[0].OrganizationName != nil; got != wantOrg {
			t.Fatalf("setting %q: organization = %v, want %v", value, got, wantOrg)
		}
	}
}

func TestRegisterCarriesAbsentAndEmptyFullNameApart(t *testing.T) {
	registerEnv(t, "")
	for name, tc := range map[string]struct {
		body  string
		empty bool
		set   bool
		want  string
	}{
		"absent": {body: `{"email":"a1@example.com","password":"Correct-horse-battery-9"}`},
		"empty":  {body: `{"email":"a2@example.com","password":"Correct-horse-battery-9","full_name":""}`, set: true, empty: true},
		"named":  {body: `{"email":"a3@example.com","password":"Correct-horse-battery-9","full_name":"Ann"}`, set: true, want: "Ann"},
	} {
		c := newCredFixture(t)
		if got := c.call(http.MethodPost, PatternRegister, tc.body, nil); got.Code != http.StatusAccepted {
			t.Fatalf("%s: status %d %s", name, got.Code, got.Body)
		}
		if len(c.fakes.provisioned) != 1 {
			t.Fatalf("%s: %d provisions", name, len(c.fakes.provisioned))
		}
		got := c.fakes.provisioned[0].FullName
		switch {
		case !tc.set && got != nil:
			t.Errorf("%s: full name %q, want nil", name, *got)
		case tc.set && (got == nil || (*got == "") != tc.empty):
			t.Errorf("%s: full name %v", name, got)
		case tc.want != "" && *got != tc.want:
			t.Errorf("%s: full name %q, want %q", name, *got, tc.want)
		}
	}
}

func TestUserInfoFullNameNullVersusEmpty(t *testing.T) {
	empty := ""
	for name, tc := range map[string]struct {
		in   *string
		want string
	}{"null": {nil, `"full_name":null`}, "empty": {&empty, `"full_name":""`}} {
		raw, err := json.Marshal(userInfo(uuid.New(), UserState{Email: "a@example.com", FullName: tc.in}, nil))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(strings.ReplaceAll(string(raw), " ", ""), tc.want) {
			t.Errorf("%s: %s lacks %s", name, raw, tc.want)
		}
	}
}

func TestRegisterRefusesALoneSurrogateNameBeforeAnyStoreCall(t *testing.T) {
	registerEnv(t, "")
	for name, body := range map[string]string{
		"full_name": `{"email":"a@example.com","password":"Correct-horse-battery-9","full_name":"\ud800"}`,
		"org_name":  `{"email":"a@example.com","password":"Correct-horse-battery-9","org_name":"Team \udc00"}`,
		"both":      `{"email":"a@example.com","password":"Correct-horse-battery-9","full_name":"x\udbff","org_name":"\ud800"}`,
	} {
		c := newCredFixture(t)
		r := c.call(http.MethodPost, PatternRegister, body, nil)
		if r.Code != http.StatusUnprocessableEntity || !strings.Contains(r.Body.String(), `"string_unicode"`) {
			t.Fatalf("%s: %d %s", name, r.Code, r.Body.String())
		}
		if len(c.fakes.provisioned) != 0 || len(c.fakes.mails) != 0 {
			t.Fatalf("%s: provisioned %d, mailed %d", name, len(c.fakes.provisioned), len(c.fakes.mails))
		}
		if strings.Contains(r.Body.String(), "Correct-horse") {
			t.Fatalf("%s: the body echoes the password", name)
		}
	}
}

func TestRegisterAcceptsEmojiAndPairedEscapesInNames(t *testing.T) {
	registerEnv(t, "")
	c := newCredFixture(t)
	r := c.call(http.MethodPost, PatternRegister, `{"email":"emoji@example.com","password":"Correct-horse-battery-9","full_name":"Ann 😀","org_name":"Ünï 名前 😀"}`, nil)
	if r.Code != http.StatusAccepted || len(c.fakes.provisioned) != 1 {
		t.Fatalf("%d %s provisioned %d", r.Code, r.Body.String(), len(c.fakes.provisioned))
	}
}

// The names below are written as JSON escapes (a surrogate pair), not as literal characters.
func TestRegisterAcceptsEscapedSurrogatePairsInNames(t *testing.T) {
	registerEnv(t, "")
	c := newCredFixture(t)
	r := c.call(http.MethodPost, PatternRegister, `{"email":"pairs@example.com","password":"Correct-horse-battery-9","full_name":"\ud83d\ude00","org_name":"\ud83c\uddf3\ud83c\uddf1 Team"}`, nil)
	if r.Code != http.StatusAccepted || len(c.fakes.provisioned) != 1 {
		t.Fatalf("%d %s provisioned %d", r.Code, r.Body.String(), len(c.fakes.provisioned))
	}
	got := c.fakes.provisioned[0]
	if got.FullName == nil || *got.FullName != "\U0001F600" || got.OrganizationName == nil || *got.OrganizationName != "\U0001F1F3\U0001F1F1 Team" {
		t.Fatalf("the pairs did not decode to the characters: %+v", got)
	}
}

// auth-service mounts the register route whenever it mounts the credential routes: no row names the removed
// AUTH_USERS_OWNED mount condition.
func TestRegisterParityRowsNameNoUsersOwnedMountCondition(t *testing.T) {
	rows := registerParityRows(t)
	if len(rows) == 0 {
		t.Fatal("no parity rows: the cell would pass vacuously")
	}
	for id, row := range rows {
		if strings.Contains(row.authService, "AUTH_USERS_OWNED") {
			t.Errorf("row %s: auth_service column %q names the removed AUTH_USERS_OWNED mount condition", id, row.authService)
		}
	}
}
