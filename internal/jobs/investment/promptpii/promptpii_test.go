package promptpii

import (
	"strings"
	"testing"
)

func TestTextReplacesEachClassAndKeepsTheRest(t *testing.T) {
	cases := []struct {
		name    string
		in      string
		gone    string
		want    string
		counted func(Counts) int
	}{
		{"email", "ask jane.doe+ops@corp.example about the outage", "jane.doe", "ask [email-1] about the outage", func(c Counts) int { return c.Emails }},
		{"github mention", "cc @jane-doe for review", "jane-doe", "cc [user-1] for review", func(c Counts) int { return c.Mentions }},
		{"team mention", "cc @acme/platform please", "acme/platform", "cc [user-1] please", func(c Counts) int { return c.Mentions }},
		{"jira mention", "assigned to [~jdoe] today", "jdoe", "assigned to [user-1] today", func(c Counts) int { return c.Mentions }},
		{"jira account mention", "ping [~accountid:5b10ac8d82e05b22cc7d4ef5] now", "5b10ac8d", "ping [user-1] now", func(c Counts) int { return c.Mentions }},
		{"national phone", "call (415) 555-0132 tonight", "555-0132", "call [phone-1] tonight", func(c Counts) int { return c.Phones }},
		{"dotted phone", "call 415.555.0132 tonight", "555.0132", "call [phone-1] tonight", func(c Counts) int { return c.Phones }},
		{"international phone", "call +44 20 7946 0958 tonight", "7946", "call [phone-1] tonight", func(c Counts) int { return c.Phones }},
		{"url userinfo", "see https://deploy:hunter2pass@git.corp.example/repo for logs", "hunter2pass", "see [REDACTED]@git.corp.example/repo for logs", func(c Counts) int { return c.Credentials }},
		{"provider token", "the token is ghp_abcdefghijklmnopqrstuvwxyz0123456789 ok", "ghp_abcdefghijklmnopqrstuvwxyz0123456789", "", func(c Counts) int { return c.Credentials }},
		{"dotless host email", "mail alice@localhost about it", "alice@localhost", "mail [email-1] about it", func(c Counts) int { return c.Emails }},
		{"non-ascii email", "contact δοκιμή@example.gr today", "δοκιμή@", "contact [email-1] today", func(c Counts) int { return c.Emails }},
		{"parenthesised area code phone", "call (02) 9374 4000 today", "9374", "call [phone-1] today", func(c Counts) int { return c.Phones }},
		{"plain ten digit phone", "call 4155550132 tonight", "4155550132", "call [phone-1] tonight", func(c Counts) int { return c.Phones }},
		{"plain ten digit phone in punctuation", "phone:4155550132, thanks", "4155550132", "phone:[phone-1], thanks", func(c Counts) int { return c.Phones }},
		{"french phone", "appelez 01 23 45 67 89 demain", "45 67", "appelez [phone-1] demain", func(c Counts) int { return c.Phones }},
		{"labeled secret equals", "set token=abcdefgh and retry", "abcdefgh", "set token=[REDACTED] and retry", func(c Counts) int { return c.Credentials }},
		{"labeled password quoted", `config password: "correct horse" ok`, "correct horse", `config password: [REDACTED] ok`, func(c Counts) int { return c.Credentials }},
		{"authorization header", "sent header Authorization: Bearer abc123xyz to the gateway", "abc123xyz", "Authorization: Bearer [REDACTED]", func(c Counts) int { return c.Credentials }},
		{"bearer in prose", "send bearer abc123xyz to the gateway", "abc123xyz", "send bearer [REDACTED] to the gateway", func(c Counts) int { return c.Credentials }},
		{"password in prose", "password: Tr0ub4dor3xx was pasted here", "Tr0ub4dor", "", func(c Counts) int { return c.Credentials }},
		{"plus-address before a tag-like host", "mail jane.doe+ops@latest today", "jane.doe", "mail [email-1] today", func(c Counts) int { return c.Emails }},
		{"scoped pin next to a real mention", "upgrade @scope/pkg@latest and ask @bob", "bob", "upgrade @scope/pkg@latest and ask [user-1]", func(c Counts) int { return c.Mentions }},
		{"real email next to a package pin", "mail bob@corp.example about lodash@latest", "bob@", "mail [email-1] about lodash@latest", func(c Counts) int { return c.Emails }},
		{"dist-tag name inside a real address", "mail ann@beta.example.com today", "ann@", "mail [email-1] today", func(c Counts) int { return c.Emails }},
		{"v-version host inside a real address", "mail ann@v2.example.com today", "ann@", "mail [email-1] today", func(c Counts) int { return c.Emails }},
		{"dotless address that is not a tag", "mail alice@internal today", "alice@", "mail [email-1] today", func(c Counts) int { return c.Emails }},
		{"dotless address named like a digest", "mail alice@sha256 today", "alice@", "mail [email-1] today", func(c Counts) int { return c.Emails }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := NewFilter()
			got := f.Text(tc.in)
			if strings.Contains(got, tc.gone) {
				t.Fatalf("value survived the filter: %q", got)
			}
			if tc.want != "" && !strings.Contains(got, tc.want) {
				t.Fatalf("got %q, want it to contain %q", got, tc.want)
			}
			if n := tc.counted(f.Counts()); n != 1 {
				t.Fatalf("class count = %d, want 1 (counts %+v)", n, f.Counts())
			}
		})
	}
}

func TestTextKeepsPlainEngineeringProse(t *testing.T) {
	for _, in := range []string{
		"Rotate the token expiry handling in the OAuth refresh path",
		"Fix PROJ-12345: timeout on 2026-10-13 12:30:45 UTC in v1.2.3",
		"Upgrade 192.168.100.200 gateway; build 20261013123045",
		"Rows 123456789 and 12345678901 differ in length from a phone number",
		"Secret rotation for the signing key is overdue",
		"See https://example.com/docs/a%20b and 100%25 coverage; the /usr/token/refresh path is slow",
		"Pin react@18.3.1 and lodash@4.17.21 before the 2026-10-13 release; call 555-0132 maybe",
		"The token is invalid and the password expired",
		"The bearer of bad news and an authorization flow review",
		"Upgrade lodash@latest, react@next, vite@beta.3, esbuild@canary-1042 and typescript@rc",
		"Pin pkg@v18.3.1 and tool@v2 and @scope/pkg@v18.3.1+build9 before release",
		"Upgrade @scope/pkg@latest, @types/node@18.3.1 and @acme/ui@next-1042 today",
		"",
	} {
		f := NewFilter()
		if got := f.Text(in); got != in {
			t.Errorf("changed plain text:\n in: %q\nout: %q", in, got)
		}
		if f.Counts().Total() != 0 {
			t.Errorf("counted %+v on plain text %q", f.Counts(), in)
		}
	}
}

func TestPlaceholdersAreStablePerValueAndDeterministic(t *testing.T) {
	in := "From a@x.example to b@x.example, again A@X.example; @bob then @alice then @bob"
	first := NewFilter().Text(in)
	second := NewFilter().Text(in)
	if first != second {
		t.Fatalf("not deterministic:\n%q\n%q", first, second)
	}
	want := "From [email-1] to [email-2], again [email-1]; [user-1] then [user-2] then [user-1]"
	if first != want {
		t.Fatalf("got %q\nwant %q", first, want)
	}
}

func TestTextIsIdempotent(t *testing.T) {
	inputs := []string{
		"mail a.b@corp.example, cc @jane-doe and [~jdoe]; call (415) 555-0132 or +44 20 7946 0958",
		"see https://deploy:hunter2pass@git.corp.example/x password: Tr0ub4dor3xx ghp_abcdefghijklmnopqrstuvwxyz0123456789",
		"mail alice@localhost, δοκιμή@example.gr; call (02) 9374 4000 or 01 23 45 67 89; set token=abcdefgh, password: \"correct horse\"",
		"plain text with nothing to hide",
		"lodash@latest and @scope/pkg@beta.3; mail bob@corp.example",
		"the pwd is abcd1234, the token is x:alice@corp.example and the api key was provided: wxyz5678.",
		"the token is /job2026/4155550132",
		"the token is /job2026/4155550132 and https://example.com/a/4155550132 and a_b=4155550132",
		"the token is alice1@corp.example, cc bob@corp.example; the passcode is 4155550132",
		`the password is "abcd1234!" and the pwd is db_conn=;abc1234`,
	}
	for _, in := range inputs {
		once := NewFilter().Text(in)
		f := NewFilter()
		twice := f.Text(once)
		if once != twice {
			t.Errorf("not idempotent:\nonce:  %q\ntwice: %q", once, twice)
		}
		if f.Counts().Total() != 0 {
			t.Errorf("second pass counted %+v over already filtered text", f.Counts())
		}
	}
}

func TestCountsNeverHoldValues(t *testing.T) {
	f := NewFilter()
	f.Text("a@b.example @c")
	c := f.Counts()
	if c != (Counts{Emails: 1, Mentions: 1}) {
		t.Fatalf("counts = %+v", c)
	}
	if got := c.Add(c).Total(); got != 4 {
		t.Fatalf("Add/Total = %d, want 4", got)
	}
}

func TestPackagePinsAreKeptAndCountNoEmail(t *testing.T) {
	for _, in := range []string{
		"bump lodash@latest",
		"try react@next and vite@beta.3",
		"esbuild@canary-1042 broke the build",
		"pin pkg@v18.3.1-rc.2 for now",
		"pin @scope/pkg@latest for now",
	} {
		f := NewFilter()
		if got := f.Text(in); got != in {
			t.Errorf("package pin changed:\n in: %q\nout: %q", in, got)
		}
		if f.Counts().Total() != 0 {
			t.Errorf("counted %+v in %q", f.Counts(), in)
		}
	}
}

func TestScopedPinKeepsTheNextMentionNumbering(t *testing.T) {
	f := NewFilter()
	got := f.Text("@amy then @scope/pkg@beta.3 then @bob then @amy")
	want := "[user-1] then @scope/pkg@beta.3 then [user-2] then [user-1]"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if f.Counts().Mentions != 3 {
		t.Fatalf("counts %+v", f.Counts())
	}
}

func TestNamedLimitsOfThePinRule(t *testing.T) {
	if in := "mail alice@latest"; NewFilter().Text(in) != in {
		t.Fatal("alice@latest cannot be told from lodash@latest")
	}
	if got := NewFilter().Text("deploy name@release-branch"); got != "deploy [email-1]" {
		t.Fatalf("a tag outside the channel list is read as an address; got %q", got)
	}
}

func TestProseCredentialCases(t *testing.T) {
	cases := []struct {
		name  string
		in    string
		want  string
		creds int
	}{
		// Ticket positives 1-5.
		{"date prefix is not a date", "password is 2026-10-13secret9", "password is [REDACTED]", 1},
		{"pwd word", "the pwd is abcd1234", "the pwd is [REDACTED]", 1},
		{"colon inside the value", "the api key is abc:def1234", "the api key is [REDACTED]", 1},
		{"filler provided colon", "the api key was provided: abcd1234", "the api key was provided: [REDACTED]", 1},
		{"filler generated as", "the password was generated as abcd1234", "the password was generated as [REDACTED]", 1},
		{"comma inside the value", "the api key is abcdefg1,23456789", "the api key is [REDACTED]", 1},
		// Grammar edges.
		{"trailing period", "the password is abcd1234.", "the password is [REDACTED].", 1},
		{"trailing comma", "the password is abcd1234, then retry", "the password is [REDACTED], then retry", 1},
		{"semicolon inside the value", "the secret is ab;cd1234 now", "the secret is [REDACTED] now", 1},
		{"slash inside the value", "the secret is ab/cd1234", "the secret is [REDACTED]", 1},
		{"double quotes", `the api key is "abcd1234"`, `the api key is "[REDACTED]"`, 1},
		{"backticks", "the token is \x60abcd1234\x60", "the token is \x60[REDACTED]\x60", 1},
		{"curly quotes", "the secret is “abcd1234”.", "the secret is “[REDACTED]”.", 1},
		{"markdown bold", "**password** is **abcd1234**", "**password** is **[REDACTED]**", 1},
		{"crlf", "the password is abcd1234\r\nnext line", "the password is [REDACTED]\r\nnext line", 1},
		{"no-break spaces", "the\u00a0password\u00a0is\u00a0abcd1234", "the\u00a0password\u00a0is\u00a0[REDACTED]", 1},
		{"narrow no-break space", "the pwd is\u202fabcd1234", "the pwd is\u202f[REDACTED]", 1},
		{"zero-width gap", "the pwd is\u200babcd1234", "the pwd is\u200b[REDACTED]", 1},
		{"zero-width inside the value", "the password is abcd\u200b1234 ok", "the password is [REDACTED] ok", 1},
		{"five fillers", "the password has now been reset to abcd1234", "the password has now been reset to [REDACTED]", 1},
		{"filler and value in one word", "the pwd is:abcd1234", "the pwd is:[REDACTED]", 1},
		{"set to", "the password was changed to abcd1234", "the password was changed to [REDACTED]", 1},
		{"snake case word", "the GITHUB_TOKEN is abcd1234", "the GITHUB_TOKEN is [REDACTED]", 1},
		{"camel case word", "the dbPassword is abcd1234", "the dbPassword is [REDACTED]", 1},
		{"api_key word", "my api_key is abcd1234", "my api_key is [REDACTED]", 1},
		{"secret_key word", "the secret_key is abcd1234", "the secret_key is [REDACTED]", 1},
		{"env name ending in a key word", "AWS_SECRET_ACCESS_KEY is abcd1234", "AWS_SECRET_ACCESS_KEY is [REDACTED]", 1},
		{"access key words", "the access key is abcd1234", "the access key is [REDACTED]", 1},
		{"private key words", "the private key was abcd1234", "the private key was [REDACTED]", 1},
		{"filler with colon", "the password is: abcd1234", "the password is: [REDACTED]", 1},
		{"user and password value", "credentials are user:abcd1234", "credentials are [REDACTED]", 1},
		{"square brackets", "the token is [abcd1234]", "the token is [REDACTED]", 1},
		{"upper case", "THE PASSWORD IS ABCD1234", "THE PASSWORD IS [REDACTED]", 1},
		{"digits only", "the passcode is 12345678", "the passcode is [REDACTED]", 1},
		{"full-width digits", "the password is abcd１２３４", "the password is [REDACTED]", 1},
		{"version prefix is not a version", "the token is 1.2.3secret", "the token is [REDACTED]", 1},
		{"date-time prefix is not a date-time", "the token is 2026-10-13T12:30:45Zabc", "the token is [REDACTED]", 1},
		{"relative path with no listed extension", "the secret is src/abcd1234", "the secret is [REDACTED]", 1},
		{"two values", "the pwd is abcd1234 and the token is wxyz5678", "the pwd is [REDACTED] and the token is [REDACTED]", 2},
		// Ticket negatives 6-8.
		{"slash date", "the token is 2026/10/13", "the token is 2026/10/13", 0},
		{"day-first slash date", "the token is 13/10/2026", "the token is 13/10/2026", 0},
		{"version with build metadata", "the token is v1.2.3+build9", "the token is v1.2.3+build9", 0},
		{"iso date-time", "the token is 2026-10-13T12:30:45Z", "the token is 2026-10-13T12:30:45Z", 0},
		{"iso date-time with zone", "the token is 2026-10-13T12:30:45.123+02:00.", "the token is 2026-10-13T12:30:45.123+02:00.", 0},
		{"zulu time", "the token is 12:30:45Z", "the token is 12:30:45Z", 0},
		{"zoned time", "the token is 12:30:45+02:00", "the token is 12:30:45+02:00", 0},
		{"relative path", "the token is src/v2/h1234.go", "the token is src/v2/h1234.go", 0},
		{"basename", "the token is handler1234.go", "the token is handler1234.go", 0},
		{"dot path", "the token is ./build1234", "the token is ./build1234", 0},
		{"parent path", "the token is ../build1234", "the token is ../build1234", 0},
		{"home path", "the token is ~/cache1234", "the token is ~/cache1234", 0},
		{"absolute path", "the token is /var/run1234/x", "the token is /var/run1234/x", 0},
		{"url", "the token is https://example.com/a1234", "the token is https://example.com/a1234", 0},
		{"word value", "The password is invalid", "The password is invalid", 0},
		{"issue key", "The token is PROJ-12345", "The token is PROJ-12345", 0},
		{"pre-release version", "the secret is v1.2.3-rc.1", "the secret is v1.2.3-rc.1", 0},
		// Other keeps.
		{"short value", "the token is abc12", "the token is abc12", 0},
		{"grouped number", "the tokens are 1,234,567", "the tokens are 1,234,567", 0},
		{"issue ref", "the secret is owner/repo#1234", "the secret is owner/repo#1234", 0},
		{"bare key is not a credential word", "the key is k8s12345", "the key is k8s12345", 0},
		{"primary key is not a credential word", "the primary key is user1234", "the primary key is user1234", 0},
		{"non-filler word ends the phrase", "the token count is 12345678", "the token count is 12345678", 0},
		{"versioned name", "access tokens are access-token.v1.", "access tokens are access-token.v1.", 0},
		{"technical terms", "platform tokens are Ed25519/EdDSA, and the payload of a token are base64url", "platform tokens are Ed25519/EdDSA, and the payload of a token are base64url", 0},
		{"link word first", "rewrites its middle token to \"_\"+target[1], in place", "rewrites its middle token to \"_\"+target[1], in place", 0},
		{"assignment", "UPDATE integration_credentials SET last_test_success=$2, x", "UPDATE integration_credentials SET last_test_success=$2, x", 0},
		{"closing paren ends the clause", "(rotate a CI secret) — CHAOS-2712's criteria", "(rotate a CI secret) — CHAOS-2712's criteria", 0},
		// Named limits.
		{"limit: no filler word", "the pwd abcd1234 works", "the pwd abcd1234 works", 0},
		{"limit: a mark is not a filler", "the api key - abcd1234", "the api key - abcd1234", 0},
		{"limit: one value per credential word", "the passwords are abcd1234 and efgh5678", "the passwords are [REDACTED] and efgh5678", 1},
		{"limit: a value led by a version", "the token is 1.2.3-abcd1234", "the token is 1.2.3-abcd1234", 0},
		{"limit: more than five fillers", "the password is is is is is is abcd1234", "the password is is is is is is abcd1234", 0},
		{"limit: letters-only value", "the password is hunterpass", "the password is hunterpass", 0},
		{"limit: wording outside the closed lists", "the api key for prod is abcd1234", "the api key for prod is abcd1234", 0},
		{"limit: value split by a space", "the api key is abcd 1234", "the api key is abcd 1234", 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := NewFilter()
			got := f.Text(tc.in)
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
			if n := f.Counts().Credentials; n != tc.creds {
				t.Fatalf("credentials = %d, want %d (counts %+v)", n, tc.creds, f.Counts())
			}
		})
	}
}

func TestProseValueExemptionTable(t *testing.T) {
	cases := []struct {
		value  string
		shaped bool
	}{
		{"2026-10-13", false},
		{"2026/10/13", false},
		{"2026.10.13", false},
		{"2026-10-13T12:30", false},
		{"2026-10-13T12:30:45Z", false},
		{"2026-10-13T12:30:45.123+02:00", false},
		{"2026-10-13T12:30:45-0700", false},
		{"2026-10-13_12:30:45", false},
		{"13/10/2026", false},
		{"10-13-2026", false},
		{"13.10.26", false},
		{"12:30:45", false},
		{"12:30:45Z", false},
		{"12:30:45+02:00", false},
		{"12:30:45.5", false},
		{"v1.2.3+build9", false},
		{"1.2.3-rc.1+b9", false},
		{"v1.2.3-rc.1", false},
		{"10.20.30.40", false},
		{"1,234,567", false},
		{"1,234.50", false},
		{"https://example.com/a1234", false},
		{"www.example1234.com", false},
		{"PROJ-12345", false},
		{"owner/repo#1234", false},
		{"/var/run1234/x", false},
		{"~/cache1234", false},
		{"./build1234", false},
		{"../build1234", false},
		{"C:\\build1234", false},
		{"src/v2/handler1234.go", false},
		{"handler1234.go", false},
		{"Build1234.YAML", false},
		{"src/v2/", false},
		{"[REDACTED]", false},
		{"[phone-12]x", false},
		{"abc1234", false},
		{"abcdefghij", false},
		{"refresh-response.v2", false},
		{"Ed25519/EdDSA", false},
		{"base64url", false},
		{"sha256-hmac", false},
		{"last_test_success=$2", false},
		{"2026-10-13secret9", true},
		{"2026-10-13T12:30:45Zabc", true},
		{"1.2.3secret", true},
		{"abc:def1234", true},
		{"abcdefg1,23456789", true},
		{"src/abcd1234", true},
		{"handler1234.secret", true},
		{"abcd1234[REDACTED]", true},
		{"12345678", true},
		{"PROJ-12345x", true},
		{"/var/run+1234=", true},
		{"abcd１２３４", true},
		{"abc=def1234", true},
		{"abcd1234.v2", true},
		{"base64abcd", true},
	}
	for _, tc := range cases {
		if got := proseValueShaped(tc.value); got != tc.shaped {
			t.Errorf("proseValueShaped(%q) = %v, want %v", tc.value, got, tc.shaped)
		}
	}
}

func TestProseSpanDecisions(t *testing.T) {
	cases := []struct {
		name   string
		in     string
		want   string
		counts Counts
	}{
		// Class 1: one span on the original text, counted once.
		{"comma tail after a long run", "the password is aB7kQ1mV8sN6pL2xD4rT,xy9", "the password is [REDACTED]", Counts{Credentials: 1}},
		{"long tail after a long run", "the password is aB7kQ1mV8sN6pL2xD4rT,tail1234", "the password is [REDACTED]", Counts{Credentials: 1}},
		// Class 2: paired wrappers; bytes inside are value bytes.
		{"mark inside quotes", `the password is "abcd1234!"`, `the password is "[REDACTED]"`, Counts{Credentials: 1}},
		{"eight bytes with the mark", `the password is "abc1234!"`, `the password is "[REDACTED]"`, Counts{Credentials: 1}},
		{"leading star inside quotes", `the password is "*abc1234"`, `the password is "[REDACTED]"`, Counts{Credentials: 1}},
		{"date with a mark inside quotes", `the password is "2026-10-13!"`, `the password is "[REDACTED]"`, Counts{Credentials: 1}},
		{"unpaired closer is a value byte", "the password is abc1234)", "the password is [REDACTED]", Counts{Credentials: 1}},
		// Class 3: a value another recognizer owns keeps its result.
		{"email value", "the token is alice1@corp.example, cc bob@corp.example", "the token is [email-1], cc [email-2]", Counts{Emails: 2}},
		{"phone value", "the passcode is 4155550132; call 2125550198", "the passcode is [phone-1]; call [phone-2]", Counts{Phones: 2}},
		{"package pin value", "the token is vite@beta.3", "the token is vite@beta.3", Counts{}},
		{"scoped pin value", "the token is @scope/pkg@v18.3.1", "the token is @scope/pkg@v18.3.1", Counts{}},
		{"mention value", "the token is @alice12345 now", "the token is [user-1] now", Counts{Mentions: 1}},
		{"version pin value", "the token is lodash@4.17.21.", "the token is lodash@4.17.21.", Counts{}},
		{"closing quote of an outer string", `"why": "the asymmetric token is access-token.v2."`, `"why": "the asymmetric token is access-token.v2."`, Counts{}},
		{"closing bold of an outer phrase", "**platform tokens are Ed25519/EdDSA**, not RS256", "**platform tokens are Ed25519/EdDSA**, not RS256", Counts{}},
		{"outer quote peeled, value still redacted", `note: "the password is abcd1234."`, `note: "the password is [REDACTED]."`, Counts{Credentials: 1}},
		// Class 5: exemptions match the whole named form.
		{"assignment with a bad right side", "the pwd is db_conn=;abc1234", "the pwd is [REDACTED]", Counts{Credentials: 1}},
		{"url with a quote tail", `the pwd is https://example.com/a1234";def56789`, "the pwd is [REDACTED]", Counts{Credentials: 1}},
		{"www url with a semicolon tail", "the pwd is www.example.com;abcd1234", "the pwd is [REDACTED]", Counts{Credentials: 1}},
		{"empty build identifier", "the pwd is v1.2.3+build9..abcd1234", "the pwd is [REDACTED]", Counts{Credentials: 1}},
		{"empty pre-release identifier", "the pwd is 1.2.3-rc..abcd1234", "the pwd is [REDACTED]", Counts{Credentials: 1}},
		// Class 6: one filler check for both colon forms.
		{"link word with a colon first", "Rewrite the passcode as: ABCD1234", "Rewrite the passcode as: ABCD1234", Counts{}},
		{"link word glued to the value first", "Rewrite the passcode as:ABCD1234", "Rewrite the passcode as:ABCD1234", Counts{}},
		{"glued filler past the cap", "the password has now been reset to is:abcd1234", "the password has now been reset to [REDACTED]", Counts{Credentials: 1}},
		// Class 7: a zero-width rune after the space is part of the value.
		{"word joiner starts the value", "the password is \u2060abcd1", "the password is [REDACTED]", Counts{Credentials: 1}},
		{"zero-width space starts the value", "the password is \u200babcd1", "the password is [REDACTED]", Counts{Credentials: 1}},
		{"byte order mark starts the value", "the password is \ufeffabcd1", "the password is [REDACTED]", Counts{Credentials: 1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := NewFilter()
			got := f.Text(tc.in)
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
			if f.Counts() != tc.counts {
				t.Fatalf("counts = %+v, want %+v", f.Counts(), tc.counts)
			}
		})
	}
}
