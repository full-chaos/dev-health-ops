package promptpii

import (
	"regexp"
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

func TestLabeledValueSurvivesProsePass(t *testing.T) {
	cases := []struct {
		name  string
		in    string
		gone  string
		creds int
	}{
		{"label inside a prose value", "the password is service2-token: hunterpass", "hunterpass", 1},
		{"prose inside a labeled value", `password="the token is abcd1234"`, "abcd1234", 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := NewFilter()
			got := f.Text(tc.in)
			if strings.Contains(got, tc.gone) {
				t.Fatalf("value survived the filter: %q", got)
			}
			if n := f.Counts().Credentials; n != tc.creds {
				t.Fatalf("credentials = %d, want %d (got %q)", n, tc.creds, got)
			}
		})
	}
}

func TestProseResolverCases(t *testing.T) {
	cases := []struct {
		name   string
		in     string
		want   string
		counts Counts
	}{
		{"r1 partial earlier match leaves a tail", "the password is aB7kQ1mV8sN6pL2xD4rT,xy9", "the password is [REDACTED]", Counts{Credentials: 1}},
		{"r1 partial earlier match counts twice", "the password is aB7kQ1mV8sN6pL2xD4rT,tail1234", "the password is [REDACTED]", Counts{Credentials: 1}},
		{"r1 mark inside quotes", `the password is "abcd1234!"`, `the password is "[REDACTED]"`, Counts{Credentials: 1}},
		{"r1 eight bytes with the mark inside quotes", `the password is "abc1234!"`, `the password is "[REDACTED]"`, Counts{Credentials: 1}},
		{"r1 leading star inside quotes", `the password is "*abc1234"`, `the password is "[REDACTED]"`, Counts{Credentials: 1}},
		{"r1 date and mark inside quotes", `the password is "2026-10-13!"`, `the password is "[REDACTED]"`, Counts{Credentials: 1}},
		{"r1 email value", "the token is alice1@corp.example, cc bob@corp.example", "the token is [email-1], cc [email-2]", Counts{Emails: 2}},
		{"r1 phone value", "the passcode is 4155550132; call 2125550198", "the passcode is [phone-1]; call [phone-2]", Counts{Phones: 2}},
		{"r1 package pin value", "the token is vite@beta.3", "the token is vite@beta.3", Counts{}},
		{"r1 scoped pin value", "the token is @scope/pkg@v18.3.1", "the token is @scope/pkg@v18.3.1", Counts{}},
		{"r1 placeholder inside an exempt path", "the token is /job2026/4155550132", "the token is /job2026/[phone-1]", Counts{Phones: 1}},
		{"r1 assignment with a bad right side", "the pwd is db_conn=;abc1234", "the pwd is [REDACTED]", Counts{Credentials: 1}},
		{"r1 url with a quote tail", `the pwd is https://example.com/a1234";def56789`, "the pwd is [REDACTED]", Counts{Credentials: 1}},
		{"r1 empty build identifier", "the pwd is v1.2.3+build9..abcd1234", "the pwd is [REDACTED]", Counts{Credentials: 1}},
		{"r1 link word with a colon first", "Rewrite the passcode as: ABCD1234", "Rewrite the passcode as: ABCD1234", Counts{}},
		{"r1 link word glued to the value first", "Rewrite the passcode as:ABCD1234", "Rewrite the passcode as:ABCD1234", Counts{}},
		{"r1 glued filler past the cap", "the password has now been reset to is:abcd1234", "the password has now been reset to [REDACTED]", Counts{Credentials: 1}},
		{"r1 word joiner starts the value", "the password is \u2060abcd1", "the password is [REDACTED]", Counts{Credentials: 1}},
		{"r2 scoped pin with a bad tag", "the token is @scope/pkg@1234_bad; cc @alice12345", "the token is [REDACTED]; cc [user-1]", Counts{Credentials: 1, Mentions: 1}},
		{"r2 mention with a lead mark", "the pwd is !@alice12345", "the pwd is [REDACTED]", Counts{Credentials: 1}},
		{"r2 phone regex rejects the whole run", "the pwd is +14155550132 2026 2027", "the pwd is [REDACTED] 2026 2027", Counts{Credentials: 1}},
		{"r2 nested parentheses", "(the pwd is (abc1234!))", "(the pwd is ([REDACTED]))", Counts{Credentials: 1}},
		{"r2 apostrophe in a word", "It's set. The pwd is abc1234'", "It's set. The pwd is [REDACTED]", Counts{Credentials: 1}},
		{"r2 label inside a prose value", "the password is service2-token: hunterpass", "the password is service2-token: [REDACTED]", Counts{Credentials: 1}},
		{"r2 prose inside a labeled value", `password="the token is abcd1234"`, "password=[REDACTED]", Counts{Credentials: 1}},
		{"r2 placeholder inside an exempt version", "the pwd is v2026.12.1712345678", "the pwd is v2026.12.[phone-1]", Counts{Phones: 1}},
		{"r2 zero-width before a glued filler", "the pwd is \u200bas:abc1234", "the pwd is [REDACTED]", Counts{Credentials: 1}},
		{"r2 bad percent escape", "the pwd is https://example.com/a%Q1tail1234", "the pwd is [REDACTED]", Counts{Credentials: 1}},
		{"r2 mixed date separators", "the pwd is 2026-10/13", "the pwd is [REDACTED]", Counts{Credentials: 1}},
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
			again := NewFilter()
			if twice := again.Text(got); twice != got || again.Counts().Total() != 0 {
				t.Fatalf("not idempotent: %q -> %q (counts %+v)", got, twice, again.Counts())
			}
		})
	}
}

func TestNoProseOutputMatchesMain(t *testing.T) {
	cases := []struct {
		in     string
		want   string
		counts Counts
	}{
		{"ask jane.doe+ops@corp.example about the outage", "ask [email-1] about the outage", Counts{Credentials: 0, Emails: 1, Phones: 0, Mentions: 0}},
		{"cc @jane-doe for review", "cc [user-1] for review", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 1}},
		{"cc @acme/platform please", "cc [user-1] please", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 1}},
		{"assigned to [~jdoe] today", "assigned to [user-1] today", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 1}},
		{"ping [~accountid:5b10ac8d82e05b22cc7d4ef5] now", "ping [user-1] now", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 1}},
		{"call (415) 555-0132 tonight", "call [phone-1] tonight", Counts{Credentials: 0, Emails: 0, Phones: 1, Mentions: 0}},
		{"call 415.555.0132 tonight", "call [phone-1] tonight", Counts{Credentials: 0, Emails: 0, Phones: 1, Mentions: 0}},
		{"call +44 20 7946 0958 tonight", "call [phone-1] tonight", Counts{Credentials: 0, Emails: 0, Phones: 1, Mentions: 0}},
		{"see https://deploy:hunter2pass@git.corp.example/repo for logs", "see [REDACTED]@git.corp.example/repo for logs", Counts{Credentials: 1, Emails: 0, Phones: 0, Mentions: 0}},
		{"the token is ghp_abcdefghijklmnopqrstuvwxyz0123456789 ok", "the token is [REDACTED] ok", Counts{Credentials: 1, Emails: 0, Phones: 0, Mentions: 0}},
		{"mail alice@localhost about it", "mail [email-1] about it", Counts{Credentials: 0, Emails: 1, Phones: 0, Mentions: 0}},
		{"contact δοκιμή@example.gr today", "contact [email-1] today", Counts{Credentials: 0, Emails: 1, Phones: 0, Mentions: 0}},
		{"call (02) 9374 4000 today", "call [phone-1] today", Counts{Credentials: 0, Emails: 0, Phones: 1, Mentions: 0}},
		{"call 4155550132 tonight", "call [phone-1] tonight", Counts{Credentials: 0, Emails: 0, Phones: 1, Mentions: 0}},
		{"phone:4155550132, thanks", "phone:[phone-1], thanks", Counts{Credentials: 0, Emails: 0, Phones: 1, Mentions: 0}},
		{"appelez 01 23 45 67 89 demain", "appelez [phone-1] demain", Counts{Credentials: 0, Emails: 0, Phones: 1, Mentions: 0}},
		{"set token=abcdefgh and retry", "set token=[REDACTED] and retry", Counts{Credentials: 1, Emails: 0, Phones: 0, Mentions: 0}},
		{"config password: \"correct horse\" ok", "config password: [REDACTED] ok", Counts{Credentials: 1, Emails: 0, Phones: 0, Mentions: 0}},
		{"sent header Authorization: Bearer abc123xyz to the gateway", "sent header Authorization: Bearer [REDACTED] to the gateway", Counts{Credentials: 1, Emails: 0, Phones: 0, Mentions: 0}},
		{"send bearer abc123xyz to the gateway", "send bearer [REDACTED] to the gateway", Counts{Credentials: 1, Emails: 0, Phones: 0, Mentions: 0}},
		{"password: Tr0ub4dor3xx was pasted here", "password: [REDACTED] was pasted here", Counts{Credentials: 1, Emails: 0, Phones: 0, Mentions: 0}},
		{"mail jane.doe+ops@latest today", "mail [email-1] today", Counts{Credentials: 0, Emails: 1, Phones: 0, Mentions: 0}},
		{"upgrade @scope/pkg@latest and ask @bob", "upgrade @scope/pkg@latest and ask [user-1]", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 1}},
		{"mail bob@corp.example about lodash@latest", "mail [email-1] about lodash@latest", Counts{Credentials: 0, Emails: 1, Phones: 0, Mentions: 0}},
		{"mail ann@beta.example.com today", "mail [email-1] today", Counts{Credentials: 0, Emails: 1, Phones: 0, Mentions: 0}},
		{"mail ann@v2.example.com today", "mail [email-1] today", Counts{Credentials: 0, Emails: 1, Phones: 0, Mentions: 0}},
		{"mail alice@internal today", "mail [email-1] today", Counts{Credentials: 0, Emails: 1, Phones: 0, Mentions: 0}},
		{"mail alice@sha256 today", "mail [email-1] today", Counts{Credentials: 0, Emails: 1, Phones: 0, Mentions: 0}},
		{"the password is service2-token: hunterpass", "the password is service2-token: [REDACTED]", Counts{Credentials: 1, Emails: 0, Phones: 0, Mentions: 0}},
		{"password=\"the token is abcd1234\"", "password=[REDACTED]", Counts{Credentials: 1, Emails: 0, Phones: 0, Mentions: 0}},
		{"Rotate the token expiry handling in the OAuth refresh path", "Rotate the token expiry handling in the OAuth refresh path", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"Fix PROJ-12345: timeout on 2026-10-13 12:30:45 UTC in v1.2.3", "Fix PROJ-12345: timeout on 2026-10-13 12:30:45 UTC in v1.2.3", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"Upgrade 192.168.100.200 gateway; build 20261013123045", "Upgrade 192.168.100.200 gateway; build 20261013123045", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"Rows 123456789 and 12345678901 differ in length from a phone number", "Rows 123456789 and 12345678901 differ in length from a phone number", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"Secret rotation for the signing key is overdue", "Secret rotation for the signing key is overdue", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"See https://example.com/docs/a%20b and 100%25 coverage; the /usr/token/refresh path is slow", "See https://example.com/docs/a%20b and 100%25 coverage; the /usr/token/refresh path is slow", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"Pin react@18.3.1 and lodash@4.17.21 before the 2026-10-13 release; call 555-0132 maybe", "Pin react@18.3.1 and lodash@4.17.21 before the 2026-10-13 release; call 555-0132 maybe", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"The token is invalid and the password expired", "The token is invalid and the password expired", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"The bearer of bad news and an authorization flow review", "The bearer of bad news and an authorization flow review", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"Upgrade lodash@latest, react@next, vite@beta.3, esbuild@canary-1042 and typescript@rc", "Upgrade lodash@latest, react@next, vite@beta.3, esbuild@canary-1042 and typescript@rc", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"Pin pkg@v18.3.1 and tool@v2 and @scope/pkg@v18.3.1+build9 before release", "Pin pkg@v18.3.1 and tool@v2 and @scope/pkg@v18.3.1+build9 before release", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"Upgrade @scope/pkg@latest, @types/node@18.3.1 and @acme/ui@next-1042 today", "Upgrade @scope/pkg@latest, @types/node@18.3.1 and @acme/ui@next-1042 today", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"", "", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"mail a.b@corp.example, cc @jane-doe and [~jdoe]; call (415) 555-0132 or +44 20 7946 0958", "mail [email-1], cc [user-2] and [user-1]; call [phone-2] or [phone-1]", Counts{Credentials: 0, Emails: 1, Phones: 2, Mentions: 2}},
		{"see https://deploy:hunter2pass@git.corp.example/x password: Tr0ub4dor3xx ghp_abcdefghijklmnopqrstuvwxyz0123456789", "see [REDACTED]@git.corp.example/x password: [REDACTED] [REDACTED]", Counts{Credentials: 3, Emails: 0, Phones: 0, Mentions: 0}},
		{"mail alice@localhost, δοκιμή@example.gr; call (02) 9374 4000 or 01 23 45 67 89; set token=abcdefgh, password: \"correct horse\"", "mail [email-1], [email-2]; call [phone-1] or [phone-2]; set token=[REDACTED], password: [REDACTED]", Counts{Credentials: 2, Emails: 2, Phones: 2, Mentions: 0}},
		{"plain text with nothing to hide", "plain text with nothing to hide", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"lodash@latest and @scope/pkg@beta.3; mail bob@corp.example", "lodash@latest and @scope/pkg@beta.3; mail [email-1]", Counts{Credentials: 0, Emails: 1, Phones: 0, Mentions: 0}},
		{"bump lodash@latest", "bump lodash@latest", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"try react@next and vite@beta.3", "try react@next and vite@beta.3", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"esbuild@canary-1042 broke the build", "esbuild@canary-1042 broke the build", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"pin pkg@v18.3.1-rc.2 for now", "pin pkg@v18.3.1-rc.2 for now", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"pin @scope/pkg@latest for now", "pin @scope/pkg@latest for now", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"From a@x.example to b@x.example, again A@X.example; @bob then @alice then @bob", "From [email-1] to [email-2], again [email-1]; [user-1] then [user-2] then [user-1]", Counts{Credentials: 0, Emails: 3, Phones: 0, Mentions: 3}},
		{"a@b.example @c", "[email-1] [user-1]", Counts{Credentials: 0, Emails: 1, Phones: 0, Mentions: 1}},
		{"@amy then @scope/pkg@beta.3 then @bob then @amy", "[user-1] then @scope/pkg@beta.3 then [user-2] then [user-1]", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 3}},
		{"mail alice@latest", "mail alice@latest", Counts{Credentials: 0, Emails: 0, Phones: 0, Mentions: 0}},
		{"deploy name@release-branch", "deploy [email-1]", Counts{Credentials: 0, Emails: 1, Phones: 0, Mentions: 0}},
	}
	for _, tc := range cases {
		f := NewFilter()
		if got := f.Text(tc.in); got != tc.want || f.Counts() != tc.counts {
			t.Errorf("Text(%q) = %q %+v, want %q %+v", tc.in, got, f.Counts(), tc.want, tc.counts)
		}
	}
}

func TestOps7556R1Cases(t *testing.T) {
	placeholder := regexp.MustCompile(`\[(?:REDACTED|email-\d+|phone-\d+|user-\d+)\]`)
	cases := []struct {
		name   string
		in     string
		want   string
		gone   string
		counts Counts
		dir    string
	}{
		{"c1 LEAK quoted closer inside an outer pair", `Note (the password is "abc1234)tail5678")`, `Note (the password is "[REDACTED]")`, "tail5678", Counts{Credentials: 1}, "LEAK"},
		{"c1 LEAK mark inside an outer quote", `"The password is abc1234!"`, `"The password is [REDACTED]"`, "abc1234", Counts{Credentials: 1}, "LEAK"},
		{"c1 LEAK curly apostrophe inside a word", "‘The password is abcd1234x’tail5678’", "‘The password is [REDACTED]’", "tail5678", Counts{Credentials: 1}, "LEAK"},
		{"c2 COUNT labeled pass rescans the prose marker", `the token: is:"abcd1234`, "", "abcd1234", Counts{}, "COUNT"},
		{"c2 OVER named limit: email made from the rewrite", `'The password is abcd1234'@example.com`, `'The password is [REDACTED][email-1]`, "abcd1234", Counts{Credentials: 1, Emails: 1}, "OVER"},
		{"c2 COUNT phone split by the rewrite", "the passcode is +12(415) 2125550198", "the passcode is [phone-1]", "", Counts{Phones: 1}, "COUNT"},
		{"c3 OVER named limit: numeric unscoped pin", "the token is react@18.3.1", "the token is [REDACTED]", "", Counts{Credentials: 1}, "OVER"},
		{"c3 OVER named limit: build suffix unscoped pin", "the token is pkg@v18.3.1+build9", "the token is [REDACTED]", "", Counts{Credentials: 1}, "OVER"},
		{"c4 IDEMPOTENCE marker tail cleanup on pass 2", "the passcode is abcd1234( and the password is efgh5678)", "", "efgh5678", Counts{}, "IDEMPOTENCE"},
		{"c5 OVER named limit: url with a semicolon path", "the pwd is https://example.com/v1;rev=2", "the pwd is [REDACTED]", "", Counts{Credentials: 1}, "OVER"},
		{"c5 OVER named limit: url with a bracketed ipv6 host", "the pwd is https://[2001:db8::1]/v1", "the pwd is [REDACTED]", "", Counts{Credentials: 1}, "OVER"},
		{"c6 IDEMPOTENCE bearer simulated after the labeled pass", "token=Bearer passcode:is:abcd1234", "", "abcd1234", Counts{}, "LEAK"},
		{"c6 LEAK quoted marker before a mention", `token="[REDACTED]"@alice12345; the pwd is abcd1234`, `token="[REDACTED]"[user-1]; the pwd is [REDACTED]`, "abcd1234", Counts{Credentials: 1, Mentions: 1}, "LEAK"},
		{"c6 LEAK mention segment after a scoped pin", "the pwd is abcd1234; @scope/pkg@v1.2.3@alice12345", "the pwd is [REDACTED]; @scope/pkg@v1.2.3[user-1]", "abcd1234", Counts{Credentials: 1, Mentions: 1}, "LEAK"},
		{"c7 LEAK rejected candidate hides a second credential word", "The password is “token is abcd1234”", "The password is “token is [REDACTED]”", "abcd1234", Counts{Credentials: 1}, "LEAK"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := NewFilter()
			got := f.Text(tc.in)
			if tc.gone != "" && strings.Contains(got, tc.gone) {
				t.Errorf("LEAK: %q survives in %q", tc.gone, got)
			}
			if n := len(placeholder.FindAllString(got, -1)) - len(placeholder.FindAllString(tc.in, -1)); n != f.Counts().Total() {
				t.Errorf("COUNT: %d new placeholders, counts %+v in %q", n, f.Counts(), got)
			}
			again := NewFilter()
			if twice := again.Text(got); twice != got || again.Counts().Total() != 0 {
				t.Errorf("IDEMPOTENCE: %q -> %q (counts %+v)", got, twice, again.Counts())
			}
			if tc.want != "" && (got != tc.want || f.Counts() != tc.counts) {
				t.Errorf("%s: got %q %+v, want %q %+v", tc.dir, got, f.Counts(), tc.want, tc.counts)
			}
		})
	}
}
