package secrets

import (
	"encoding/base64"
	"reflect"
	"strings"
	"testing"
)

// A 1-2 character value gets the spellings of it that hold an escape byte (% or \):
// they are longer and more specific than the raw value, which is redacted at any length.
func TestShortValueEscapedSpellingIsRedacted(t *testing.T) {
	for name, c := range map[string]struct {
		b    Boundary
		echo string
	}{
		"userinfo a@":       {NewBoundary("clickhouse://syn-user:a%40@db.syn.example:9000/syn"), "password a%40 rejected"},
		"resolved a/ upper": {NewBoundaryWith("", "a/"), "password a%2F rejected"},
		"resolved a/ lower": {NewBoundaryWith("", "a/"), "password a%2f rejected"},
		"one rune":          {NewBoundaryWith("", "é"), "password %C3%A9 rejected"},
	} {
		if got := c.b.RedactText(c.echo); got != "password [REDACTED] rejected" {
			t.Errorf("%s: got %q", name, got)
		}
	}
}

// A short value's spelling without an escape byte ("+" for a space) is not added, and a
// whitespace-only value keeps only its raw form: either would hit ordinary text.
func TestShortValueSpellingWithoutAnEscapeByteIsNotAdded(t *testing.T) {
	if got := NewBoundaryWith("", " a").RedactText("x +a y"); got != "x +a y" {
		t.Errorf("space value: got %q", got)
	}
	if got := NewBoundaryWith("", " ").RedactText("x%20y"); got != "x%20y" {
		t.Errorf("whitespace-only value: got %q", got)
	}
}

// No new spelling of a value other than "%" matches a plain %25 in ordinary URL text.
func TestNoNewSpellingMatchesAPlainPercent25(t *testing.T) {
	const text = "GET /files?q=100%25&r=%2525&s=%252525 done"
	for _, value := range []string{"a@", "a/", "é", "李", "a b", "p@ss-word1", "syn/token+abc", `ab @c"d&e\f`} {
		if got := NewBoundaryWith("", value).RedactText(text); got != text {
			t.Errorf("value %q changed ordinary text: %q", value, got)
		}
	}
	if got := NewBoundaryWith("", "%").RedactText("q=100%25 done"); strings.Contains(got, "%") {
		t.Errorf(`value "%%": got %q`, got)
	}
}

// The four base64 spellings of a value alone are redacted (a gateway can echo an encoded
// key). The truncated prefix of one is not.
func TestBase64OfAValueAloneIsRedacted(t *testing.T) {
	for _, value := range []string{"syn-token-abc", "syn>>>token???"} {
		b := NewBoundaryWith("", TrimmedSpellings(value)...)
		for _, encoding := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
			form := encoding.EncodeToString([]byte(value))
			if got := b.RedactText("gateway echo: key=" + form + " end"); got != "gateway echo: key=[REDACTED] end" {
				t.Errorf("value %q form %q: got %q", value, form, got)
			}
		}
	}
	short := base64.StdEncoding.EncodeToString([]byte("ab"))
	if got := NewBoundaryWith("", "ab").RedactText("x " + short + " y"); got != "x "+short+" y" {
		t.Errorf("2-char value base64: got %q", got)
	}
}

const (
	synPEM      = "-----BEGIN SYN KEY-----\nSYNBODYLINEAAAA1111\nSYNBODYLINEBBBB2222\nAB==\n-----END SYN KEY-----\n"
	synPEMBody1 = "SYNBODYLINEAAAA1111"
	synPEMBody2 = "SYNBODYLINEBBBB2222"
)

func synPEMEchoes() map[string]string {
	return map[string]string{
		"indented": "  " + strings.ReplaceAll(strings.TrimRight(synPEM, "\n"), "\n", "\n  "),
		"crlf":     strings.ReplaceAll(synPEM, "\n", "\r\n"),
		"partial":  "key body " + synPEMBody1 + "\n" + synPEMBody2 + " end",
		"one line": "key body " + synPEMBody2,
	}
}

// Each body line of a PEM-armored value is redacted on its own, so an echo that
// re-indents it, converts its line ends, or cuts it keeps no body line.
func TestPEMBodyLinesAreRedactedInAnyLayout(t *testing.T) {
	b := NewBoundaryWith("", TrimmedSpellings(synPEM)...)
	for name, echo := range synPEMEchoes() {
		got := b.RedactText(echo)
		if strings.Contains(got, synPEMBody1) || strings.Contains(got, synPEMBody2) {
			t.Errorf("boundary %s: got %q", name, got)
		}
	}
	if got := b.RedactText(synPEMEchoes()["indented"]); !strings.Contains(got, "-----BEGIN SYN KEY-----") {
		t.Errorf("the armor line is not a secret: got %q", got)
	}
}

func TestRegisteredPEMBodyLinesAreRedactedInAnyLayout(t *testing.T) {
	ResetRegistered()
	t.Cleanup(ResetRegistered)
	Register("SYN_APP_KEY", synPEM)
	for name, echo := range synPEMEchoes() {
		got := RedactRegistered(echo)
		if strings.Contains(got, synPEMBody1) || strings.Contains(got, synPEMBody2) {
			t.Errorf("registry %s: got %q", name, got)
		}
	}
}

// A multi-line value without PEM armor is matched whole only: its lines can be ordinary text.
func TestMultiLineValueWithoutArmorIsNotSplit(t *testing.T) {
	const value = "syn-line-one-aaaa\nsyn-line-two-bbbb"
	if got := NewBoundaryWith("", value).RedactText("x syn-line-one-aaaa y"); got != "x syn-line-one-aaaa y" {
		t.Errorf("boundary: got %q", got)
	}
	ResetRegistered()
	t.Cleanup(ResetRegistered)
	Register("SYN_NOTE", value)
	if got := RedactRegistered("x syn-line-one-aaaa y"); got != "x syn-line-one-aaaa y" {
		t.Errorf("registry: got %q", got)
	}
}

// unparsableURLDSNs maps a URL-form DSN that net/url refuses (an IPv6 host list, a
// non-numeric port) to its decoded password.
var unparsableURLDSNs = map[string]string{
	"postgres://syn-user:syn-pass-123@[::1]:5432,[::2]:5432/syn":                   "syn-pass-123",
	"postgres://syn-user:syn-pass-123@h1:5432,h2:abc/syn":                          "syn-pass-123",
	"postgres://syn-user:syn%2Fpass-123@[::1]:5432,[::2]:5432/syn?sslmode=disable": "syn/pass-123",
}

// Such a DSN still gives its login and password to the Boundary.
func TestUnparsableURLDSNUserinfoIsRedacted(t *testing.T) {
	for dsn, password := range unparsableURLDSNs {
		if got := NewBoundary(dsn).RedactText("echo password " + password + " login syn-user"); got != "echo password [REDACTED] login [REDACTED]" {
			t.Errorf("%s: got %q", dsn, got)
		}
	}
}

// And to the registry: the password by value, the login in its echo shapes.
func TestRegisteredUnparsableURLDSNUserinfoIsRedacted(t *testing.T) {
	t.Cleanup(ResetRegistered)
	for dsn, password := range unparsableURLDSNs {
		ResetRegistered()
		RegisterDSN("SYN_URI", dsn)
		if got := RedactRegistered("echo password " + password + " rejected for user syn-user"); got != "echo password [REDACTED] rejected for user [REDACTED]" {
			t.Errorf("%s: got %q", dsn, got)
		}
	}
}

// A DSN net/url parses keeps exactly the components it had.
func TestParsedURLDSNComponentsAreUnchanged(t *testing.T) {
	const dsn = "postgres://syn-user:syn-pass-123@h1:5432,h2:5432/syn"
	if got, want := CredentialComponents(dsn), []string{dsn, "syn-pass-123", "syn-user"}; !reflect.DeepEqual(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
}

// The Boundary covers the three percent-encoding levels the log redactor decodes, with
// the hex digits of every level read in either case.
func TestOverEncodedSpellingsAreRedacted(t *testing.T) {
	b := NewBoundary("clickhouse://syn-user:p%2Fss-word1@db.syn.example:9000/syn")
	for _, echo := range []string{"p%2Fss-word1", "p%252Fss-word1", "p%252fss-word1", "p%25252Fss-word1", "p%25252fss-word1"} {
		if got := b.RedactText("echo " + echo + " end"); got != "echo [REDACTED] end" {
			t.Errorf("%s: got %q", echo, got)
		}
	}
	token := NewBoundaryWith("", TrimmedSpellings("syn/token+abc")...)
	if got := token.RedactText("twice syn%252Ftoken%252Babc"); got != "twice [REDACTED]" {
		t.Errorf("token twice encoded: got %q", got)
	}
}

// A login or password of fewer than three characters taken from a DSN net/url refuses
// is not a value of its own: redacted raw, it would cut every such letter out of the
// text (the DSN's own bytes stay covered).
func TestUnparsableURLDSNShortComponentIsNotAValue(t *testing.T) {
	const text = "refused: the -postgres-uri could not be parsed; password syn-pass-123"
	if got := NewBoundary("postgres://u:syn-pass-123@ =x").RedactText(text); got != "refused: the -postgres-uri could not be parsed; password [REDACTED]" {
		t.Errorf("got %q", got)
	}
}

// Text before, between or after the armored blocks of a configured key file (an
// export preamble, a chain note) is not a secret; the body lines inside are.
func TestPEMTextOutsideTheBlocksIsNotASecret(t *testing.T) {
	const value = "Bag Attributes\n    localKeyID: 01 02\n" + synPEM + "Certificate chain\n" +
		"-----BEGIN SYN CERT-----\nSYNCERTLINECCCC3333\n-----END SYN CERT-----\nKey export complete\n"
	const text = "x Bag Attributes y Certificate chain z Key export complete w SYNBODYLINEAAAA1111 v SYNCERTLINECCCC3333"
	const want = "x Bag Attributes y Certificate chain z Key export complete w [REDACTED] v [REDACTED]"
	if got := NewBoundaryWith("", value).RedactText(text); got != want {
		t.Errorf("boundary: got %q", got)
	}
	ResetRegistered()
	t.Cleanup(ResetRegistered)
	Register("SYN_APP_KEY", value)
	if got := RedactRegistered(text); got != want {
		t.Errorf("registry: got %q", got)
	}
}

// A fallback login or password whose escapes decode to invalid UTF-8 keeps its escaped
// spelling: registering it does not panic, and the escaped text is still redacted.
func TestUnparsableURLDSNInvalidUTF8ComponentKeepsItsEscapedSpelling(t *testing.T) {
	const dsn = "postgres://syn-%FF:syn-pass-123@host:abc/db"
	t.Cleanup(ResetRegistered)
	ResetRegistered()
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("RegisterDSN panicked: %v", r)
			}
		}()
		RegisterDSN("SYN_URI", dsn)
		RegisterDSN("SYN_SHORT_URI", "postgres://syn-user:pw%FF@host:abc/db")
	}()
	if got := RedactRegistered("rejected for user syn-%FF"); got != "rejected for user [REDACTED]" {
		t.Errorf("registry: got %q", got)
	}
	if got := NewBoundary(dsn).RedactText("login syn-%FF password syn-pass-123"); got != "login [REDACTED] password [REDACTED]" {
		t.Errorf("boundary: got %q", got)
	}
}
