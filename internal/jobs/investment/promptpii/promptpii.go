// Package promptpii is the one deterministic filter between synced work-item,
// pull-request and commit text and the investment categorization prompt. It
// replaces credential-shaped tokens, URLs with userinfo, e-mail addresses,
// phone numbers and @-mentions before the text bundle is built, so the prompt,
// the bundle hash and every quote the model returns are all made from the same
// filtered text.
//
// Named limits: a package pin whose tag is not a known release channel or a
// version (name@somebranch), and an image digest (name@sha256:...), are read as
// an address; a real address whose dotless host is a release channel or version
// (alice@latest) cannot be told from a pin and stays; a credential written in
// prose with no label is matched only through the closed lists of prose.go and
// only when its value holds a digit (the password is hunterpass stays); a URL
// after a credential word stays only when it holds the URL characters of
// prose.go alone, which leave out "," and ";" (the token is
// https://example.com/search?ids=123,456 is redacted whole).
package promptpii

import (
	"maps"
	"regexp"
	"strconv"
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/platform/logging"
)

// credentialMarker is what platform/logging puts where it hides a credential.
const credentialMarker = "[REDACTED]"

// Counts is how many values of each class a filter replaced. It never holds a
// value. UnsettledTexts is not a replaced value: it counts texts whose last
// allowed pass still changed them (see textMaxPasses).
type Counts struct {
	Credentials    int
	Emails         int
	Phones         int
	Mentions       int
	UnsettledTexts int
}

// Total is the number of replaced values.
func (c Counts) Total() int { return c.Credentials + c.Emails + c.Phones + c.Mentions }

// Add returns the sum of two counts.
func (c Counts) Add(o Counts) Counts {
	return Counts{
		Credentials:    c.Credentials + o.Credentials,
		Emails:         c.Emails + o.Emails,
		Phones:         c.Phones + o.Phones,
		Mentions:       c.Mentions + o.Mentions,
		UnsettledTexts: c.UnsettledTexts + o.UnsettledTexts,
	}
}

var (
	// A dotless host ("alice@localhost") is an address too. The host starts with a
	// letter so "react@18.3.1" stays a package pin.
	emailPattern = regexp.MustCompile(`[\p{L}\p{N}._%+'-]+@\p{L}[\p{L}\p{N}-]*(?:\.[\p{L}\p{N}-]+)*`)

	// An explicit assignment of a credential label: "password: x", "token=x".
	labeledSecretPattern = regexp.MustCompile(`(?i)\b(passwords?|passwd|passphrase|pwd|secret|api[_ -]?key|access[_-]?token|auth[_-]?token|client[_-]?secret|token)(\s*[:=]\s*)("[^"\n]+"|'[^'\n]+'|[^\s"',;]+)`)

	// An Authorization header value, with or without a scheme word, and a
	// bearer token written in prose (which must hold a digit, so "bearer of
	// bad news" stays).
	authorizationPattern = regexp.MustCompile(`(?i)\b(authorization\s*[:=]\s*(?:(?:bearer|basic|token)\s+)?)([^\s"',;]+)`)
	bearerPattern        = regexp.MustCompile(`(?i)\b(bearer\s+)([^\s"',;]*\d[^\s"',;]*)`)

	// A package pin: a package or action name, "@", and a release channel or a
	// version ("lodash@latest", "vite@beta.3", "pkg@v18.3.1"). The name holds only
	// package-name characters (no "+", "%" or quote, which only an address
	// carries). A host with a name part ("beta.example.com") is still an address.
	packageNamePattern = regexp.MustCompile(`^[A-Za-z0-9._~-]+$`)
	pinTagPattern      = regexp.MustCompile(`(?i)^(?:(?:latest|next|beta|alpha|canary|nightly|rc|lts|insiders|experimental|preview|snapshot)(?:[.-]\d+)*|v?\d+(?:\.\d+)*(?:[-+][A-Za-z0-9.+-]+)?)$`)

	// A scoped package pin ("@scope/pkg@latest", "@types/node@18.3.1"): the
	// mention pass must not read its scope as a mention.
	scopedPinPattern = regexp.MustCompile(`@[A-Za-z0-9][A-Za-z0-9._~-]*/[A-Za-z0-9][A-Za-z0-9._~-]*@([A-Za-z0-9][A-Za-z0-9._+-]*)`)

	// Jira wiki mentions: [~username] and [~accountid:...].
	jiraMentionPattern = regexp.MustCompile(`\[~[^\]\s]{1,128}\]`)

	// GitHub, GitLab, Linear and Slack style mentions. RE2 has no lookbehind, so
	// the character before the "@" is captured and written back.
	mentionPattern = regexp.MustCompile(`(^|[^A-Za-z0-9_@.\]])@[A-Za-z0-9](?:[A-Za-z0-9_-]|\.[A-Za-z0-9])*(?:/[A-Za-z0-9_-]+)?`)

	// A phone number needs a leading "+" or the separators of a national format.
	// Other digit runs (an issue number, a timestamp) are not matched, except a
	// run of exactly ten digits (see digitRunPattern).
	phonePatterns = []*regexp.Regexp{
		regexp.MustCompile(`\+\d{1,3}(?:[\s.-]?\(?\d{1,4}\)?){2,5}`),
		regexp.MustCompile(`\(?\b\d{3}\)?[\s.-]\d{3}[\s.-]\d{4}\b`),
		regexp.MustCompile(`\b0\d{2,4}[\s.-]\d{3,4}[\s.-]\d{3,4}\b`),
		regexp.MustCompile(`\(\d{1,4}\)[\s.-]?\d{3,4}[\s.-]\d{3,4}\b`),
		regexp.MustCompile(`\b0\d(?:[\s.-]\d{2}){4}\b`),
	}

	// A whole run of digits is a plain phone number when it is exactly ten
	// digits long. The run is maximal, so it is bounded by non-digits.
	digitRunPattern = regexp.MustCompile(`\d+`)
)

const plainPhoneDigits = 10

// Filter replaces PII with placeholders that are stable for one filter: the
// same value gets the same placeholder, in the order the values first appear.
// A Filter is for one work unit; it is not safe for concurrent use.
type Filter struct {
	emails   map[string]int
	phones   map[string]int
	mentions map[string]int
	counts   Counts
}

// NewFilter returns an empty filter.
func NewFilter() *Filter {
	return &Filter{emails: map[string]int{}, phones: map[string]int{}, mentions: map[string]int{}}
}

// Counts returns what the filter replaced so far.
func (f *Filter) Counts() Counts { return f.counts }

func ordinal(seen map[string]int, value string) int {
	key := strings.ToLower(value)
	n, ok := seen[key]
	if !ok {
		n = len(seen) + 1
		seen[key] = n
	}
	return n
}

// textMaxPasses bounds the passes of one Text call. A var only so a test can lower it.
var textMaxPasses = 4

// Text returns text with every supported PII class replaced. A placeholder can
// change how marks pair or complete a Jira mention, so Text passes the text
// again until a pass changes nothing: Text(Text(x)) == Text(x). A pass only
// ever hides more. At textMaxPasses it returns the last pass and counts the
// text in UnsettledTexts.
func (f *Filter) Text(text string) string {
	out := f.pass(text)
	for n := 1; out != text; n++ {
		if n == textMaxPasses {
			f.counts.UnsettledTexts++
			break
		}
		text, out = out, f.pass(out)
	}
	return out
}

func (f *Filter) pass(text string) string {
	if text == "" {
		return text
	}
	// Credentials first: a "user:secret@host" URL must be gone before the
	// e-mail pattern reads "secret@host.example" as an address.
	logged := logging.RedactCredentialShapes(text)
	f.counts.Credentials += strings.Count(logged, credentialMarker) - strings.Count(text, credentialMarker)

	// The passes run on a copy; prose values are then decided against the spans they took.
	passes := f.clone()
	filtered, spans, extents := passes.runPasses(logged)
	found := proseCandidates(logged, !strings.Contains(text, credentialMarker))
	chosen, dropped := decideProse(found, spans, extents)
	if len(chosen) == 0 {
		*f = *passes
		return filtered
	}
	return f.emit(logged, spans, dropped, chosen, !strings.Contains(text, credentialMarker))
}

func (f *Filter) clone() *Filter {
	return &Filter{emails: maps.Clone(f.emails), phones: maps.Clone(f.phones), mentions: maps.Clone(f.mentions), counts: f.counts}
}

// runPasses rewrites logged text pass by pass and returns each decision as a span of logged,
// plus the whole extent of every labeled, Authorization and bearer match.
func (f *Filter) runPasses(logged string) (string, []piiSpan, [][2]int) {
	r := newRewriting(logged)
	var spans []piiSpan
	var extents [][2]int
	var edits []rewriteEdit
	for _, m := range labeledSecretPattern.FindAllStringSubmatchIndex(r.text, -1) {
		extents = append(extents, r.span(m[0], m[1]))
		if strings.Trim(r.text[m[6]:m[7]], `"'`) == credentialMarker {
			continue
		}
		f.counts.Credentials++
		edits = append(edits, rewriteEdit{m[6], m[7], credentialMarker, classCredential, ""})
	}
	spans = append(spans, r.apply(edits)...)

	for _, pattern := range []*regexp.Regexp{authorizationPattern, bearerPattern} {
		edits = nil
		for _, m := range pattern.FindAllStringSubmatchIndex(r.text, -1) {
			extents = append(extents, r.span(m[0], m[1]))
			if r.text[m[4]:m[5]] == credentialMarker {
				continue
			}
			f.counts.Credentials++
			edits = append(edits, rewriteEdit{m[4], m[5], credentialMarker, classCredential, ""})
		}
		spans = append(spans, r.apply(edits)...)
	}

	edits = nil
	for _, m := range emailPattern.FindAllStringIndex(r.text, -1) {
		value := r.text[m[0]:m[1]]
		if isPackagePin(value) {
			spans = append(spans, r.keep(m[0], m[1]))
			continue
		}
		f.counts.Emails++
		edits = append(edits, rewriteEdit{m[0], m[1], "[email-" + strconv.Itoa(ordinal(f.emails, value)) + "]", classEmail, value})
	}
	spans = append(spans, r.apply(edits)...)

	edits = nil
	for _, m := range jiraMentionPattern.FindAllStringIndex(r.text, -1) {
		// Keyed by the logged bytes: an e-mail placeholder in r.text is only provisional.
		s := r.span(m[0], m[1])
		value := logged[s[0]:s[1]]
		f.counts.Mentions++
		edits = append(edits, rewriteEdit{m[0], m[1], "[user-" + strconv.Itoa(ordinal(f.mentions, value)) + "]", classMention, value})
	}
	spans = append(spans, r.apply(edits)...)

	if strings.Contains(r.text, "@") {
		var keeps []piiSpan
		edits, keeps = f.mentionEdits(r)
		spans = append(spans, keeps...)
		spans = append(spans, r.apply(edits)...)
	}

	for _, pattern := range phonePatterns {
		edits = nil
		for _, m := range pattern.FindAllStringIndex(r.text, -1) {
			value := r.text[m[0]:m[1]]
			if digits := countDigits(value); digits < 8 || digits > 15 {
				continue
			}
			f.counts.Phones++
			edits = append(edits, rewriteEdit{m[0], m[1], "[phone-" + strconv.Itoa(ordinal(f.phones, value)) + "]", classPhone, value})
		}
		spans = append(spans, r.apply(edits)...)
	}
	edits = nil
	for _, m := range digitRunPattern.FindAllStringIndex(r.text, -1) {
		value := r.text[m[0]:m[1]]
		if len(value) != plainPhoneDigits {
			continue
		}
		f.counts.Phones++
		edits = append(edits, rewriteEdit{m[0], m[1], "[phone-" + strconv.Itoa(ordinal(f.phones, value)) + "]", classPhone, value})
	}
	spans = append(spans, r.apply(edits)...)
	return r.text, spans, extents
}

// isPackagePin: "alice@latest" cannot be told from "lodash@latest" and stays; a
// plus-address, a host with a name part and any other dotless host are addresses.
func isPackagePin(m string) bool {
	at := strings.LastIndexByte(m, '@')
	return packageNamePattern.MatchString(m[:at]) && pinTagPattern.MatchString(m[at+1:])
}

// mentionEdits replaces @-mentions outside scoped package pins, segment by segment.
func (f *Filter) mentionEdits(r *rewriting) ([]rewriteEdit, []piiSpan) {
	text := r.text
	var edits []rewriteEdit
	var keeps []piiSpan
	segment := func(from, to int) {
		for _, m := range mentionPattern.FindAllStringIndex(text[from:to], -1) {
			value := text[from+m[0] : from+m[1]]
			at := strings.IndexByte(value, '@')
			f.counts.Mentions++
			edits = append(edits, rewriteEdit{from + m[0] + at, from + m[1], "[user-" + strconv.Itoa(ordinal(f.mentions, value[at:])) + "]", classMention, value[at:]})
		}
	}
	last := 0
	for _, match := range scopedPinPattern.FindAllStringSubmatchIndex(text, -1) {
		start, end := match[0], match[1]
		if start > 0 && strings.IndexByte("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_@.]", text[start-1]) >= 0 {
			continue
		}
		if !pinTagPattern.MatchString(text[match[2]:match[3]]) {
			continue
		}
		segment(last, start)
		keeps = append(keeps, r.keep(start, end))
		last = end
	}
	segment(last, len(text))
	return edits, keeps
}

func countDigits(s string) int {
	n := 0
	for i := 0; i < len(s); i++ {
		if s[i] >= '0' && s[i] <= '9' {
			n++
		}
	}
	return n
}
