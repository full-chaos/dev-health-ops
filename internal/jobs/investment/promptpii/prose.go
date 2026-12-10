package promptpii

import (
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

const proseMaxFillers = 5

const proseValueMinBytes = 8

const proseLongestCredentialWord = len("private_keys")

const proseSentenceEnd = ".,;:!?"

const proseWordOpenMarks = "\"'`“‘«(<*"

const proseWordCloseMarks = "\"'`”’»*:"

var proseCredentialWords = wordSet("password", "passwords", "passwd", "pwd", "passphrase", "passcode", "secret", "secrets",
	"token", "tokens", "credential", "credentials", "apikey", "apikeys", "api_key", "api_keys", "api-key", "api-keys",
	"secretkey", "secretkeys", "secret_key", "secret_keys", "secret-key", "secret-keys", "accesskey", "accesskeys",
	"access_key", "access_keys", "access-key", "access-keys", "privatekey", "privatekeys", "private_key", "private_keys",
	"private-key", "private-keys")

// Bare "key" is a credential word only after one of these ("api key"); "primary key" is not.
var proseKeyQualifiers = wordSet("api", "secret", "access", "private")

var proseFillerWords = wordSet("is", "was", "are", "were", "be", "been", "being", "will", "would", "should", "must",
	"has", "have", "had", "now", "currently", "still", "also", "set", "to", "as", "equals", "equal", "provided",
	"generated", "given", "assigned", "changed", "reset", "updated", "stored", "saved", "shown", "here")

// A link word is a filler only after another filler ("set to"): "token to x" is ordinary text.
var proseLinkWords = wordSet("to", "as")

// A value holding one of these was decided by an earlier pass, so a second pass never takes it.
var proseOtherPlaceholder = regexp.MustCompile(`\[(?:email|phone|user)-\d+\]`)

// A value that is wholly one of these forms follows credential words in ordinary text.
var proseExemptions = []*regexp.Regexp{
	regexp.MustCompile(`^\d{4}(?:-\d{1,2}-\d{1,2}|/\d{1,2}/\d{1,2}|\.\d{1,2}\.\d{1,2})(?:[T_]\d{1,2}:\d{2}(?::\d{2}(?:[.,]\d+)?)?(?:Z|[+-]\d{2}(?::?\d{2})?)?)?$`),
	regexp.MustCompile(`^\d{1,2}(?:-\d{1,2}-|/\d{1,2}/|\.\d{1,2}\.)\d{2,4}$`),
	regexp.MustCompile(`^\d{1,2}:\d{2}(?::\d{2}(?:[.,]\d+)?)?(?:Z|[+-]\d{2}(?::?\d{2})?)?$`),
	regexp.MustCompile(`^[vV]?\d+(?:\.\d+)+(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$`),
	regexp.MustCompile(`^[+-]?\d{1,3}(?:,\d{3})+(?:\.\d+)?$`),
	regexp.MustCompile(`^(?:[A-Za-z][A-Za-z0-9+.-]*://|www\.)[A-Za-z0-9.-]+(?::\d+)?(?:[/?#](?:[A-Za-z0-9._~:/?#@!$&()*+=\[\]-]|%[0-9A-Fa-f]{2})*)?$`),
	regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]*-\d+$`),
	regexp.MustCompile(`^[\w.-]+/[\w.-]+#\d+$`),
	regexp.MustCompile(`^(?:/|~/|\.\.?/|[A-Za-z]:\\)[\w./\\-]*$`),
	regexp.MustCompile(`^(?:[\w.-]+/)*[\w.-]+\.(?i:go|mod|sum|py|pyi|ipynb|js|mjs|cjs|ts|tsx|jsx|vue|svelte|java|kt|rb|rs|c|h|cc|cpp|hpp|cs|swift|php|sh|bash|zsh|ps1|sql|graphql|gql|md|txt|rst|json|jsonl|yaml|yml|toml|ini|cfg|conf|xml|html|htm|css|scss|csv|tsv|log|lock|proto|tf|tfvars|tpl|tmpl|mk|png|jpg|jpeg|gif|svg|pdf|zip|tar|gz|tgz|whl|jar|wasm|bin|exe|dll|so|dylib|patch|diff|bak|tmp|out)$`),
	regexp.MustCompile(`^(?:[\w.-]+/)+$`),
	regexp.MustCompile(`^[A-Za-z][A-Za-z_-]*(?:\.[A-Za-z_-]+)*\.v\d+$`),
	regexp.MustCompile(`^[A-Za-z][A-Za-z0-9]*[_.][\w.]*=\$?\w[\w.-]*$`),
	regexp.MustCompile(`(?i)^` + proseTechTerm + `(?:[-/+]` + proseTechTerm + `)*$`),
}

// proseTechTerm is a letters-only word or a closed list of technical terms that hold digits.
const proseTechTerm = `(?:[a-z]+|base(?:32|64)(?:url)?|sha-?(?:1|224|256|384|512)|sha3-?(?:256|512)|md5|crc32|utf-?(?:8|16|32)|ed25519|ed448|x25519|x509|[rhep]s(?:256|384|512)|p-?(?:256|384|521)|aes-?(?:128|192|256)|oauth2|http[23]|ipv[46]|k8s|i18n|l10n|a11y|s3|ec2|pkcs\d+)`

// proseMark is a wrapper: a toggle mark (quote, backtick, star run) opens and closes with the same text.
type proseMark struct {
	open, close string
	toggle      bool
}

var proseMarks = []proseMark{{"(", ")", false}, {"<", ">", false}, {"“", "”", false}, {"‘", "’", false}, {"«", "»", false},
	{"\"", "\"", true}, {"`", "`", true}, {"*", "*", true}, {"'", "'", true}}

// prosePart is a run of a White_Space word, cut at zero-width chars and after ":".
type prosePart struct{ start, end, wordStart int }

type proseSpan struct {
	start, end int
	counted    bool
}

type proseOpener struct{ kind, start, end int }

type prosePair struct{ open, openEnd, close, closeEnd int }

func wordSet(words ...string) map[string]bool {
	set := make(map[string]bool, len(words))
	for _, w := range words {
		set[w] = true
	}
	return set
}

// redactProseCredentials hides unlabeled prose credentials ("the api key is abcd1234") and counts them.
func redactProseCredentials(text string) (string, int) {
	if !mayHoldProseCredential(strings.ToLower(text)) {
		return text, 0
	}
	parts := proseParts(text)
	var found []proseSpan
	for i := 0; i < len(parts); i++ {
		if !isProseCredentialWord(text, parts, i) {
			continue
		}
		start := proseValueStart(text, parts, i+1)
		if start < 0 {
			continue
		}
		end := len(text)
		if n := strings.IndexFunc(text[start:], unicode.IsSpace); n >= 0 {
			end = start + n
		}
		coreStart, coreEnd := proseCore(text, start, end)
		if counted, ok := proseValueChosen(text[coreStart:coreEnd]); ok {
			found = append(found, proseSpan{coreStart, coreEnd, counted})
		}
		for i+1 < len(parts) && parts[i+1].start < end {
			i++
		}
	}
	if len(found) == 0 {
		return text, 0
	}
	extents, values := credentialSpans(text)
	owned := effectiveSpans(maskSpans(text, values))
	var out strings.Builder
	written, count := 0, 0
	for _, v := range found {
		if intersectsAny(v, extents) || equalsAny(v, owned) {
			continue
		}
		out.WriteString(text[written:v.start])
		out.WriteString(credentialMarker)
		written = v.end
		if v.counted {
			count++
		}
	}
	if written == 0 {
		return text, 0
	}
	out.WriteString(text[written:])
	return out.String(), count
}

func mayHoldProseCredential(lower string) bool {
	for _, stem := range []string{"pass", "pwd", "secret", "token", "credential", "key"} {
		if strings.Contains(lower, stem) {
			return true
		}
	}
	return false
}

func isZeroWidth(r rune) bool {
	return r == '\u200b' || r == '\u200c' || r == '\u200d' || r == '\u2060' || r == '\ufeff'
}

func proseParts(text string) []prosePart {
	var parts []prosePart
	wordStart := -1
	for i, r := range text {
		if unicode.IsSpace(r) {
			if wordStart >= 0 {
				parts = splitProseWord(parts, text, wordStart, i)
				wordStart = -1
			}
		} else if wordStart < 0 {
			wordStart = i
		}
	}
	if wordStart >= 0 {
		parts = splitProseWord(parts, text, wordStart, len(text))
	}
	return parts
}

func splitProseWord(parts []prosePart, text string, wordStart, wordEnd int) []prosePart {
	partStart := wordStart
	for i := wordStart; i < wordEnd; {
		r, size := utf8.DecodeRuneInString(text[i:wordEnd])
		switch {
		case isZeroWidth(r):
			if i > partStart {
				parts = append(parts, prosePart{partStart, i, wordStart})
			}
			partStart = i + size
		case r == ':':
			parts = append(parts, prosePart{partStart, i + size, wordStart})
			partStart = i + size
		}
		i += size
	}
	if wordEnd > partStart {
		parts = append(parts, prosePart{partStart, wordEnd, wordStart})
	}
	return parts
}

func trimProseWord(word string) string {
	return strings.TrimRight(strings.TrimLeft(word, proseWordOpenMarks), proseWordCloseMarks)
}

func isProseCredentialWord(text string, parts []prosePart, i int) bool {
	word := trimProseWord(text[parts[i].start:parts[i].end])
	lower := strings.ToLower(word)
	if proseCredentialWords[lower] {
		return true
	}
	if lower == "key" || lower == "keys" {
		return i > 0 && proseKeyQualifiers[strings.ToLower(trimProseWord(text[parts[i-1].start:parts[i-1].end]))]
	}
	for k := max(1, len(word)-proseLongestCredentialWord); k < len(word); k++ {
		boundary := strings.IndexByte("_-.", word[k-1]) >= 0 || (word[k] >= 'A' && word[k] <= 'Z')
		if boundary && proseCredentialWords[strings.ToLower(word[k:])] {
			return true
		}
	}
	return false
}

// proseValueStart needs a filler: a bare "secret x" is left to platform/logging, which keeps JSON keys out.
func proseValueStart(text string, parts []prosePart, j int) int {
	for fillers := 0; j < len(parts); j++ {
		part := parts[j]
		first := parts[j-1].wordStart != part.wordStart
		word := strings.ToLower(strings.TrimSuffix(text[part.start:part.end], ":"))
		filler := proseFillerWords[word] && (fillers > 0 || !proseLinkWords[word])
		if filler && fillers < proseMaxFillers && !(first && part.start > part.wordStart) {
			fillers++
			continue
		}
		if fillers == 0 {
			return -1
		}
		if first {
			return part.wordStart
		}
		return part.start
	}
	return -1
}

// proseCore: a closer of an earlier opener ends the value; bytes inside a pair stay value bytes.
func proseCore(text string, start, end int) (int, int) {
	lineStart := strings.LastIndexByte(text[:start], '\n') + 1
	var stack []proseOpener
	var pairs []prosePair
	for i := lineStart; i < end; {
		kind, size, closing := proseMarkAt(text, i, end)
		if kind < 0 {
			_, w := utf8.DecodeRuneInString(text[i:end])
			i += w
			continue
		}
		at := -1
		if closing || proseMarks[kind].toggle {
			for k := len(stack) - 1; k >= 0; k-- {
				if stack[k].kind == kind && (!proseMarks[kind].toggle || stack[k].end-stack[k].start == size) {
					at = k
					break
				}
			}
		}
		if at >= 0 {
			pairs = append(pairs, prosePair{stack[at].start, stack[at].end, i, i + size})
			stack = stack[:at]
		} else if !closing {
			stack = append(stack, proseOpener{kind, i, i + size})
		}
		i += size
	}
	for _, p := range pairs {
		if p.open < start && p.close >= start {
			end = p.close
			break
		}
	}
	openInValue := false
	for _, o := range stack {
		openInValue = openInValue || (o.start >= start && o.start < end)
	}
	if !openInValue {
		end = start + len(strings.TrimRight(text[start:end], proseSentenceEnd))
	}
	for peeled := true; peeled; {
		peeled = false
		for _, p := range pairs {
			if p.open == start && p.closeEnd == end && p.openEnd < p.close {
				start, end, peeled = p.openEnd, p.close, true
				break
			}
		}
	}
	return start, end
}

// proseMarkAt: a run of one toggle char is one mark ("**"); an apostrophe inside a word is no mark.
func proseMarkAt(text string, i, end int) (kind, size int, closing bool) {
	for k, m := range proseMarks {
		if m.toggle {
			if text[i] != m.open[0] {
				continue
			}
			n := 1
			for i+n < end && text[i+n] == text[i] {
				n++
			}
			if text[i] == '\'' && n == 1 && letterBefore(text, i) && i+1 < end && letterAt(text, i+1) {
				return -1, 0, false
			}
			return k, n, false
		}
		if strings.HasPrefix(text[i:end], m.open) {
			return k, len(m.open), false
		}
		if strings.HasPrefix(text[i:end], m.close) {
			return k, len(m.close), true
		}
	}
	return -1, 0, false
}

func letterBefore(text string, i int) bool {
	r, _ := utf8.DecodeLastRuneInString(text[:i])
	return unicode.IsLetter(r)
}

func letterAt(text string, i int) bool {
	r, _ := utf8.DecodeRuneInString(text[i:])
	return unicode.IsLetter(r)
}

// proseValueChosen: a marker with more bytes is a credential platform/logging cut short and counted.
func proseValueChosen(value string) (counted, ok bool) {
	if value == "" || value == credentialMarker || proseOtherPlaceholder.MatchString(value) {
		return false, false
	}
	if strings.Contains(value, credentialMarker) {
		return false, true
	}
	if len(value) < proseValueMinBytes || strings.IndexFunc(value, unicode.IsDigit) < 0 {
		return false, false
	}
	for _, exempt := range proseExemptions {
		if exempt.MatchString(value) {
			return false, false
		}
	}
	return true, true
}

// credentialSpans returns each labeled, Authorization and bearer match and its value.
func credentialSpans(text string) (extents, values [][2]int) {
	for _, pattern := range []*regexp.Regexp{labeledSecretPattern, authorizationPattern, bearerPattern} {
		for _, m := range pattern.FindAllStringSubmatchIndex(text, -1) {
			extents = append(extents, [2]int{m[0], m[1]})
			values = append(values, [2]int{m[len(m)-2], m[len(m)-1]})
		}
	}
	return extents, values
}

// effectiveSpans: what the e-mail, pin, mention and phone passes of Text replace or keep, in their order.
func effectiveSpans(text string) [][2]int {
	b := []byte(text)
	var spans [][2]int
	add := func(start, end int, replaced bool) {
		spans = append(spans, [2]int{start, end})
		if replaced {
			maskBytes(b, start, end)
		}
	}
	for _, m := range emailPattern.FindAllStringIndex(string(b), -1) {
		add(m[0], m[1], !isPackagePin(string(b[m[0]:m[1]])))
	}
	for _, m := range jiraMentionPattern.FindAllStringIndex(string(b), -1) {
		add(m[0], m[1], true)
	}
	current := string(b)
	var pins [][2]int
	for _, m := range scopedPinPattern.FindAllStringSubmatchIndex(current, -1) {
		if m[0] > 0 && strings.IndexByte("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_@.]", current[m[0]-1]) >= 0 {
			continue
		}
		if pinTagPattern.MatchString(current[m[2]:m[3]]) {
			pins = append(pins, [2]int{m[0], m[1]})
			add(m[0], m[1], false)
		}
	}
	for _, m := range mentionPattern.FindAllStringIndex(current, -1) {
		at := m[0] + strings.IndexByte(current[m[0]:m[1]], '@')
		if !insideAny(at, pins) {
			add(at, m[1], true)
		}
	}
	for _, pattern := range phonePatterns {
		for _, m := range pattern.FindAllStringIndex(string(b), -1) {
			if digits := countDigits(string(b[m[0]:m[1]])); digits >= 8 && digits <= 15 {
				add(m[0], m[1], true)
			}
		}
	}
	for _, m := range digitRunPattern.FindAllStringIndex(string(b), -1) {
		if m[1]-m[0] == plainPhoneDigits {
			add(m[0], m[1], true)
		}
	}
	return spans
}

func maskSpans(text string, spans [][2]int) string {
	b := []byte(text)
	for _, s := range spans {
		maskBytes(b, s[0], s[1])
	}
	return string(b)
}

// maskBytes keeps offsets: "[##]" reads like a placeholder to the patterns after it.
func maskBytes(b []byte, start, end int) {
	for i := start; i < end; i++ {
		b[i] = '#'
	}
	if end-start >= 2 {
		b[start], b[end-1] = '[', ']'
	}
}

func intersectsAny(v proseSpan, spans [][2]int) bool {
	for _, s := range spans {
		if v.start < s[1] && s[0] < v.end {
			return true
		}
	}
	return false
}

func equalsAny(v proseSpan, spans [][2]int) bool {
	for _, s := range spans {
		if v.start == s[0] && v.end == s[1] {
			return true
		}
	}
	return false
}

func insideAny(i int, spans [][2]int) bool {
	for _, s := range spans {
		if i >= s[0] && i < s[1] {
			return true
		}
	}
	return false
}
