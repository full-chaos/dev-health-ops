package promptpii

import (
	"regexp"
	"slices"
	"strconv"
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

// proseSpan is a value to render; wstart, wend are its bounds before the wrapper is peeled.
// alt is the next cut of the same value (main's cut, then the cross cut), tried when the value is dropped.
type proseSpan struct {
	start, end   int
	wstart, wend int
	counted      bool
	alt          *proseSpan
}

// proseCut is how far a closer may cross the openers a value opened. proseCutStop stops it at a
// directional opener and at a toggle opener whose closer follows; proseCutMain only at a directional
// opener; proseCutCross at none.
type proseCut int

const (
	proseCutStop proseCut = iota
	proseCutMain
	proseCutCross
)

type proseOpener struct{ kind, start, end int }

type prosePair struct{ open, openEnd, close, closeEnd int }

func wordSet(words ...string) map[string]bool {
	set := make(map[string]bool, len(words))
	for _, w := range words {
		set[w] = true
	}
	return set
}

// proseCandidates returns each prose credential value of text; no value hides the credential words in it.
func proseCandidates(text string, cutAllowed bool) []proseSpan {
	if !mayHoldProseCredential(strings.ToLower(text)) {
		return nil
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
		var cuts []proseSpan
		for _, cut := range []proseCut{proseCutStop, proseCutMain, proseCutCross} {
			if v, ok := proseValue(text, start, end, cutAllowed, cut); ok && !slices.Contains(cuts, v) {
				cuts = append(cuts, v)
			}
		}
		if len(cuts) == 0 {
			continue
		}
		for k := len(cuts) - 2; k >= 0; k-- {
			cuts[k].alt = &cuts[k+1]
		}
		found = append(found, cuts[0])
	}
	return found
}

// proseValue cuts and decides one value; a value too short once its trailing marks are cut keeps them.
func proseValue(text string, start, end int, cutAllowed bool, cut proseCut) (proseSpan, bool) {
	coreStart, coreEnd, wStart, wEnd := proseCore(text, start, end, false, cut)
	counted, ok := proseValueChosen(text[coreStart:coreEnd], cutAllowed)
	if !ok && proseCutShort(text[coreStart:coreEnd]) {
		coreStart, coreEnd, wStart, wEnd = proseCore(text, start, end, true, cut)
		counted, ok = proseValueChosen(text[coreStart:coreEnd], cutAllowed)
	}
	return proseSpan{start: coreStart, end: coreEnd, wstart: wStart, wend: wEnd, counted: counted}, ok
}

// decideProse drops a value a labeled match covers or a pass span holds whole; spans it holds,
// overlaps or (a credential) touches are dropped and the value grows over them. A value that
// overlaps a chosen value joins it.
func decideProse(found []proseSpan, spans []piiSpan, extents [][2]int) ([]proseSpan, []bool) {
	dropped := make([]bool, len(spans))
	var chosen []proseSpan
	for _, v := range found {
		grown, merged, ok := proseGrow(v, spans, extents, dropped)
		for alt := v.alt; !ok && alt != nil; alt = alt.alt {
			grown, merged, ok = proseGrow(*alt, spans, extents, dropped)
		}
		if !ok {
			continue
		}
		for _, i := range merged {
			dropped[i] = true
		}
		for joined := true; joined; {
			joined = false
			kept := chosen[:0]
			for _, c := range chosen {
				if grown.start < c.end && c.start < grown.end {
					grown.start, grown.end = min(grown.start, c.start), max(grown.end, c.end)
					grown.counted = grown.counted || c.counted
					joined = true
					continue
				}
				kept = append(kept, c)
			}
			chosen = kept
			if joined {
				grown, merged, _ = proseSpread(grown, spans, dropped)
				for _, i := range merged {
					dropped[i] = true
				}
			}
		}
		chosen = append(chosen, grown)
	}
	return chosen, dropped
}

// proseGrow grows v over the spans it overlaps or (a credential) touches; ok is false when v is dropped.
func proseGrow(
	v proseSpan, spans []piiSpan, extents [][2]int, dropped []bool,
) (proseSpan, []int, bool) {
	if intersectsAny(v, extents) {
		return v, nil, false
	}
	v, merged, held := proseSpread(v, spans, dropped)
	if held {
		return v, nil, false
	}
	return v, merged, true
}

// proseSpread grows v over every pass span it overlaps and every credential span it touches; held is
// true when one non-credential span holds v whole.
func proseSpread(v proseSpan, spans []piiSpan, dropped []bool) (proseSpan, []int, bool) {
	var merged []int
	held := false
	for grown := true; grown && !held; {
		grown = false
		for i, s := range spans {
			if dropped[i] || slices.Contains(merged, i) || s.end <= v.start || v.end <= s.start {
				continue
			}
			if s.class != classCredential && s.start <= v.start && v.end <= s.end {
				held = true
				break
			}
			merged = append(merged, i)
			if s.start < v.start || s.end > v.end {
				v.start, v.end, grown = min(v.start, s.start), max(v.end, s.end), true
			}
		}
	}
	for i, s := range spans {
		touches := s.end == v.wstart || s.end == v.start || v.wend == s.start || v.end == s.start
		if !held && !dropped[i] && s.class == classCredential && touches && !slices.Contains(merged, i) {
			merged = append(merged, i)
			v.start, v.end = min(v.start, v.wstart, s.start), max(v.end, v.wend, s.end)
		}
	}
	return v, merged, held
}

// emit writes the kept spans of one call left to right; ordinals follow the order the passes gave them.
// A chosen value is one credential however many logging markers it covers.
func (f *Filter) emit(
	logged string, spans []piiSpan, dropped []bool, chosen []proseSpan, cutAllowed bool,
) string {
	type placement struct {
		start, end int
		text       string
	}
	var places []placement
	for i, s := range spans {
		if dropped[i] || s.class == classKeep {
			continue
		}
		text := credentialMarker
		switch s.class {
		case classCredential:
			f.counts.Credentials++
		case classEmail:
			f.counts.Emails++
			text = "[email-" + strconv.Itoa(ordinal(f.emails, s.key)) + "]"
		case classPhone:
			f.counts.Phones++
			text = "[phone-" + strconv.Itoa(ordinal(f.phones, s.key)) + "]"
		case classMention:
			f.counts.Mentions++
			text = "[user-" + strconv.Itoa(ordinal(f.mentions, s.key)) + "]"
		}
		places = append(places, placement{s.start, s.end, text})
	}
	for _, v := range chosen {
		markers := 0
		if cutAllowed {
			markers = strings.Count(logged[v.start:v.end], credentialMarker)
			f.counts.Credentials -= markers
		}
		if v.counted || markers > 0 {
			f.counts.Credentials++
		}
		places = append(places, placement{v.start, v.end, credentialMarker})
	}
	slices.SortStableFunc(places, func(a, b placement) int {
		if a.start != b.start {
			return a.start - b.start
		}
		return b.end - a.end
	})
	var out strings.Builder
	pos := 0
	for _, p := range places {
		if p.start < pos {
			continue
		}
		out.WriteString(logged[pos:p.start])
		out.WriteString(p.text)
		pos = p.end
	}
	out.WriteString(logged[pos:])
	return out.String()
}

type spanClass int

const (
	classCredential spanClass = iota
	classEmail
	classPhone
	classMention
	classKeep
)

// piiSpan is one decision of a pass in logged-text offsets; key is what its ordinal is keyed by.
type piiSpan struct {
	start, end int
	class      spanClass
	key        string
}

type rewriteEdit struct {
	start, end int
	text       string
	class      spanClass
	key        string
}

// rewriting is the text the passes rewrite, with the logged-text span each byte came from.
type rewriting struct {
	text   string
	starts []int
	ends   []int
}

func newRewriting(text string) *rewriting {
	return &rewriting{text: text}
}

func (r *rewriting) span(start, end int) [2]int {
	if r.starts == nil {
		return [2]int{start, end}
	}
	return [2]int{r.starts[start], r.ends[end-1]}
}

func (r *rewriting) keep(start, end int) piiSpan {
	s := r.span(start, end)
	return piiSpan{s[0], s[1], classKeep, ""}
}

// apply writes edits (in order, not overlapping) and returns their spans.
func (r *rewriting) apply(edits []rewriteEdit) []piiSpan {
	if len(edits) == 0 {
		return nil
	}
	if r.starts == nil {
		r.starts, r.ends = make([]int, len(r.text)), make([]int, len(r.text))
		for i := range r.starts {
			r.starts[i], r.ends[i] = i, i+1
		}
	}
	var b strings.Builder
	starts := make([]int, 0, len(r.starts))
	ends := make([]int, 0, len(r.ends))
	spans := make([]piiSpan, 0, len(edits))
	last := 0
	for _, e := range edits {
		s := r.span(e.start, e.end)
		b.WriteString(r.text[last:e.start])
		starts = append(starts, r.starts[last:e.start]...)
		ends = append(ends, r.ends[last:e.start]...)
		b.WriteString(e.text)
		for range len(e.text) {
			starts = append(starts, s[0])
			ends = append(ends, s[1])
		}
		spans = append(spans, piiSpan{s[0], s[1], e.class, e.key})
		last = e.end
	}
	b.WriteString(r.text[last:])
	r.text = b.String()
	r.starts = append(starts, r.starts[last:]...)
	r.ends = append(ends, r.ends[last:]...)
	return spans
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

// proseCutShort: a value too short only once its trailing sentence marks are cut keeps them.
// Named limit: such a value is then redacted with its mark ("the password is abc1234." -> "the password is [REDACTED]").
func proseCutShort(core string) bool {
	if len(core) >= proseValueMinBytes || strings.IndexFunc(core, unicode.IsDigit) < 0 {
		return false
	}
	for _, exempt := range proseExemptions {
		if exempt.MatchString(core) {
			return false
		}
	}
	return true
}

// proseCore: a closer of an opener before the value ends it; marks inside a pair stay value bytes.
// It returns the peeled value and its bounds before the peel; keepMarks keeps trailing sentence marks;
// cut says which openers the value opened a closer may cross.
func proseCore(text string, start, end int, keepMarks bool, cut proseCut) (int, int, int, int) {
	lineStart := strings.LastIndexByte(text[:start], '\n') + 1
	dirStop, togStop := start, start
	switch cut {
	case proseCutMain:
		togStop = end
	case proseCutCross:
		dirStop, togStop = end, end
	}
	// The last close of each toggle kind, once per call: the stop test must not rescan the word.
	last := make([]int, len(proseMarks))
	for k, m := range proseMarks {
		last[k] = -1
		if m.toggle {
			if n := strings.LastIndex(text[lineStart:end], m.close); n >= 0 {
				last[k] = lineStart + n
			}
		}
	}
	var stack []proseOpener
	var pairs []prosePair
	for i := lineStart; i < end; {
		kind, size, closing := proseMarkAt(text, i, end)
		if kind < 0 {
			_, w := utf8.DecodeRuneInString(text[i:end])
			i += w
			continue
		}
		at, stopped := proseMatchingOpener(stack, kind, size, closing, dirStop, togStop, i+size, last)
		if at >= 0 {
			pairs = append(pairs, prosePair{stack[at].start, stack[at].end, i, i + size})
			stack = stack[:at]
		} else if !closing && !stopped {
			stack = append(stack, proseOpener{kind, i, i + size})
		}
		i += size
	}
	openInValue := false
	for _, o := range stack {
		openInValue = openInValue || o.start >= start
	}
	if !openInValue && !keepMarks {
		end = start + len(strings.TrimRight(text[start:end], proseSentenceEnd))
	}
	for _, p := range pairs {
		if p.open < start && p.close >= start && p.close < end {
			end = p.close
			break
		}
	}
	wStart, wEnd := start, end
	for peeled := true; peeled; {
		peeled = false
		for _, p := range pairs {
			if p.open == start && p.closeEnd == end && p.openEnd < p.close {
				start, end, peeled = p.openEnd, p.close, true
				break
			}
		}
	}
	return start, end, wStart, wEnd
}

// proseMatchingOpener: a closer never reaches past an open quote or a directional opener at or after
// dirStop; a toggle pairs with its own run. A closer that meets a toggle opener at or after togStop
// whose own closer follows (last[kind] >= next) is stopped: it is a value byte, not an opener.
func proseMatchingOpener(
	stack []proseOpener, kind, size int, closing bool, dirStop, togStop, next int, last []int,
) (int, bool) {
	toggle := proseMarks[kind].toggle
	if !closing && !toggle {
		return -1, false
	}
	for k := len(stack) - 1; k >= 0; k-- {
		o := stack[k]
		if o.kind == kind && (!toggle || o.end-o.start == size) {
			return k, false
		}
		other := proseMarks[o.kind].toggle
		if other && o.start >= togStop && last[o.kind] >= next {
			return -1, true
		}
		if (!toggle && other) || (!other && o.start >= dirStop) {
			return -1, false
		}
	}
	return -1, false
}

// proseMarkAt: a run of one toggle char is one mark ("**"); an apostrophe (' or ’) inside a word is no mark.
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
			if m.close == "’" && letterBefore(text, i) && i+len(m.close) < end && letterAt(text, i+len(m.close)) {
				return -1, 0, false
			}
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

// proseValueChosen: a marker with more bytes is a credential platform/logging cut short and counted;
// only when the input held no marker, so placeholders of an earlier call stay opaque.
func proseValueChosen(value string, cutAllowed bool) (counted, ok bool) {
	if value == "" || value == credentialMarker || proseOtherPlaceholder.MatchString(value) {
		return false, false
	}
	if strings.Contains(value, credentialMarker) {
		return false, cutAllowed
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

func intersectsAny(v proseSpan, spans [][2]int) bool {
	for _, s := range spans {
		if v.start < s[1] && s[0] < v.end {
			return true
		}
	}
	return false
}
