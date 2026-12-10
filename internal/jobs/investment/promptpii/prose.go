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

const proseOpenMarks = "\"'`“‘«(<*"

var proseWrapperPairs = [][2]string{{"\"", "\""}, {"'", "'"}, {"`", "`"}, {"(", ")"}, {"<", ">"}, {"*", "*"}, {"“", "”"}, {"‘", "’"}, {"«", "»"}}

const proseSentenceEnd = ".,;:!?"

// A credential word keeps its trailing ")": "(rotate a CI secret) — x" ends the clause.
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

// Placeholders do not count toward the value bar, so a second pass changes nothing.
var placeholderPattern = regexp.MustCompile(`\[(?:REDACTED|email-\d+|phone-\d+|user-\d+)\]`)

// A value that is wholly one of these forms follows credential words in ordinary text.
var proseExemptions = []*regexp.Regexp{
	regexp.MustCompile(`^\d{4}[-/.]\d{1,2}[-/.]\d{1,2}(?:[T_]\d{1,2}:\d{2}(?::\d{2}(?:[.,]\d+)?)?(?:Z|[+-]\d{2}(?::?\d{2})?)?)?$`),
	regexp.MustCompile(`^\d{1,2}[-/.]\d{1,2}[-/.]\d{2,4}$`),
	regexp.MustCompile(`^\d{1,2}:\d{2}(?::\d{2}(?:[.,]\d+)?)?(?:Z|[+-]\d{2}(?::?\d{2})?)?$`),
	regexp.MustCompile(`^[vV]?\d+(?:\.\d+)+(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$`),
	regexp.MustCompile(`^[+-]?\d{1,3}(?:,\d{3})+(?:\.\d+)?$`),
	regexp.MustCompile(`^(?:[A-Za-z][A-Za-z0-9+.-]*://|www\.)[A-Za-z0-9.-]+(?::\d+)?(?:[/?#][A-Za-z0-9._~:/?#@!$&()*+=%\[\]-]*)?$`),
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

type proseWord struct{ start, end int }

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
	words := proseWords(text)
	var out strings.Builder
	written, count := 0, 0
	for i := 0; i < len(words); i++ {
		if !isProseCredentialWord(text, words, i) {
			continue
		}
		start := proseValueStart(text, words, i+1)
		if start < 0 {
			continue
		}
		end := len(text)
		if n := strings.IndexFunc(text[start:], unicode.IsSpace); n >= 0 {
			end = start + n
		}
		coreStart, coreEnd := proseCore(text, start, end)
		if coreEnd <= coreStart || !proseValueShaped(text[coreStart:coreEnd]) || ownedByAnotherClass(text[coreStart:coreEnd]) {
			continue
		}
		out.WriteString(text[written:coreStart])
		out.WriteString(credentialMarker)
		written = coreEnd
		count++
		for i+1 < len(words) && words[i+1].start < end {
			i++
		}
	}
	if count == 0 {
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

// isProseGap: zero-width chars split words too, or a filler glued to its value by one would hide it.
func isProseGap(r rune) bool {
	return unicode.IsSpace(r) || r == '\u200b' || r == '\u200c' || r == '\u200d' || r == '\u2060' || r == '\ufeff'
}

func proseWords(text string) []proseWord {
	var words []proseWord
	start := -1
	for i, r := range text {
		if isProseGap(r) {
			if start >= 0 {
				words = append(words, proseWord{start, i})
				start = -1
			}
		} else if start < 0 {
			start = i
		}
	}
	if start >= 0 {
		words = append(words, proseWord{start, len(text)})
	}
	return words
}

func trimProseWord(word string) string {
	return strings.TrimRight(strings.TrimLeft(word, proseOpenMarks), proseWordCloseMarks)
}

func isProseCredentialWord(text string, words []proseWord, i int) bool {
	word := trimProseWord(text[words[i].start:words[i].end])
	lower := strings.ToLower(word)
	if proseCredentialWords[lower] {
		return true
	}
	if lower == "key" || lower == "keys" {
		return i > 0 && proseKeyQualifiers[strings.ToLower(trimProseWord(text[words[i-1].start:words[i-1].end]))]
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
func proseValueStart(text string, words []proseWord, j int) int {
	for fillers := 0; j < len(words); j++ {
		word := text[words[j].start:words[j].end]
		head, tail, glued := strings.Cut(word, ":")
		head = strings.ToLower(head)
		if fillers >= proseMaxFillers || !proseFillerWords[head] || (fillers == 0 && proseLinkWords[head]) {
			if fillers == 0 {
				return -1
			}
			return proseWordStart(text, words, j)
		}
		fillers++
		if glued && tail != "" {
			return words[j].end - len(tail)
		}
	}
	return -1
}

// proseWordStart keeps a zero-width rune that follows a real space inside the value.
func proseWordStart(text string, words []proseWord, j int) int {
	gap := text[words[j-1].end:words[j].start]
	if n := strings.LastIndexFunc(gap, unicode.IsSpace); n >= 0 {
		_, size := utf8.DecodeRuneInString(gap[n:])
		return words[j-1].end + n + size
	}
	return words[j].start
}

// proseCore peels exterior marks, then paired wrappers; bytes inside a wrapper stay value bytes.
func proseCore(text string, start, end int) (int, int) {
	line := text[strings.LastIndexByte(text[:start], '\n')+1 : start]
	for {
		end = start + len(strings.TrimRight(text[start:end], proseSentenceEnd))
		run := proseExteriorCloser(line, text[start:end])
		if run == 0 {
			break
		}
		end -= run
	}
	for peeled := true; peeled; {
		peeled = false
		for _, pair := range proseWrapperPairs {
			value := text[start:end]
			if len(value) > len(pair[0])+len(pair[1]) && strings.HasPrefix(value, pair[0]) && strings.HasSuffix(value, pair[1]) {
				start, end, peeled = start+len(pair[0]), end-len(pair[1]), true
				break
			}
		}
	}
	return start, end
}

// proseExteriorCloser returns the length of a trailing closing mark whose opener is open earlier on the line.
func proseExteriorCloser(line, value string) int {
	for _, pair := range proseWrapperPairs {
		if !strings.HasSuffix(value, pair[1]) {
			continue
		}
		if pair[0] != pair[1] {
			if strings.Count(line, pair[0]) > strings.Count(line, pair[1]) && len(value) > len(pair[1]) {
				return len(pair[1])
			}
			continue
		}
		run := len(value) - len(strings.TrimRight(value, pair[1]))
		if run < len(value) && strings.Count(line, value[len(value)-run:])%2 == 1 {
			return run
		}
	}
	return 0
}

// ownedByAnotherClass: a value that is wholly an address, a package pin, a mention or a phone number keeps that class.
func ownedByAnotherClass(value string) bool {
	for _, pattern := range []*regexp.Regexp{emailPattern, scopedPinPattern, jiraMentionPattern, mentionPattern} {
		if matchesWhole(pattern, value) {
			return true
		}
	}
	for _, pattern := range phonePatterns {
		if matchesWhole(pattern, value) && countDigits(value) >= 8 && countDigits(value) <= 15 {
			return true
		}
	}
	if strings.Contains(value, "@") && isPackagePin(value) {
		return true
	}
	return len(value) == plainPhoneDigits && countDigits(value) == plainPhoneDigits
}

func matchesWhole(pattern *regexp.Regexp, value string) bool {
	loc := pattern.FindStringIndex(value)
	return loc != nil && loc[0] == 0 && loc[1] == len(value)
}

func proseValueShaped(value string) bool {
	rest := placeholderPattern.ReplaceAllString(value, "")
	if len(rest) < proseValueMinBytes || strings.IndexFunc(rest, unicode.IsDigit) < 0 {
		return false
	}
	// A later pass can put a placeholder inside an exempt value; "x" keeps its form for the next pass.
	shape := placeholderPattern.ReplaceAllString(value, "x")
	for _, exempt := range proseExemptions {
		if exempt.MatchString(shape) {
			return false
		}
	}
	return true
}
