package promptpii

import (
	"regexp"
	"strings"
	"unicode"
)

const proseMaxFillers = 5

const proseValueMinBytes = 8

const proseLongestCredentialWord = len("private_keys")

const proseOpenMarks = "\"'`“‘«(<*"

const proseCloseMarks = "\"'`”’»)>*"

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
	regexp.MustCompile(`^[vV]?\d+(?:\.\d+)+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$`),
	regexp.MustCompile(`^[+-]?\d{1,3}(?:,\d{3})+(?:\.\d+)?$`),
	regexp.MustCompile(`^(?:[A-Za-z][A-Za-z0-9+.-]*://|www\.)\S+$`),
	regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]*-\d+$`),
	regexp.MustCompile(`^[\w.-]+/[\w.-]+#\d+$`),
	regexp.MustCompile(`^(?:/|~/|\.\.?/|[A-Za-z]:\\)[\w./\\-]*$`),
	regexp.MustCompile(`^(?:[\w.-]+/)*[\w.-]+\.(?i:go|mod|sum|py|pyi|ipynb|js|mjs|cjs|ts|tsx|jsx|vue|svelte|java|kt|rb|rs|c|h|cc|cpp|hpp|cs|swift|php|sh|bash|zsh|ps1|sql|graphql|gql|md|txt|rst|json|jsonl|yaml|yml|toml|ini|cfg|conf|xml|html|htm|css|scss|csv|tsv|log|lock|proto|tf|tfvars|tpl|tmpl|mk|png|jpg|jpeg|gif|svg|pdf|zip|tar|gz|tgz|whl|jar|wasm|bin|exe|dll|so|dylib|patch|diff|bak|tmp|out)$`),
	regexp.MustCompile(`^(?:[\w.-]+/)+$`),
	regexp.MustCompile(`^[A-Za-z][A-Za-z_-]*(?:\.[A-Za-z_-]+)*\.v\d+$`),
	regexp.MustCompile(`^[A-Za-z][A-Za-z0-9]*[_.][\w.]*=\S`),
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
		coreStart := end - len(strings.TrimLeft(text[start:end], proseOpenMarks))
		coreEnd := coreStart + len(strings.TrimRight(text[coreStart:end], proseCloseMarks+proseSentenceEnd))
		if coreEnd <= coreStart || !proseValueShaped(text[coreStart:coreEnd]) {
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

func isProseFiller(word string) bool {
	lower := strings.ToLower(word)
	if proseFillerWords[lower] {
		return true
	}
	return len(lower) > 1 && strings.HasSuffix(lower, ":") && proseFillerWords[lower[:len(lower)-1]]
}

// proseValueStart needs a filler: a bare "secret x" is left to platform/logging, which keeps JSON keys out.
func proseValueStart(text string, words []proseWord, j int) int {
	for fillers := 0; j < len(words); j++ {
		word := text[words[j].start:words[j].end]
		if fillers < proseMaxFillers && isProseFiller(word) && (fillers > 0 || !proseLinkWords[strings.ToLower(word)]) {
			fillers++
			continue
		}
		if c := strings.IndexByte(word, ':'); c > 0 && c < len(word)-1 && proseFillerWords[strings.ToLower(word[:c])] {
			return words[j].start + c + 1
		}
		if fillers == 0 {
			return -1
		}
		return words[j].start
	}
	return -1
}

func proseValueShaped(value string) bool {
	rest := placeholderPattern.ReplaceAllString(value, "")
	if len(rest) < proseValueMinBytes || strings.IndexFunc(rest, unicode.IsDigit) < 0 {
		return false
	}
	for _, exempt := range proseExemptions {
		if exempt.MatchString(value) {
			return false
		}
	}
	return true
}
