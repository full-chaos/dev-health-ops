package venueoracle

import (
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

type jsonToken struct {
	kind       byte // w whitespace, p punctuation, s string, n number, l literal
	start, end int
}

var jsonNumberToken = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$`)

func scanJSONTokens(body []byte) ([]jsonToken, error) {
	var out []jsonToken
	for i := 0; i < len(body); {
		start, c := i, body[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			for i < len(body) && (body[i] == ' ' || body[i] == '\t' || body[i] == '\n' || body[i] == '\r') {
				i++
			}
			out = append(out, jsonToken{'w', start, i})
		case strings.IndexByte("{}[]:,", c) >= 0:
			i++
			out = append(out, jsonToken{'p', start, i})
		case c == '"':
			i++
			for i < len(body) && body[i] != '"' {
				if body[i] == '\\' {
					i++
				}
				i++
			}
			if i >= len(body) {
				return nil, fmt.Errorf("unterminated string at offset %d", start)
			}
			i++
			out = append(out, jsonToken{'s', start, i})
		case c == '-' || (c >= '0' && c <= '9'):
			for i < len(body) && strings.IndexByte("0123456789+-.eE", body[i]) >= 0 {
				i++
			}
			if !jsonNumberToken.Match(body[start:i]) {
				return nil, fmt.Errorf("bad number %q at offset %d", body[start:i], start)
			}
			out = append(out, jsonToken{'n', start, i})
		case c >= 'a' && c <= 'z':
			for i < len(body) && body[i] >= 'a' && body[i] <= 'z' {
				i++
			}
			if word := string(body[start:i]); word != "true" && word != "false" && word != "null" {
				return nil, fmt.Errorf("bad literal %q at offset %d", word, start)
			}
			out = append(out, jsonToken{'l', start, i})
		default:
			return nil, fmt.Errorf("unexpected byte %q at offset %d", c, start)
		}
	}
	return out, nil
}

// EqualJSONTokens compares two JSON bodies token by token over their raw
// bytes: structure, whitespace, key order, keys, string tokens (escape forms
// count) and literals are byte-exact, and so is an integer token (no fraction,
// no exponent). A number pair where either token has a fraction or an exponent
// compares by exact decimal value, never as a float64, so 0 equals 0.0 and
// 1e-05 equals 0.00001, but 9007199254740992 differs from 9007199254740993.0.
// A body that is not JSON is equal only byte for byte. The text names the first
// difference.
func EqualJSONTokens(a, b []byte) (bool, string) {
	if !json.Valid(a) || !json.Valid(b) {
		if string(a) == string(b) {
			return true, ""
		}
		return false, "not valid JSON, bytes differ"
	}
	left, errLeft := scanJSONTokens(a)
	right, errRight := scanJSONTokens(b)
	if errLeft != nil || errRight != nil {
		if string(a) == string(b) {
			return true, ""
		}
		return false, "not JSON, bytes differ"
	}
	for i := 0; i < len(left) || i < len(right); i++ {
		if i >= len(left) || i >= len(right) {
			return false, fmt.Sprintf("token %d: one body ends (%d and %d tokens)", i, len(left), len(right))
		}
		x, y := a[left[i].start:left[i].end], b[right[i].start:right[i].end]
		if left[i].kind == 'n' && right[i].kind == 'n' {
			if !sameNumber(string(x), string(y)) {
				return false, fmt.Sprintf("token %d (offsets %d and %d): number %s differs from %s", i, left[i].start, right[i].start, x, y)
			}
			continue
		}
		if string(x) != string(y) {
			return false, fmt.Sprintf("token %d (offsets %d and %d): %s differs from %s", i, left[i].start, right[i].start, clip(x), clip(y))
		}
	}
	return true, ""
}

func clip(token []byte) string {
	if len(token) > 60 {
		return string(token[:60]) + "..."
	}
	return string(token)
}

// maxDecimalDigits bounds the digits sameNumber reads; a longer number
// compares byte for byte.
const maxDecimalDigits = 10000

// decimal is sign * digits * 10^scale, with no leading or trailing zero in
// digits; zero has no digits.
type decimal struct {
	negative bool
	digits   string
	scale    int64
}

func parseDecimal(token string) (decimal, bool) {
	var d decimal
	if strings.HasPrefix(token, "-") {
		d.negative = true
		token = token[1:]
	}
	var exponent int64
	if at := strings.IndexAny(token, "eE"); at >= 0 {
		digits := strings.TrimLeft(token[at+1:], "+-")
		if len(digits) > 15 {
			return d, false
		}
		exponent, _ = strconv.ParseInt(token[at+1:], 10, 64)
		token = token[:at]
	}
	whole, fraction, _ := strings.Cut(token, ".")
	if len(whole)+len(fraction) > maxDecimalDigits {
		return d, false
	}
	digits := strings.TrimLeft(whole+fraction, "0")
	d.scale = exponent - int64(len(fraction))
	trimmed := strings.TrimRight(digits, "0")
	d.scale += int64(len(digits) - len(trimmed))
	d.digits = trimmed
	if d.digits == "" {
		d.negative, d.scale = false, 0
	}
	return d, true
}

func sameNumber(x, y string) bool {
	if !strings.ContainsAny(x, ".eE") && !strings.ContainsAny(y, ".eE") {
		return x == y
	}
	if x == y {
		return true
	}
	left, okLeft := parseDecimal(x)
	right, okRight := parseDecimal(y)
	return okLeft && okRight && left == right
}
