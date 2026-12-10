package venueoracle

import (
	"encoding/json"
	"math"
	"regexp"
	"strconv"
	"strings"
)

var jsonFloatToken = regexp.MustCompile(`^-?[0-9]+(\.[0-9]+)?([eE][+-]?[0-9]+)?`)

// GoFloatSpelling rewrites every JSON number written as a float (a fraction
// or an exponent) in body to encoding/json's spelling, so a Python answer and
// a Go answer compare by value and key order, not by float spelling. Integer
// tokens and string contents stay as they are. A body that is not valid JSON
// is returned as it is.
func GoFloatSpelling(body string) string {
	if !json.Valid([]byte(body)) {
		return body
	}
	var out strings.Builder
	for i := 0; i < len(body); {
		c := body[i]
		if c == '"' {
			j := i + 1
			for body[j] != '"' {
				if body[j] == '\\' {
					j++
				}
				j++
			}
			out.WriteString(body[i : j+1])
			i = j + 1
			continue
		}
		if c == '-' || (c >= '0' && c <= '9') {
			token := jsonFloatToken.FindString(body[i:])
			if strings.ContainsAny(token, ".eE") {
				if f, err := strconv.ParseFloat(token, 64); err == nil && !math.IsInf(f, 0) {
					out.WriteString(goFloat(f))
				} else {
					out.WriteString(token)
				}
			} else {
				out.WriteString(token)
			}
			i += len(token)
			continue
		}
		out.WriteByte(c)
		i++
	}
	return out.String()
}

func goFloat(value float64) string {
	format := byte('f')
	if abs := math.Abs(value); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	text := strconv.AppendFloat(nil, value, format, -1, 64)
	if format == 'e' {
		if n := len(text); n >= 4 && text[n-4] == 'e' && text[n-3] == '-' && text[n-2] == '0' {
			text[n-2] = text[n-1]
			text = text[:n-1]
		}
	}
	return string(text)
}
