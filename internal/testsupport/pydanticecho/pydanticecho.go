// Package pydanticecho strips what the Go api deliberately does not send from
// a FastAPI/pydantic validation body: the "input" and "ctx" members of each
// error. FastAPI echoes the submitted value there, which can be a password or
// the whole request, so the Go api never writes them. A parity test compares
// the frozen or live Python body after Strip with the Go body after Strip.
package pydanticecho

import (
	"strconv"
	"strings"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/jsonraw"
)

// Strip removes input and ctx from every pydantic error (an object with "type"
// and "loc") anywhere in a JSON body. It cuts the members out of the raw bytes,
// so every other byte (escape forms, float spelling, spacing) stays what the
// writer wrote. A body that is not JSON, or has no such member, is returned
// unchanged.
func Strip(body string) string {
	if !strings.Contains(body, `"loc"`) {
		return body
	}
	value, err := pyjson.DecodeString(body)
	if err != nil {
		return body
	}
	paths := errorEchoPaths(value, nil, nil)
	if len(paths) == 0 {
		return body
	}
	out, err := jsonraw.RemoveMembers([]byte(body), paths)
	if err != nil {
		return body
	}
	return string(out)
}

// errorEchoPaths lists the path of each input and ctx member of every pydantic
// error under value.
func errorEchoPaths(value pyjson.Value, at []string, out [][]string) [][]string {
	switch typed := value.(type) {
	case *pyjson.Object:
		_, hasType := typed.Get("type")
		_, hasLoc := typed.Get("loc")
		for _, key := range typed.Keys() {
			if hasType && hasLoc && (key == "input" || key == "ctx") {
				out = append(out, append(append([]string{}, at...), key))
				continue
			}
			member, _ := typed.Get(key)
			out = errorEchoPaths(member, append(append([]string{}, at...), key), out)
		}
	case []pyjson.Value:
		for index, item := range typed {
			out = errorEchoPaths(item, append(append([]string{}, at...), strconv.Itoa(index)), out)
		}
	}
	return out
}

// GenericPython500 reports whether a Python 500 body is FastAPI's or
// Starlette's generic "Internal Server Error" answer, the one a validation
// error that cannot render its own echo ends in. Any other 500 body names a
// real fault and is never excused.
func GenericPython500(body string) bool {
	return strings.Contains(body, "Internal Server Error")
}
