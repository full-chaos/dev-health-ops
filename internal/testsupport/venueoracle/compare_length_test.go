package venueoracle

import (
	"strconv"
	"testing"
)

func TestCompareChecksTheLengthsOfValueEqualBodies(t *testing.T) {
	python := `{"total":0.0}`
	goBody := `{"total":0}`
	reply := func(body string, length string) Response {
		headers := map[string]string{"content-type": "application/json"}
		if length != "" {
			headers["content-length"] = length
		}
		return Response{Status: 200, Headers: headers, Body: body}
	}
	for _, tc := range []struct {
		name       string
		py, goResp Response
		want       bool
	}{
		{"each length is its own body's", reply(python, strconv.Itoa(len(python))), reply(goBody, strconv.Itoa(len(goBody))), true},
		{"Go has no length", reply(python, strconv.Itoa(len(python))), reply(goBody, ""), false},
		{"Python has no length", reply(python, ""), reply(goBody, strconv.Itoa(len(goBody))), false},
		{"neither has a length", reply(python, ""), reply(goBody, ""), true},
		{"a length is not its body's", reply(python, strconv.Itoa(len(python))), reply(goBody, strconv.Itoa(len(python))), false},
		{"a length is not a number", reply(python, "x"), reply(goBody, strconv.Itoa(len(goBody))), false},
	} {
		got, _, _, _ := Compare(Request{}, tc.py, tc.goResp, DiffOptions{})
		if got != tc.want {
			t.Errorf("%s: Compare = %v, want %v", tc.name, got, tc.want)
		}
	}
}
