package venueoracle

import "testing"

func TestEqualJSONTokens(t *testing.T) {
	escaped := `{"v":"s\u003c\u0026\u003e\u00e91"}`
	for _, tc := range []struct {
		name, a, b string
		want       bool
	}{
		{"zero and float zero", `{"a":0}`, `{"a":0.0}`, true},
		{"float spellings", `[0.00001]`, `[1e-05]`, true},
		{"exponent forms", `[1E+2,-0.0]`, `[100.0,0]`, true},
		{"identical", `{"a":[1,"x",null,true]}`, `{"a":[1,"x",null,true]}`, true},
		{"raw and escaped string", `{"v":"s<&>é1"}`, escaped, false},
		{"big integer and its float form", `[123456789012345680001]`, `[1.2345678901234568e+20]`, false},
		{"integer above 2^53 and a float", `[9007199254740992]`, `[9007199254740993.0]`, false},
		{"integers differ", `[9007199254740992]`, `[9007199254740993]`, false},
		{"key order", `{"a":1,"b":2}`, `{"b":2,"a":1}`, false},
		{"string differs", `{"a":"x"}`, `{"a":"y"}`, false},
		{"null and zero", `[null]`, `[0]`, false},
		{"string zero and number zero", `["0"]`, `[0]`, false},
		{"whitespace counts", `{"a": 1}`, `{"a":1}`, false},
		{"one side longer", `[1,2]`, `[1]`, false},
		{"not JSON, equal bytes", "plain 1.0", "plain 1.0", true},
		{"not JSON, other bytes", "plain 1.0", "plain 1", false},
		{"huge exponent compares as text", `[1e999999]`, `[1e999998]`, false},
	} {
		got, why := EqualJSONTokens([]byte(tc.a), []byte(tc.b))
		if got != tc.want {
			t.Errorf("%s: %s vs %s = %v (%s), want %v", tc.name, tc.a, tc.b, got, why, tc.want)
		}
		if !got && why == "" {
			t.Errorf("%s: a difference names no token", tc.name)
		}
	}
}
