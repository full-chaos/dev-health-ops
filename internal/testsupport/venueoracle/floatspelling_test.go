package venueoracle

import "testing"

func TestGoFloatSpellingRewritesOnlyFloatTokens(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{`{"a":1.0,"b":1e-7,"c":100.0,"d":12345678901234567890,"s":"1.0 \" 2.0"}`, `{"a":1,"b":1e-7,"c":100,"d":12345678901234567890,"s":"1.0 \" 2.0"}`},
		{`[1e+16,-0.5,2.50,1E2,0.0000001]`, `[10000000000000000,-0.5,2.5,100,1e-7]`},
		{`not json 1.0`, `not json 1.0`},
	} {
		if got := GoFloatSpelling(tc.in); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.in, got, tc.want)
		}
	}
}
