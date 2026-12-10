package jsonraw

import "testing"

func TestLiteralTransportEscapes(t *testing.T) {
	for _, tc := range []struct{ name, in, want string }{
		{"lower hex", `{"t":"a \u0026 b \u003c c \u003e d"}`, `{"t":"a & b < c > d"}`},
		{"upper hex", `{"t":"\u003C\u003E"}`, `{"t":"<>"}`},
		{"in an array of strings", `["x\u0026y",1.0]`, `["x&y",1.0]`},
		{"another escape stays", `{"t":"\u0061 \u0026"}`, `{"t":"\u0061 &"}`},
		{"an escaped backslash before u0026 stays", `{"t":"\\u0026"}`, `{"t":"\\u0026"}`},
		{"a key stays exact", `{"k\u0026":"v\u0026"}`, `{"k\u0026":"v&"}`},
		{"not JSON is unchanged", "x \u0026", "x \u0026"},
	} {
		if got := string(LiteralTransportEscapes([]byte(tc.in))); got != tc.want {
			t.Errorf("%s: got %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestTransportEscapesDoNotRelaxAnythingElse(t *testing.T) {
	literal := []byte(`{"t":"a&b"}`)
	if same, _ := EqualJSONTokens([]byte(`{"t":"a\u0026b"}`), literal); same {
		t.Error("a REST or Go body that escapes & was accepted without the transport rewrite")
	}
	if same, _ := EqualJSONTokens(LiteralTransportEscapes([]byte(`{"t":"a\u0061"}`)), []byte(`{"t":"aa"}`)); same {
		t.Error("a u0061 escape was accepted as the plain letter")
	}
	if same, why := EqualJSONTokens(LiteralTransportEscapes([]byte(`{"t":"a\u0026b \u003C"}`)), []byte(`{"t":"a&b <"}`)); !same {
		t.Errorf("the transport escapes were not accepted: %s", why)
	}
	if same, _ := EqualJSONTokens(LiteralTransportEscapes([]byte(`{"k\u0026":1}`)), []byte(`{"k&":1}`)); same {
		t.Error("an escaped & in a key was accepted")
	}
}

func TestTransportEscapesMakeBothGraphQLEdgeBodiesAgree(t *testing.T) {
	goBody := LiteralTransportEscapes([]byte(`{"subtitle":"Coverage \u0026 freshness"}`))
	pythonBody := LiteralTransportEscapes([]byte(`{"subtitle":"Coverage & freshness"}`))
	if same, why := EqualJSONTokens(goBody, pythonBody); !same {
		t.Errorf("the two GraphQL-edge bodies differ after the rewrite: %s", why)
	}
}
