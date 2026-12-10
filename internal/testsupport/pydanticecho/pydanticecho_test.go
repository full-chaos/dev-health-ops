package pydanticecho

import "testing"

func TestStripRemovesInputAndCtxOnly(t *testing.T) {
	body := `{"detail":[{"type":"missing","loc":["body","x"],"msg":"Field required","input":{"a":1},"ctx":{"k":"v"}}]}`
	want := `{"detail":[{"type":"missing","loc":["body","x"],"msg":"Field required"}]}`
	if got := Strip(body); got != want {
		t.Fatalf("got %s want %s", got, want)
	}
}

func TestStripKeepsBodiesThatCarryNothingToRemove(t *testing.T) {
	for _, body := range []string{
		`{"input":1}`,
		`{"detail":[{"type":"missing","loc":["a"],"msg":"m"}]}`,
		`{"detail": [{"type": "missing", "loc": ["a"], "msg": "m"}]}`,
		`not json "loc"`,
	} {
		if got := Strip(body); got != body {
			t.Fatalf("changed %s to %s", body, got)
		}
	}
}

func TestStripKeepsTheSpacingItCameIn(t *testing.T) {
	body := `{"detail": [{"type": "missing", "loc": ["a"], "msg": "m", "input": null}]}`
	want := `{"detail": [{"type": "missing", "loc": ["a"], "msg": "m"}]}`
	if got := Strip(body); got != want {
		t.Fatalf("got %s want %s", got, want)
	}
}

func TestGenericPython500(t *testing.T) {
	for body, want := range map[string]bool{
		"Internal Server Error":               true,
		`{"detail":"Internal Server Error"}`:  true,
		`{"detail":"database exploded"}`:      false,
		`{"error":{"code":"internal_error"}}`: false,
	} {
		if GenericPython500(body) != want {
			t.Fatalf("%s: want %v", body, want)
		}
	}
}

func TestStripKeepsEveryOtherByte(t *testing.T) {
	body := `{"detail":[{"type":"missing","loc":["a"],"msg":"m\u0061","input":{"x":1.0},"score":2.50}],"n":1.0}`
	want := `{"detail":[{"type":"missing","loc":["a"],"msg":"m\u0061","score":2.50}],"n":1.0}`
	if got := Strip(body); got != want {
		t.Fatalf("got %s want %s", got, want)
	}
}

func TestStripCutsAnEchoNestedInsideACutInput(t *testing.T) {
	body := `{"detail":[{"type":"missing","loc":["a"],"msg":"m","input":{"type":"x","loc":["b"],"input":1,"ctx":{"k":1}},"ctx":{"type":"y","loc":["c"],"input":2}}]}`
	want := `{"detail":[{"type":"missing","loc":["a"],"msg":"m"}]}`
	if got := Strip(body); got != want {
		t.Fatalf("got %s want %s", got, want)
	}
}
