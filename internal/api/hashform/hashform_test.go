package hashform

import (
	"encoding/json"
	"math"
	"math/big"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
)

// sample is one synthetic value that walks every spelling rule a v1 form
// fixes: key order, big integers, float repr edges, non-ASCII, astral
// runes, HTML-sensitive bytes, U+2028, and named and numbered escapes.
func sample() *pyjson.Object {
	big1, _ := new(big.Int).SetString("123456789012345678901234567890", 10)
	inner := pyjson.NewObject()
	inner.Set("zeta", pyjson.IntOf(-7))
	inner.Set("alpha", []pyjson.Value{pyjson.Float(1.0), pyjson.Float(0.1), pyjson.Float(1e-05), pyjson.Float(1.5e-07), pyjson.Float(1e+16), pyjson.Float(math.Copysign(0, -1))})
	root := pyjson.NewObject()
	root.Set("text", "caf\u00e9 \U0001F600 <a&b> \u2028 \b\f\x01 \"q\" \\")
	root.Set("big", pyjson.Int{Int: big1})
	root.Set("inner", inner)
	root.Set("flag", true)
	root.Set("none", nil)
	root.Set("list", []string{"b", "a"})
	return root
}

func TestCanonicalV1PinnedBytes(t *testing.T) {
	got, err := CanonicalV1(sample())
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"big":123456789012345678901234567890,"flag":true,"inner":{"alpha":[1.0,0.1,1e-05,1.5e-07,1e+16,-0.0],"zeta":-7},"list":["b","a"],"none":null,"text":"caf\u00e9 \ud83d\ude00 <a&b> \u2028 \b\f\u0001 \"q\" \\"}`
	if string(got) != want {
		t.Fatalf("CanonicalV1 bytes moved; a stored hash would change.\n got: %s\nwant: %s", got, want)
	}
}

// The schema ETag hashes a document decoded with encoding/json UseNumber,
// so CanonicalV1 also takes that shape.
func TestCanonicalV1PinnedBytesStdlibShape(t *testing.T) {
	value := map[string]any{"b": []any{json.Number("1"), json.Number("2.50"), "\u00e9"}, "a": map[string]any{"y": nil, "x": false}}
	got, err := CanonicalV1(value)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"a":{"x":false,"y":null},"b":[1,2.50,"\u00e9"]}`
	if string(got) != want {
		t.Fatalf("CanonicalV1 bytes moved; a stored hash would change.\n got: %s\nwant: %s", got, want)
	}
}

func TestCompactV1PinnedBytes(t *testing.T) {
	got, err := CompactV1(sample())
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"text":"caf` + "\u00e9 \U0001F600" + ` <a&b> ` + "\u2028" + ` \b\f\u0001 \"q\" \\","big":123456789012345678901234567890,"inner":{"zeta":-7,"alpha":[1.0,0.1,1e-05,1.5e-07,1e+16,-0.0]},"flag":true,"none":null,"list":["b","a"]}`
	if string(got) != want {
		t.Fatalf("CompactV1 bytes moved; a stored hash would change.\n got: %s\nwant: %s", got, want)
	}
	if _, err := CompactV1(pyjson.Float(math.NaN())); err == nil {
		t.Fatal("CompactV1 wrote NaN; v1 refuses it")
	}
}

func TestModelV1PinnedBytes(t *testing.T) {
	value := sample()
	value.Set("nan", pyjson.Float(math.NaN()))
	got, err := ModelV1(value)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"text":"caf` + "\u00e9 \U0001F600" + ` <a&b> ` + "\u2028" + ` \b\f\u0001 \"q\" \\","big":123456789012345678901234567890,"inner":{"zeta":-7,"alpha":[1.0,0.1,0.00001,1.5e-7,1e+16,-0.0]},"flag":true,"none":null,"list":["b","a"],"nan":null}`
	if string(got) != want {
		t.Fatalf("ModelV1 bytes moved; a signed license body would change.\n got: %s\nwant: %s", got, want)
	}
}
