package jsonbody

import (
	"errors"
	"math"
	"math/big"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
)

func TestMarshalWritesObjectOrderAndGoFloats(t *testing.T) {
	huge, _ := new(big.Int).SetString("123456789012345678901234567890", 10)
	inner := pyjson.NewObject()
	inner.Set("zeta", pyjson.IntOf(-7))
	inner.Set("alpha", []pyjson.Value{pyjson.Float(1.0), pyjson.Float(0.1), pyjson.Float(1e-05), pyjson.Float(1.5e-07), pyjson.Float(1e+16), pyjson.Float(1e21), pyjson.Float(math.Copysign(0, -1)), pyjson.Float(math.NaN()), pyjson.Float(math.Inf(-1))})
	root := pyjson.NewObject()
	root.Set("text", "caf\u00e9 \U0001F600 <a&b> \u2028 \b\f\x01 \"q\" \\")
	root.Set("big", pyjson.Int{Int: huge})
	root.Set("inner", inner)
	root.Set("flag", true)
	root.Set("none", nil)
	root.Set("list", []string{"b", "a"})
	root.Set("raw", pyjson.Raw(`{"k":1}`))
	got, err := Marshal(root)
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"text":"caf` + "\u00e9 \U0001F600" + ` <a&b> ` + "\u2028" + ` \b\f\u0001 \"q\" \\","big":123456789012345678901234567890,"inner":{"zeta":-7,"alpha":[1,0.1,0.00001,1.5e-7,10000000000000000,1e+21,-0,null,null]},"flag":true,"none":null,"list":["b","a"],"raw":{"k":1}}`
	if string(got) != want {
		t.Fatalf("\n got: %s\nwant: %s", got, want)
	}
}

func TestMarshalRefusesALoneSurrogate(t *testing.T) {
	lone := pyjson.FromRunes([]rune{'a', 0xd800})
	if _, err := Marshal(lone); !errors.Is(err, pyjson.ErrUnicode) {
		t.Fatalf("err = %v, want pyjson.ErrUnicode", err)
	}
}
