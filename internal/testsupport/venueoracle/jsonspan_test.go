package venueoracle

import (
	"strings"
	"testing"
)

func TestRawSubtreeIsTheExactBytes(t *testing.T) {
	body := []byte(` { "a" : 1.0 , "b" : { "c" : [ 10, "x\u0061", { "d" : null } ] } , "e": "q" } `)
	for _, tc := range []struct {
		path []string
		want string
		ok   bool
	}{
		{[]string{"a"}, "1.0", true},
		{[]string{"b", "c", "1"}, `"x\u0061"`, true},
		{[]string{"b", "c", "2", "d"}, "null", true},
		{[]string{"b"}, `{ "c" : [ 10, "x\u0061", { "d" : null } ] }`, true},
		{[]string{}, strings.TrimSpace(string(body)), true},
		{[]string{"b", "c", "3"}, "", false},
		{[]string{"b", "c", "01"}, "", false},
		{[]string{"zz"}, "", false},
	} {
		got, ok := RawSubtree(body, tc.path)
		if ok != tc.ok || string(got) != tc.want {
			t.Errorf("%v: got %q %v, want %q %v", tc.path, got, ok, tc.want, tc.ok)
		}
	}
	if _, ok := RawSubtree([]byte(`{"a":1,}`), []string{"a"}); ok {
		t.Error("an invalid body gave a subtree")
	}
}

func TestRawSubtreeAndTokensRejectWhatDecodeAndRemarshalAccepted(t *testing.T) {
	pick := func(body string) []byte {
		sub, ok := RawSubtree([]byte(body), []string{"v"})
		if !ok {
			t.Fatalf("no v in %s", body)
		}
		return sub
	}
	if same, _ := EqualJSONTokens(pick(`{"v":{"c":"\u0061"}}`), pick(`{"v":{"c":"a"}}`)); same {
		t.Error("a backslash-u escape of a plain char was accepted")
	}
	x := []byte(`{"a":1,"b":{"x":1},"c":2}`)
	y := []byte(`{"c":2,"b":{"x":1},"a":1}`)
	if same, _ := EqualJSONTokens(x, y); same {
		t.Error("moved top-level members were accepted")
	}
	if same, why := EqualJSONTokens(pick(`{"v":{"c":0}}`), pick(`{"v":{"c":0.0}}`)); !same {
		t.Errorf("float spelling was rejected: %s", why)
	}
	if same, why := EqualJSONTokens(pick(`{"v":{"c":"a"}}`), pick(`{"v":{"c":"a"}}`)); !same {
		t.Errorf("the same bytes were rejected: %s", why)
	}
}

func TestRemoveMembers(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		paths      [][]string
		want       string
	}{
		{"first", `{"a":1,"b":2,"c":3}`, [][]string{{"a"}}, `{"b":2,"c":3}`},
		{"middle", `{"a":1,"b":2,"c":3}`, [][]string{{"b"}}, `{"a":1,"c":3}`},
		{"last", `{"a":1,"b":2,"c":3}`, [][]string{{"c"}}, `{"a":1,"b":2}`},
		{"only", `{"a":1}`, [][]string{{"a"}}, `{}`},
		{"two last", `{"a":1,"b":2,"c":3}`, [][]string{{"b"}, {"c"}}, `{"a":1}`},
		{"two first", `{"a":1,"b":2,"c":3}`, [][]string{{"a"}, {"b"}}, `{"c":3}`},
		{"all", `{"a":1,"b":2}`, [][]string{{"a"}, {"b"}}, `{}`},
		{"nested", `{"a":{"x":1,"y":[1,{"x":2}]},"b":2}`, [][]string{{"a", "x"}}, `{"a":{"y":[1,{"x":2}]},"b":2}`},
		{"in an array element", `{"a":[{"x":1,"y":2}]}`, [][]string{{"a", "0", "x"}}, `{"a":[{"y":2}]}`},
		{"arrays untouched", `{"a":[1,2,3],"b":[4]}`, [][]string{{"b"}}, `{"a":[1,2,3]}`},
		{"array element path ignored", `{"a":[1,2,3]}`, [][]string{{"a", "1"}}, `{"a":[1,2,3]}`},
		{"spacing kept", `{ "a" : 1 ,  "b" : [ 1 , 2 ] ,  "c" : 3 }`, [][]string{{"b"}}, `{ "a" : 1 ,  "c" : 3 }`},
		{"spacing kept, last", `{ "a" : 1 ,  "b" : 2 }`, [][]string{{"b"}}, `{ "a" : 1 }`},
		{"parent and child", `{"a":{"x":1},"b":2}`, [][]string{{"a"}, {"a", "x"}}, `{"b":2}`},
		{"escaped name", `{"\u0061":1,"b":2}`, [][]string{{"a"}}, `{"b":2}`},
		{"missing path", `{"a":1}`, [][]string{{"z"}, {"a", "q"}}, `{"a":1}`},
	} {
		got, err := RemoveMembers([]byte(tc.body), tc.paths)
		if err != nil || string(got) != tc.want {
			t.Errorf("%s: got %q (%v), want %q", tc.name, got, err, tc.want)
		}
	}
	if _, err := RemoveMembers([]byte(`{"a":`), [][]string{{"a"}}); err == nil {
		t.Error("an invalid body was cut")
	}
}
