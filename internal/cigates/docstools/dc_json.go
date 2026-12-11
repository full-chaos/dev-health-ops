package docstools

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"strconv"
	"strings"
	"unicode/utf8"
)

// The one JSON reader of the docs checks (search index, search queries, documentation inventory), built on
// encoding/json: a repeated object key keeps its first position and its last value, an integer has no size limit
// (a literal of more than 4300 digits is refused), and nesting deeper than dcJSONMaxDepth is refused. NaN, Infinity
// and -Infinity are not JSON and are refused; a lone surrogate escape reads as U+FFFD.

const dcJSONMaxDepth = 500

type dcJKind int

const (
	dcJNull dcJKind = iota
	dcJBool
	dcJInt
	dcJFloat
	dcJString
	dcJArray
	dcJObject
)

type dcJMember struct {
	key string
	val *dcJValue
}

type dcJValue struct {
	kind    dcJKind
	b       bool
	i       *big.Int
	f       float64
	s       string
	arr     []*dcJValue
	members []dcJMember
}

// get is dict.get on an object: the last value of the key.
func (v *dcJValue) get(key string) (*dcJValue, bool) {
	for _, m := range v.members {
		if m.key == key {
			return m.val, true
		}
	}
	return nil, false
}

// truthy is Python truthiness of the value.
func (v *dcJValue) truthy() bool {
	switch v.kind {
	case dcJNull:
		return false
	case dcJBool:
		return v.b
	case dcJInt:
		return v.i.Sign() != 0
	case dcJFloat:
		return v.f != 0
	case dcJString:
		return v.s != ""
	case dcJArray:
		return len(v.arr) > 0
	}
	return len(v.members) > 0
}

// repr is the Python repr of the value as json.loads built it.
func (v *dcJValue) repr() string {
	switch v.kind {
	case dcJNull:
		return "None"
	case dcJBool:
		if v.b {
			return "True"
		}
		return "False"
	case dcJInt:
		return v.i.String()
	case dcJFloat:
		return dcPyFloatRepr(v.f)
	case dcJString:
		return a1Repr(v.s)
	case dcJArray:
		parts := make([]string, len(v.arr))
		for i, e := range v.arr {
			parts[i] = e.repr()
		}
		return "[" + strings.Join(parts, ", ") + "]"
	}
	parts := make([]string, len(v.members))
	for i, m := range v.members {
		parts[i] = a1Repr(m.key) + ": " + m.val.repr()
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

// typeName is type(v).__name__.
func (v *dcJValue) typeName() string {
	return [...]string{"NoneType", "bool", "int", "float", "str", "list", "dict"}[v.kind]
}

// dcParseJSON reads one JSON document. The error is a JSONDecodeError (the text is encoding/json's) or a refusal.
func dcParseJSON(text string) (*dcJValue, error) {
	dec := json.NewDecoder(strings.NewReader(text))
	dec.UseNumber()
	v, err := dcReadJSON(dec, 0)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil, a1Exception{"JSONDecodeError", "Expecting value: the document is empty"}
		}
		var ex a1Exception
		if errors.As(err, &ex) {
			return nil, err
		}
		return nil, a1Exception{"JSONDecodeError", err.Error()}
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, a1Exception{"JSONDecodeError", "Extra data after the document"}
	}
	return v, nil
}

func dcReadJSON(dec *json.Decoder, depth int) (*dcJValue, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch t := tok.(type) {
	case nil:
		return &dcJValue{kind: dcJNull}, nil
	case bool:
		return &dcJValue{kind: dcJBool, b: t}, nil
	case string:
		return &dcJValue{kind: dcJString, s: t}, nil
	case json.Number:
		text := t.String()
		if !strings.ContainsAny(text, ".eE") {
			if digits := len(strings.TrimPrefix(text, "-")); digits > 4300 {
				return nil, a1Exception{"ValueError", fmt.Sprintf("Exceeds the limit (4300 digits) for integer string conversion: value has %d digits; use sys.set_int_max_str_digits() to increase the limit", digits)}
			}
			n, _ := new(big.Int).SetString(text, 10)
			return &dcJValue{kind: dcJInt, i: n}, nil
		}
		f, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return nil, a1Exception{"ValueError", "a number out of the float range is refused: " + text}
		}
		return &dcJValue{kind: dcJFloat, f: f}, nil
	case json.Delim:
		if depth+1 > dcJSONMaxDepth {
			return nil, a1Exception{"ValueError", fmt.Sprintf("JSON nesting deeper than %d is refused", dcJSONMaxDepth)}
		}
		if t == '[' {
			out := &dcJValue{kind: dcJArray}
			for dec.More() {
				e, err := dcReadJSON(dec, depth+1)
				if err != nil {
					return nil, err
				}
				out.arr = append(out.arr, e)
			}
			_, err := dec.Token()
			return out, err
		}
		out := &dcJValue{kind: dcJObject}
		for dec.More() {
			k, err := dec.Token()
			if err != nil {
				return nil, err
			}
			val, err := dcReadJSON(dec, depth+1)
			if err != nil {
				return nil, err
			}
			key := k.(string)
			replaced := false
			for i := range out.members {
				if out.members[i].key == key {
					out.members[i].val, replaced = val, true
					break
				}
			}
			if !replaced {
				out.members = append(out.members, dcJMember{key, val})
			}
		}
		_, err := dec.Token()
		return out, err
	}
	return nil, errors.New("unexpected JSON token")
}

// str is str(v): a string as is, any other value as its repr.
func (v *dcJValue) str() string {
	if v.kind == dcJString {
		return v.s
	}
	return v.repr()
}

func (v *dcJValue) number() (*big.Float, bool, bool) {
	switch v.kind {
	case dcJBool:
		if v.b {
			return big.NewFloat(1), true, true
		}
		return big.NewFloat(0), true, true
	case dcJInt:
		return new(big.Float).SetInt(v.i), true, true
	case dcJFloat:
		return big.NewFloat(v.f), true, true
	}
	return nil, false, false
}

// equals is a == b for two values (a bool and a number compare as numbers, as in Python).
func (v *dcJValue) equals(o *dcJValue) bool {
	if v == nil || o == nil {
		return v == o
	}
	if na, ok, _ := v.number(); ok {
		nb, okB, _ := o.number()
		return okB && na.Cmp(nb) == 0
	}
	if v.kind != o.kind {
		return false
	}
	switch v.kind {
	case dcJNull:
		return true
	case dcJString:
		return v.s == o.s
	case dcJArray:
		if len(v.arr) != len(o.arr) {
			return false
		}
		for i := range v.arr {
			if !v.arr[i].equals(o.arr[i]) {
				return false
			}
		}
		return true
	}
	if len(v.members) != len(o.members) {
		return false
	}
	for _, m := range v.members {
		w, found := o.get(m.key)
		if !found || !m.val.equals(w) {
			return false
		}
	}
	return true
}

// item is v[key] for a str key.
func (v *dcJValue) item(key string) (*dcJValue, error) {
	switch v.kind {
	case dcJObject:
		if w, ok := v.get(key); ok {
			return w, nil
		}
		return nil, a1Exception{"KeyError", a1Repr(key)}
	case dcJArray:
		return nil, a1Exception{"TypeError", "list indices must be integers or slices, not str"}
	case dcJString:
		return nil, a1Exception{"TypeError", "string indices must be integers, not 'str'"}
	}
	return nil, a1Exception{"TypeError", fmt.Sprintf("'%s' object is not subscriptable", v.typeName())}
}

// length is len(v).
func (v *dcJValue) length() (*big.Int, error) {
	switch v.kind {
	case dcJArray:
		return big.NewInt(int64(len(v.arr))), nil
	case dcJObject:
		return big.NewInt(int64(len(v.members))), nil
	case dcJString:
		return big.NewInt(int64(utf8.RuneCountInString(v.s))), nil
	}
	return nil, a1Exception{"TypeError", fmt.Sprintf("object of type '%s' has no len()", v.typeName())}
}

// iterate is list(v): an array its items, an object its keys, a string its characters.
func (v *dcJValue) iterate() ([]*dcJValue, error) {
	switch v.kind {
	case dcJArray:
		return v.arr, nil
	case dcJObject:
		out := make([]*dcJValue, len(v.members))
		for i, m := range v.members {
			out[i] = &dcJValue{kind: dcJString, s: m.key}
		}
		return out, nil
	case dcJString:
		var out []*dcJValue
		for _, r := range v.s {
			out = append(out, &dcJValue{kind: dcJString, s: string(r)})
		}
		return out, nil
	}
	return nil, a1Exception{"TypeError", fmt.Sprintf("'%s' object is not iterable", v.typeName())}
}

// hashable reports a TypeError for a value that cannot be a Counter key (an array or an object).
func (v *dcJValue) hashable() error {
	if v.kind == dcJArray || v.kind == dcJObject {
		return a1Exception{"TypeError", fmt.Sprintf("unhashable type: '%s'", v.typeName())}
	}
	return nil
}
