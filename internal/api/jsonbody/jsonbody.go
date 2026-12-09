// Package jsonbody writes API response bodies: compact JSON in the key order
// of *pyjson.Object, UTF-8 text as is, and floats in encoding/json's
// spelling. It holds no byte contract with the retired Python api; stored
// hash inputs use internal/api/hashform instead.
package jsonbody

import (
	"bytes"
	"fmt"
	"math"
	"strconv"
	"unicode/utf16"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
)

// Marshal writes value. Supported values: nil, bool, string, pyjson.Raw,
// pyjson.Int, int, int64, pyjson.Float, float64, []pyjson.Value, []string
// and *pyjson.Object. NaN and the infinities are written as null. A string
// with a lone surrogate is refused with pyjson.ErrUnicode: it has no UTF-8
// form.
func Marshal(value pyjson.Value) ([]byte, error) {
	var buffer bytes.Buffer
	if err := write(&buffer, value); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func write(buffer *bytes.Buffer, value pyjson.Value) error {
	switch typed := value.(type) {
	case nil:
		buffer.WriteString("null")
	case bool:
		buffer.WriteString(strconv.FormatBool(typed))
	case string:
		return writeString(buffer, typed)
	case pyjson.Raw:
		buffer.Write(typed)
	case pyjson.Int:
		if typed.Int == nil {
			buffer.WriteString("0")
		} else {
			buffer.WriteString(typed.String())
		}
	case int:
		buffer.WriteString(strconv.Itoa(typed))
	case int64:
		buffer.WriteString(strconv.FormatInt(typed, 10))
	case pyjson.Float:
		writeFloat(buffer, float64(typed))
	case float64:
		writeFloat(buffer, typed)
	case []pyjson.Value:
		buffer.WriteByte('[')
		for index, item := range typed {
			if index > 0 {
				buffer.WriteByte(',')
			}
			if err := write(buffer, item); err != nil {
				return err
			}
		}
		buffer.WriteByte(']')
	case []string:
		buffer.WriteByte('[')
		for index, item := range typed {
			if index > 0 {
				buffer.WriteByte(',')
			}
			if err := writeString(buffer, item); err != nil {
				return err
			}
		}
		buffer.WriteByte(']')
	case *pyjson.Object:
		buffer.WriteByte('{')
		for index, key := range typed.Keys() {
			if index > 0 {
				buffer.WriteByte(',')
			}
			if err := writeString(buffer, key); err != nil {
				return err
			}
			buffer.WriteByte(':')
			item, _ := typed.Get(key)
			if err := write(buffer, item); err != nil {
				return err
			}
		}
		buffer.WriteByte('}')
	default:
		return fmt.Errorf("jsonbody: cannot write %T", value)
	}
	return nil
}

func writeString(buffer *bytes.Buffer, text string) error {
	buffer.WriteByte('"')
	for _, r := range pyjson.Runes(text) {
		switch r {
		case '"':
			buffer.WriteString(`\"`)
		case '\\':
			buffer.WriteString(`\\`)
		case '\n':
			buffer.WriteString(`\n`)
		case '\r':
			buffer.WriteString(`\r`)
		case '\t':
			buffer.WriteString(`\t`)
		case '\b':
			buffer.WriteString(`\b`)
		case '\f':
			buffer.WriteString(`\f`)
		default:
			switch {
			case utf16.IsSurrogate(r):
				return pyjson.ErrUnicode
			case r < 0x20:
				fmt.Fprintf(buffer, `\u%04x`, r)
			default:
				buffer.WriteRune(r)
			}
		}
	}
	buffer.WriteByte('"')
	return nil
}

// writeFloat is encoding/json's float spelling: the shortest round-trip
// digits, positional for 1e-6 <= |x| < 1e21, else an exponent without zero
// padding.
func writeFloat(buffer *bytes.Buffer, value float64) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		buffer.WriteString("null")
		return
	}
	format := byte('f')
	if abs := math.Abs(value); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		format = 'e'
	}
	text := strconv.AppendFloat(nil, value, format, -1, 64)
	if format == 'e' {
		if n := len(text); n >= 4 && text[n-4] == 'e' && text[n-3] == '-' && text[n-2] == '0' {
			text[n-2] = text[n-1]
			text = text[:n-1]
		}
	}
	buffer.Write(text)
}
