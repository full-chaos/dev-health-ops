package jsonraw

import "strings"

// LiteralTransportEscapes rewrites the escapes u0026, u003c and u003e (any hex
// case) inside the string VALUES of a JSON body to the characters & < >; every
// other byte, member names included, stays. The GraphQL-edge transport escapes & < >
// in strings and the REST plane does not; apply it only to GraphQL-edge bodies,
// both planes. A body that is not valid JSON is returned unchanged.
func LiteralTransportEscapes(body []byte) []byte {
	toks, err := scanJSONTokens(body)
	if err != nil {
		return body
	}
	var out []byte
	at := 0
	for i, tok := range toks {
		if tok.kind != 's' {
			continue
		}
		next := i + 1
		for next < len(toks) && toks[next].kind == 'w' {
			next++
		}
		if next < len(toks) && toks[next].kind == 'p' && body[toks[next].start] == ':' {
			continue // a member name
		}
		out = append(out, body[at:tok.start]...)
		out = append(out, literalEscapes(body[tok.start:tok.end])...)
		at = tok.end
	}
	if out == nil {
		return body
	}
	return append(out, body[at:]...)
}

func literalEscapes(token []byte) []byte {
	var out []byte
	for i := 0; i < len(token); i++ {
		if token[i] != '\\' {
			out = append(out, token[i])
			continue
		}
		if i+5 < len(token) && token[i+1] == 'u' {
			switch strings.ToLower(string(token[i+2 : i+6])) {
			case "0026":
				out, i = append(out, '&'), i+5
				continue
			case "003c":
				out, i = append(out, '<'), i+5
				continue
			case "003e":
				out, i = append(out, '>'), i+5
				continue
			}
		}
		out = append(out, token[i])
		if i+1 < len(token) {
			i++
			out = append(out, token[i])
		}
	}
	return out
}
