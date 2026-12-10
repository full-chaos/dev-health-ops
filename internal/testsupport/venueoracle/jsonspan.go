package venueoracle

import (
	"encoding/json"
	"errors"
	"sort"
	"strconv"
)

type jsonNode struct {
	kind       byte // o object, a array, v scalar
	start, end int
	members    []jsonMember
	elems      []*jsonNode
}

type jsonMember struct {
	name     string
	keyStart int
	value    *jsonNode
}

type jsonTree struct {
	toks []jsonToken
	pos  int
}

func (p *jsonTree) skipSpace() {
	for p.pos < len(p.toks) && p.toks[p.pos].kind == 'w' {
		p.pos++
	}
}

func (p *jsonTree) parse(body []byte) *jsonNode {
	p.skipSpace()
	tok := p.toks[p.pos]
	switch {
	case tok.kind == 'p' && body[tok.start] == '{':
		node := &jsonNode{kind: 'o', start: tok.start}
		p.pos++
		for {
			p.skipSpace()
			head := p.toks[p.pos]
			if body[head.start] == '}' {
				node.end = head.end
				p.pos++
				return node
			}
			if body[head.start] == ',' {
				p.pos++
				continue
			}
			var name string
			_ = json.Unmarshal(body[head.start:head.end], &name)
			p.pos++
			p.skipSpace()
			p.pos++ // the colon
			node.members = append(node.members, jsonMember{name: name, keyStart: head.start, value: p.parse(body)})
		}
	case tok.kind == 'p' && body[tok.start] == '[':
		node := &jsonNode{kind: 'a', start: tok.start}
		p.pos++
		for {
			p.skipSpace()
			head := p.toks[p.pos]
			if body[head.start] == ']' {
				node.end = head.end
				p.pos++
				return node
			}
			if body[head.start] == ',' {
				p.pos++
				continue
			}
			node.elems = append(node.elems, p.parse(body))
		}
	}
	p.pos++
	return &jsonNode{kind: 'v', start: tok.start, end: tok.end}
}

func parseJSONTree(body []byte) (*jsonNode, bool) {
	if !json.Valid(body) {
		return nil, false
	}
	toks, err := scanJSONTokens(body)
	if err != nil {
		return nil, false
	}
	tree := &jsonTree{toks: toks}
	return tree.parse(body), true
}

// child is the value at one path step: an object member by name (the first
// of a repeated name) or an array element by decimal index.
func (n *jsonNode) child(step string) *jsonNode {
	switch n.kind {
	case 'o':
		for _, member := range n.members {
			if member.name == step {
				return member.value
			}
		}
	case 'a':
		if index, err := strconv.Atoi(step); err == nil && index >= 0 && index < len(n.elems) && strconv.Itoa(index) == step {
			return n.elems[index]
		}
	}
	return nil
}

func (n *jsonNode) at(path []string) *jsonNode {
	for _, step := range path {
		if n = n.child(step); n == nil {
			return nil
		}
	}
	return n
}

// RawSubtree returns the exact bytes of the JSON value at path: an object
// member by name, an array element by decimal index. It scans the raw bytes
// and never decodes or re-encodes. A body that is not valid JSON, or a path
// that is absent, gives false.
func RawSubtree(body []byte, path []string) ([]byte, bool) {
	root, ok := parseJSONTree(body)
	if !ok {
		return nil, false
	}
	node := root.at(path)
	if node == nil {
		return nil, false
	}
	return body[node.start:node.end], true
}

type byteRange struct{ start, end int }

// RemoveMembers returns body with the named object members cut out byte for
// byte: each member with the comma that separates it and the whitespace
// between it and its neighbour; every other byte, spacing included, stays.
// A path names an object member (array steps are decimal indexes); a path
// that is absent, or ends at an array element, is ignored. A repeated member
// name is cut at every occurrence. A body that is not valid JSON is an error.
func RemoveMembers(body []byte, paths [][]string) ([]byte, error) {
	root, ok := parseJSONTree(body)
	if !ok {
		return nil, errors.New("not valid JSON")
	}
	doomed := map[*jsonNode]map[string]bool{}
	for _, path := range paths {
		if len(path) == 0 {
			continue
		}
		parent := root.at(path[:len(path)-1])
		if parent == nil || parent.kind != 'o' {
			continue
		}
		if doomed[parent] == nil {
			doomed[parent] = map[string]bool{}
		}
		doomed[parent][path[len(path)-1]] = true
	}
	var cuts []byteRange
	for parent, names := range doomed {
		cuts = append(cuts, objectCuts(parent, names)...)
	}
	sort.Slice(cuts, func(i, j int) bool {
		if cuts[i].start != cuts[j].start {
			return cuts[i].start < cuts[j].start
		}
		return cuts[i].end > cuts[j].end
	})
	var out []byte
	at := 0
	for _, cut := range cuts {
		if cut.start < at {
			continue // inside a cut already made
		}
		out = append(out, body[at:cut.start]...)
		at = cut.end
	}
	return append(out, body[at:]...), nil
}

func objectCuts(object *jsonNode, names map[string]bool) []byteRange {
	var cuts []byteRange
	members := object.members
	for i := 0; i < len(members); {
		if !names[members[i].name] {
			i++
			continue
		}
		j := i
		for j < len(members) && names[members[j].name] {
			j++
		}
		switch {
		case i == 0 && j == len(members):
			cuts = append(cuts, byteRange{object.start + 1, object.end - 1})
		case j == len(members):
			cuts = append(cuts, byteRange{members[i-1].value.end, members[j-1].value.end})
		default:
			cuts = append(cuts, byteRange{members[i].keyStart, members[j].keyStart})
		}
		i = j
	}
	return cuts
}
