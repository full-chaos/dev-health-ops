// Command registrydump enumerates query-api's registered GraphQL
// documents by static reflection over internal/queryapi/server/query_route.go's
// actual source -- never a hand-maintained list.
//
// Why source-level reflection rather than Go's runtime reflect package:
// digestByOperation (the route's real source of truth -- see that file's
// doc comment on newQueryHandler) is a local variable built inside a
// closure, not a package-level, importable symbol; Go's runtime
// reflection has nothing to walk for an unexported local. This tool
// instead parses the file with go/parser/go/ast -- the same source the
// running binary compiles from -- and extracts two things structurally,
// never by name-matching a copy pasted elsewhere:
//
//  1. every top-level `const registered*Document = ...` declaration's
//     literal text (the "registered*Document consts" the lane brief
//     names as one half of the source of truth), and
//  2. the digestByOperation composite literal's key/value pairs (the
//     other half): each key is the operation name a real request must
//     resolve to, each value is a digestHex(<constIdent>) call whose
//     argument identifies which const above carries that operation's
//     document text.
//
// A document added to production tomorrow needs no change here: it
// shows up as a new entry in digestByOperation and a new const, and this
// tool discovers both on its next run because it re-parses the real
// file every invocation. If the two halves ever disagree in COUNT (a
// const with no map entry, or a map entry whose digestHex argument does
// not resolve to a known const), that is a finding, not a tool bug --
// this prints it to stderr and exits non-zero rather than silently
// emitting a partial list.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"regexp"
	"sort"
	"strconv"

	schemav1 "github.com/full-chaos/dev-health-ops/contracts/graphql/v1"
	"github.com/full-chaos/dev-health-ops/internal/queryapi/digest"
)

// registeredDocument is one row of the enumeration this tool emits: the
// operation name a real request resolves to (digestByOperation's key)
// paired with the exact registered document text (the const that
// operation's digestHex(...) call names) and that text's digest.
//
// Digest is computed by calling internal/digest.Document -- the SAME
// function query_route.go's digestHex wraps -- rather than a second,
// hand-typed sha256(TrimSpace(...)) here. CHAOS-4696's whole point is
// that a comparison is only proof when both sides are independently
// sourced; reimplementing the digest algorithm a second time in this
// tool would reintroduce exactly the kind of two-copies drift risk this
// refactor closes for the OTHER half (document text vs const identity).
// The digest algorithm itself is trivial and shared by import, not by
// convention -- only the wire-form comparison in
// scripts/graphql-wire-parity.ts is the genuinely independent side.
type registeredDocument struct {
	Operation string `json:"operation"`
	Document  string `json:"document"`
	ConstName string `json:"const_name"`
	Digest    string `json:"digest"`
	// Kind is the document's operation type, read by digest.DocumentKind
	// from the registered text itself: "query" or "mutation".
	Kind string `json:"kind"`
	// Legacy is true for a text the operation accepted BEFORE its current one (CHAOS-8000 dual
	// accept): it is listed in legacyDigestsByOperation, not in digestByOperation, and the operation
	// keeps ONE current document. Absent (false) for the current text.
	Legacy bool `json:"legacy,omitempty"`
}

var documentConstPattern = regexp.MustCompile(`^registered.*Document$`)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("registrydump", flag.ContinueOnError)
	flags.SetOutput(stderr)
	filePath := flags.String("file", "", "path to internal/queryapi/server/query_route.go (required unless -schema-digest)")
	schemaDigest := flags.Bool("schema-digest", false, "print the canonical schema-digest value and exit (does not need -file)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	// CHAOS-4696 PR2: -schema-digest is the ONE producer of the schema
	// digest used to key proof receipts (go_api_proof_run/go_api_candidate_build)
	// -- ops CI, harnesses, and anyone recording those rows should all run
	// THIS, never hand-type or copy a value from somewhere else. It calls
	// the exact same digest.Schema(schemav1.SDL) a running query-api
	// process computes internally for its own schema digest
	// (query_route_build.go's buildQueryRoute; CHAOS-5013 removed the
	// operator-supplied GO_API_SCHEMA_DIGEST env var and the startup
	// verification against it -- the process no longer takes this value
	// from anywhere, it always computes it), so a value this prints can
	// never disagree with what a query-api binary built from the same
	// checkout actually uses.
	if *schemaDigest {
		fmt.Fprintln(stdout, digest.Schema(schemav1.SDL))
		return 0
	}

	if *filePath == "" {
		fmt.Fprintln(stderr, "registrydump: -file is required (or pass -schema-digest)")
		return 2
	}

	docs, err := enumerate(*filePath)
	if err != nil {
		fmt.Fprintf(stderr, "registrydump: %v\n", err)
		return 1
	}

	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(docs); err != nil {
		fmt.Fprintf(stderr, "registrydump: encode: %v\n", err)
		return 1
	}
	return 0
}

func enumerate(filePath string) ([]registeredDocument, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filePath, nil, 0)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", filePath, err)
	}

	// Pass 1: every `const registered*Document = "..."` at package scope
	// -- the const-identifier half of the source of truth.
	documentByConstName := map[string]string{}
	for _, decl := range file.Decls {
		genDecl, ok := decl.(*ast.GenDecl)
		if !ok || genDecl.Tok != token.CONST {
			continue
		}
		for _, spec := range genDecl.Specs {
			valueSpec, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			// A single `const NAME = "..."` line is the overwhelmingly
			// common case in this file today (len(Names) == len(Values)
			// == 1), but Go also allows a GROUPED declaration on one
			// line, `const A, B = "x", "y"` -- codex review (2026-08-30)
			// caught that an earlier version of this loop required
			// exactly one name/value pair and silently `continue`d past
			// anything else, so a registered*Document const written in
			// grouped form vanished from documentByConstName with NO
			// error, only becoming visible if digestByOperation also
			// referenced it (the cross-check below would then report it
			// as "not found among registered*Document consts" -- correct
			// but confusing) or, if digestByOperation did NOT reference
			// it either, not becoming visible AT ALL: exactly the class
			// of silent under-enumeration this whole tool exists to
			// prevent, one syntax form lower than the document list
			// itself. Iterating Names/Values pairwise (Go requires equal
			// lengths whenever both are present) closes that gap outright
			// rather than converting it into a different loud failure.
			if len(valueSpec.Names) != len(valueSpec.Values) {
				return nil, fmt.Errorf("const declaration has %d name(s) but %d value(s) -- this tool only understands `const NAME = \"...\"` or `const A, B = \"...\", \"...\"` with matching counts", len(valueSpec.Names), len(valueSpec.Values))
			}
			for i, nameIdent := range valueSpec.Names {
				name := nameIdent.Name
				if !documentConstPattern.MatchString(name) {
					continue
				}
				lit, ok := valueSpec.Values[i].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					return nil, fmt.Errorf("const %s is not a string literal (got %T) -- registered document consts must stay literal text so this tool can read the exact bytes a real request digests", name, valueSpec.Values[i])
				}
				text, err := strconv.Unquote(lit.Value)
				if err != nil {
					return nil, fmt.Errorf("const %s: unquote: %w", name, err)
				}
				documentByConstName[name] = text
			}
		}
	}

	// Pass 2: the digestByOperation composite literal -- the
	// operation-name half of the source of truth, wherever in the file
	// it is assigned (currently inside newQueryHandler; this walk does
	// not assume that function's name so a future refactor that moves
	// the map does not silently stop being found).
	operationToConst := map[string]string{}
	assignmentCount := 0
	var mapErr error
	ast.Inspect(file, func(n ast.Node) bool {
		if mapErr != nil {
			return false
		}
		assign, ok := n.(*ast.AssignStmt)
		if !ok {
			return true
		}

		// A write like `digestByOperation["runtimeOnly"] = digestHex(x)`
		// is a valid, distinct Go statement -- Go permits adding or
		// overwriting map entries after the composite literal that
		// creates the map, and this is not the same AST shape as the
		// `digestByOperation = map[string]string{...}` case handled
		// below. Pass 2's cross-check only walks the composite literal a
		// few lines down; a post-literal write like this would register
		// an operation production actually serves that this tool can
		// never see, silently under-enumerating -- exactly the failure
		// mode this whole tool exists to prevent (round-5 codex finding,
		// P2, 2026-08-30: the map literal has 12 entries but a
		// hypothetical 13th added this way would make the proof run only
		// 12 while still reporting success). Reject it loudly, naming the
		// exact line, rather than silently discover fewer documents than
		// the route actually registers.
		for _, lhs := range assign.Lhs {
			indexExpr, ok := lhs.(*ast.IndexExpr)
			if !ok {
				continue
			}
			xIdent, ok := indexExpr.X.(*ast.Ident)
			if !ok || xIdent.Name != "digestByOperation" {
				continue
			}
			pos := fset.Position(assign.Pos())
			mapErr = fmt.Errorf(
				"%s:%d: found a write to digestByOperation[...] outside its map literal -- "+
					"this tool only enumerates the composite literal (see pass 2 below); a "+
					"post-literal write here would register a document production actually "+
					"serves that this tool can never discover, silently under-reporting the "+
					"registered-document count. Fold this entry into the digestByOperation "+
					"literal, or extend registrydump to account for post-literal writes, "+
					"before trusting its output again",
				pos.Filename, pos.Line,
			)
			return false
		}

		if len(assign.Lhs) != 1 || len(assign.Rhs) != 1 {
			return true
		}
		lhsIdent, ok := assign.Lhs[0].(*ast.Ident)
		if !ok || lhsIdent.Name != "digestByOperation" {
			return true
		}
		// codex review round 4 (2026-08-30, EXECUTED): a SECOND,
		// unrelated local variable also named digestByOperation
		// anywhere else in the file (a dead helper, a doc example, a
		// future refactor's leftover) previously had its entries
		// silently MERGED into the same operationToConst map, since
		// this walk never stopped after the first match -- reported
		// repro produced count=13 including a bogus
		// "not-a-production-route" entry, with no error. This walk
		// intentionally does not anchor to a specific function name
		// (see the doc comment above), so the fix is to detect and
		// reject ambiguity explicitly rather than assume uniqueness.
		assignmentCount++
		if assignmentCount > 1 {
			mapErr = fmt.Errorf("found MORE THAN ONE assignment to an identifier named digestByOperation in %s -- this tool requires exactly one, to stay unambiguous about which map is the route's real source of truth; disambiguate (rename the unrelated one, or remove dead code) before re-running", filePath)
			return false
		}
		composite, ok := assign.Rhs[0].(*ast.CompositeLit)
		if !ok {
			mapErr = fmt.Errorf("digestByOperation is assigned from a %T, not a composite literal -- this tool only understands a literal map[string]string{...}", assign.Rhs[0])
			return false
		}
		for _, elt := range composite.Elts {
			kv, ok := elt.(*ast.KeyValueExpr)
			if !ok {
				mapErr = fmt.Errorf("digestByOperation has a non key:value element %T", elt)
				return false
			}
			keyLit, ok := kv.Key.(*ast.BasicLit)
			if !ok || keyLit.Kind != token.STRING {
				mapErr = fmt.Errorf("digestByOperation key %v is not a string literal", kv.Key)
				return false
			}
			operation, err := strconv.Unquote(keyLit.Value)
			if err != nil {
				mapErr = fmt.Errorf("digestByOperation key: unquote: %w", err)
				return false
			}
			call, ok := kv.Value.(*ast.CallExpr)
			if !ok {
				mapErr = fmt.Errorf("digestByOperation[%q] value is not a call expression (got %T) -- expected digestHex(<constIdent>)", operation, kv.Value)
				return false
			}
			funIdent, ok := call.Fun.(*ast.Ident)
			if !ok || funIdent.Name != "digestHex" || len(call.Args) != 1 {
				mapErr = fmt.Errorf("digestByOperation[%q] value is not a digestHex(<constIdent>) call", operation)
				return false
			}
			argIdent, ok := call.Args[0].(*ast.Ident)
			if !ok {
				mapErr = fmt.Errorf("digestByOperation[%q]: digestHex argument is not a bare identifier (got %T) -- this tool cannot resolve it to a registered*Document const", operation, call.Args[0])
				return false
			}
			operationToConst[operation] = argIdent.Name
		}
		return true
	})
	if mapErr != nil {
		return nil, mapErr
	}
	if len(operationToConst) == 0 {
		return nil, fmt.Errorf("found no digestByOperation assignment in %s -- the map may have been renamed or restructured; this tool needs updating, not the caller silently getting zero documents", filePath)
	}

	legacyOperationToConsts, err := legacyConsts(file)
	if err != nil {
		return nil, err
	}

	// Cross-check: every registered*Document const must be referenced by
	// digestByOperation, and vice versa. A mismatch here is exactly the
	// class of gap CHAOS-4466/CHAOS-4495 produced with a hand-maintained
	// list -- surfaced loudly instead of silently under-enumerating.
	var docs []registeredDocument
	for operation, constName := range operationToConst {
		text, ok := documentByConstName[constName]
		if !ok {
			return nil, fmt.Errorf("digestByOperation[%q] names const %s, which was not found among registered*Document consts", operation, constName)
		}
		kind, err := digest.DocumentKind(text)
		if err != nil {
			return nil, fmt.Errorf("digestByOperation[%q] (const %s): %w", operation, constName, err)
		}
		docs = append(docs, registeredDocument{Operation: operation, Document: text, ConstName: constName, Digest: digest.Document(text), Kind: kind})
		delete(documentByConstName, constName)
	}
	// CHAOS-8000: the legacy texts. Each belongs to an operation digestByOperation registers, must
	// resolve to a registered*Document const, and may not share a digest with any other document.
	seenDigest := map[string]string{}
	for _, d := range docs {
		seenDigest[d.Digest] = d.Operation
	}
	var legacyOperations []string
	for operation := range legacyOperationToConsts {
		legacyOperations = append(legacyOperations, operation)
	}
	sort.Strings(legacyOperations)
	for _, operation := range legacyOperations {
		if _, registered := operationToConst[operation]; !registered {
			return nil, fmt.Errorf("legacyDigestsByOperation[%q]: the operation is not in digestByOperation -- a legacy text needs a current one", operation)
		}
		for _, constName := range legacyOperationToConsts[operation] {
			text, ok := documentByConstName[constName]
			if !ok {
				return nil, fmt.Errorf("legacyDigestsByOperation[%q] names const %s, which was not found among the unreferenced registered*Document consts (a const may be named once, and never also in digestByOperation)", operation, constName)
			}
			kind, err := digest.DocumentKind(text)
			if err != nil {
				return nil, fmt.Errorf("legacyDigestsByOperation[%q] (const %s): %w", operation, constName, err)
			}
			d := digest.Document(text)
			if other, dup := seenDigest[d]; dup {
				return nil, fmt.Errorf("legacyDigestsByOperation[%q] (const %s) has digest %s, already registered for %q: a digest may map to one operation only", operation, constName, d, other)
			}
			seenDigest[d] = operation
			docs = append(docs, registeredDocument{Operation: operation, Document: text, ConstName: constName, Digest: d, Kind: kind, Legacy: true})
			delete(documentByConstName, constName)
		}
	}
	if len(documentByConstName) != 0 {
		var orphaned []string
		for name := range documentByConstName {
			orphaned = append(orphaned, name)
		}
		sort.Strings(orphaned)
		return nil, fmt.Errorf("registered*Document consts with no digestByOperation entry (unreachable by any request, or the map extraction above missed them): %v", orphaned)
	}

	// Operation order; within an operation the current text first, then the legacy ones in file order.
	sort.SliceStable(docs, func(i, j int) bool {
		if docs[i].Operation != docs[j].Operation {
			return docs[i].Operation < docs[j].Operation
		}
		return !docs[i].Legacy && docs[j].Legacy
	})
	return docs, nil
}

// legacyConsts reads the package-level `var legacyDigestsByOperation = map[string][]string{ "op": {digestHex(<const>), ...} }`
// literal (CHAOS-8000) and returns, per operation, the const identifiers of its legacy texts in file
// order. An absent var, or an empty literal, is no legacy text. Any other shape is an error: this tool
// must never silently under-enumerate the texts query-api accepts.
func legacyConsts(file *ast.File) (map[string][]string, error) {
	out := map[string][]string{}
	found := 0
	for _, decl := range file.Decls {
		genDecl, ok := decl.(*ast.GenDecl)
		if !ok || genDecl.Tok != token.VAR {
			continue
		}
		for _, spec := range genDecl.Specs {
			valueSpec, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for i, name := range valueSpec.Names {
				if name.Name != "legacyDigestsByOperation" {
					continue
				}
				found++
				if found > 1 || i >= len(valueSpec.Values) {
					return nil, fmt.Errorf("legacyDigestsByOperation must be declared once, with a map literal")
				}
				composite, ok := valueSpec.Values[i].(*ast.CompositeLit)
				if !ok {
					return nil, fmt.Errorf("legacyDigestsByOperation is assigned from a %T, not a composite literal", valueSpec.Values[i])
				}
				for _, elt := range composite.Elts {
					kv, ok := elt.(*ast.KeyValueExpr)
					if !ok {
						return nil, fmt.Errorf("legacyDigestsByOperation has a non key:value element %T", elt)
					}
					keyLit, ok := kv.Key.(*ast.BasicLit)
					if !ok || keyLit.Kind != token.STRING {
						return nil, fmt.Errorf("legacyDigestsByOperation key %v is not a string literal", kv.Key)
					}
					operation, err := strconv.Unquote(keyLit.Value)
					if err != nil {
						return nil, fmt.Errorf("legacyDigestsByOperation key: unquote: %w", err)
					}
					list, ok := kv.Value.(*ast.CompositeLit)
					if !ok {
						return nil, fmt.Errorf("legacyDigestsByOperation[%q] value is not a slice literal (got %T)", operation, kv.Value)
					}
					if _, dup := out[operation]; dup {
						return nil, fmt.Errorf("legacyDigestsByOperation lists %q twice", operation)
					}
					for _, item := range list.Elts {
						call, ok := item.(*ast.CallExpr)
						if !ok {
							return nil, fmt.Errorf("legacyDigestsByOperation[%q] element is not a digestHex(<constIdent>) call (got %T)", operation, item)
						}
						funIdent, ok := call.Fun.(*ast.Ident)
						if !ok || funIdent.Name != "digestHex" || len(call.Args) != 1 {
							return nil, fmt.Errorf("legacyDigestsByOperation[%q] element is not a digestHex(<constIdent>) call", operation)
						}
						argIdent, ok := call.Args[0].(*ast.Ident)
						if !ok {
							return nil, fmt.Errorf("legacyDigestsByOperation[%q]: digestHex argument is not a bare identifier (got %T)", operation, call.Args[0])
						}
						out[operation] = append(out[operation], argIdent.Name)
					}
					if len(list.Elts) == 0 {
						return nil, fmt.Errorf("legacyDigestsByOperation[%q] has no text: remove the entry", operation)
					}
				}
			}
		}
	}
	return out, nil
}
