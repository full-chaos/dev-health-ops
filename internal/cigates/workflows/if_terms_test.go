package workflows_test

import (
	"reflect"
	"strings"
	"testing"
)

func TestIfTermsNormalisation(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, expr, op string
		terms          []string
	}{
		{"one term", "  a ==   'x' ", "", []string{"a == 'x'"}},
		{"expression wrapper", "${{ b && a }}", "&&", []string{"a", "b"}},
		{"outer parens", "((b || a))", "||", []string{"a", "b"}},
		{"newlines", "b &&\n  a", "&&", []string{"a", "b"}},
		{"quoted operators stay in the term", "a == 'x && y' || b == 'p || q'", "||", []string{"a == 'x && y'", "b == 'p || q'"}},
		{"quoted spaces are kept", "a == 'x   y' && b", "&&", []string{"a == 'x   y'", "b"}},
		{"nested group is one sorted term", "z && (c || b)", "&&", []string{"(b || c)", "z"}},
		{"same-operator group flattens", "(a && b) && c", "&&", []string{"a", "b", "c"}},
		{"and binds tighter than or", "a || b && c", "||", []string{"(b && c)", "a"}},
		{"not-group is one term", "!(b && a) && c", "&&", []string{"!(a && b)", "c"}},
		{"not-group normalises inside", "!( a  &&  b )", "", []string{"!(a && b)"}},
		{"call arguments are not split", "contains(x.y, 'a || b') && c", "&&", []string{"c", "contains(x.y, 'a || b')"}},
	} {
		op, terms := ifTerms(c.expr)
		if op != c.op || !reflect.DeepEqual(terms, c.terms) {
			t.Errorf("%s: got %q %q, want %q %q", c.name, op, terms, c.op, c.terms)
		}
	}
}

func TestIfSameIsASetCompare(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, a, b string
		same       bool
	}{
		{"reordered or terms", "a || b || c", "c ||  a || b", true},
		{"reordered inner group", "x && (a || b)", "(b || a) && x", true},
		{"reordered not-group", "!(a && b) && c", "c && !(b && a)", true},
		{"wrapper and parens", "${{ (a && b) }}", "b && a", true},
		{"a missing term", "a && b && c", "a && b", false},
		{"an extra term", "a && b", "a && b && c", false},
		{"a changed operator", "a && b", "a || b", false},
		{"a changed value", "a == 'x'", "a == 'y'", false},
		{"precedence is kept", "a || b && c", "(a || b) && c", false},
		{"precedence made explicit", "a || b && c", "a || (c && b)", true},
		{"a changed quoted value", "a == 'x && y'", "a == 'x'  && y", false},
		{"a negated group is not its inside", "!(a && b)", "a && b", false},
		{"a dropped negation inside", "!(a && b) && c", "!(a) && c", false},
	} {
		if got := ifSame(c.a, c.b); got != c.same {
			t.Errorf("%s: ifSame(%q, %q) = %v, want %v", c.name, c.a, c.b, got, c.same)
		}
	}
}

func TestIfHoldsGate(t *testing.T) {
	t.Parallel()
	const gate = "(!(a && b)) && d"
	for _, c := range []struct {
		name, expr string
		want       bool
	}{
		{"gate alone", gate, true},
		{"gate then a group", "(!(b && a)) && d && (x || y)", true},
		{"gate terms reordered", "d && (x || y) && (!(a && b))", true},
		{"a gate term missing", "(!(a && b)) && (x || y)", false},
		{"a gate term changed", "(!(a && c)) && d", false},
		{"an or over the gate", "(!(a && b)) && d || x", false},
	} {
		if got := ifHoldsGate(c.expr, gate); got != c.want {
			t.Errorf("%s: ifHoldsGate(%q) = %v, want %v", c.name, c.expr, got, c.want)
		}
	}
}

// Swapping two terms of today's real expressions changes no behaviour, so every family's guard must stay green.
func TestIfTermSwapsOfTheRealExpressionsStayGreen(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ name, real, swapped string }{
		{"eligibility", eligibilityCondition, "needs.changes.outputs.code == 'true' || (github.event_name == 'push' && github.ref == 'refs/heads/main') || (needs.changes.outputs.docs_only != 'true' && github.event_name == 'merge_group') || github.event_name == 'release' || github.event_name == 'workflow_dispatch'"},
		{"image heavy gate", imageHeavyGate, "(!(github.event_name == 'pull_request' && (!contains(github.event.pull_request.labels.*.name, 'hotfix-image') || github.event.pull_request.draft) && !contains(github.event.pull_request.labels.*.name, 'ci:full')))"},
		{"draft gate", draftGate, "(!(github.event_name == 'pull_request' && !contains(github.event.pull_request.labels.*.name, 'ci:full') && github.event.pull_request.draft))"},
		{"path filtered", pathFilteredIf, "needs.changes.outputs.code == 'true' || github.event_name == 'workflow_dispatch' || github.event_name == 'merge_group'"},
		{"merge time", mergeTimeIf, "(needs.changes.outputs.code == 'true' || github.event_name == 'merge_group') && github.event_name != 'pull_request'"},
		{"hosted only", hostedOnlyIf, "runner.environment == 'github-hosted' && steps.relevance.outputs.relevant == 'true'"},
		{"saver", saverIf, "github.repository == 'full-chaos/dev-health-ops' && github.ref == 'refs/heads/main' && github.event_name == 'push'"},
		{"plan docs and pull request", prDocsGateExpr, "steps.docs.outputs.docs_only != 'true' && github.event_name == 'pull_request'"},
		{"leg gate", legGateExpr, "(needs.go-quality-plan.outputs.draft_skip   != 'true')"},
	} {
		if !ifSame(c.real, c.swapped) {
			t.Errorf("%s: a swap of terms changed the term set: %q vs %q", c.name, ifCanon(c.real), ifCanon(c.swapped))
		}
	}
	if !draftSkipExprOK(draftSkipExpr) || !draftSkipExprOK("${{ github.event_name == 'pull_request' && !contains(github.event.pull_request.labels.*.name, 'ci:integration') && !contains(github.event.pull_request.labels.*.name, 'ci:full') && github.event.pull_request.draft && 'true' || 'false' }}") {
		t.Error("a swap of the draft-skip conditions must stay green")
	}
	for _, bad := range []string{
		"${{ github.event_name == 'pull_request' && github.event.pull_request.draft && !contains(github.event.pull_request.labels.*.name, 'ci:full') && 'true' || 'false' }}",
		"${{ 'true' && github.event_name == 'pull_request' && github.event.pull_request.draft && !contains(github.event.pull_request.labels.*.name, 'ci:full') && !contains(github.event.pull_request.labels.*.name, 'ci:integration') || 'false' }}",
		"${{ github.event_name == 'pull_request' && github.event.pull_request.draft && !contains(github.event.pull_request.labels.*.name, 'ci:full') && !contains(github.event.pull_request.labels.*.name, 'ci:integration') && 'true' || 'true' }}",
	} {
		if draftSkipExprOK(bad) {
			t.Errorf("a changed draft-skip expression was accepted: %q", bad)
		}
	}
}

func TestIfSplitKeepsBracketsWhole(t *testing.T) {
	t.Parallel()
	if op, terms := ifTerms("a[x && y] && b"); op != "&&" || !reflect.DeepEqual(terms, []string{"a[x && y]", "b"}) {
		t.Errorf("a bracket index was split: got %q %q", op, terms)
	}
	if ifSame("github.event[true && false] && true", "github.event[true && true && false]") {
		t.Error("two different bracket indexes were called the same")
	}
}

func TestIfSameIgnoresSpacingAroundComparisons(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, a, b string
		same       bool
	}{
		{"not-equal glued", "needs.go-quality-plan.outputs.draft_skip!='true'", "needs.go-quality-plan.outputs.draft_skip != 'true'", true},
		{"equal glued", "a=='x'", "a == 'x'", true},
		{"less-or-equal glued", "a<=1 && b", "b && a <= 1", true},
		{"greater glued", "a>1", "a > 1", true},
		{"quoted operator text is kept", "a == 'x!=y'", "a == 'x != y'", false},
		{"negation is kept", "!a && b", "a && b", false},
	} {
		if got := ifSame(c.a, c.b); got != c.same {
			t.Errorf("%s: ifSame(%q, %q) = %v, want %v", c.name, c.a, c.b, got, c.same)
		}
	}
}

func TestDraftSkipExprNeedsItsWrapper(t *testing.T) {
	t.Parallel()
	bare := strings.TrimSuffix(strings.TrimPrefix(draftSkipExpr, "${{ "), " }}")
	if draftSkipExprOK(bare) {
		t.Errorf("the draft-skip value without its ${{ }} wrapper was accepted: %q", bare)
	}
}

func TestIfSameIgnoresParenthesesAroundAComparisonOperand(t *testing.T) {
	same := [][2]string{
		{"github.event_name == ('pull_request')", "github.event_name == 'pull_request'"},
		{"${{ (github.ref) == 'refs/heads/main' && x }}", "x && github.ref == 'refs/heads/main'"},
		{"((a)) != ( 'b' )", "a != 'b'"},
		{"github.event.pull_request.title == ('A > B')", "github.event.pull_request.title == 'A > B'"},
	}
	for _, c := range same {
		if !ifSame(c[0], c[1]) {
			t.Errorf("ifSame(%q, %q) = false, want true", c[0], c[1])
		}
	}
	differ := [][2]string{
		{"github.event_name == ('push')", "github.event_name == 'pull_request'"},
		{"(a == b) == c", "a == b == c"},
		{"(a || b) == c", "a || b == c"},
	}
	for _, c := range differ {
		if ifSame(c[0], c[1]) {
			t.Errorf("ifSame(%q, %q) = true, want false", c[0], c[1])
		}
	}
}

func TestIfSameReadsAtomTokensNotSpacing(t *testing.T) {
	same := [][2]string{
		{"contains(github.event.pull_request.labels.*.name,'ci:full')", "contains(github.event.pull_request.labels.*.name, 'ci:full')"},
		{"github.event[ 'action' ] == 'opened'", "github.event['action'] == 'opened'"},
		{"startsWith( github.ref , 'refs/tags/' ) && x", "x && startsWith(github.ref, 'refs/tags/')"},
	}
	for _, c := range same {
		if !ifSame(c[0], c[1]) {
			t.Errorf("ifSame(%q, %q) = false, want true", c[0], c[1])
		}
	}
	if ifSame("x == 'a b'", "x == 'ab'") {
		t.Errorf("spacing inside a quoted value must still count")
	}
}

func TestIfMalformedExpressionsNeverMatch(t *testing.T) {
	differ := [][2]string{
		{"(a == 'b']", "(a == 'b')"},
		{"[a == 'b')", "(a == 'b')"},
		{"a == 'b' &&", "a == 'b'"},
		{"&& a == 'b'", "a == 'b'"},
		{"a == 'b' || || c", "a == 'b' || c"},
		{"${{ a }} || ${{ b }}", "a || b"},
	}
	for _, c := range differ {
		if ifSame(c[0], c[1]) {
			t.Errorf("ifSame(%q, %q) = true, want false (malformed)", c[0], c[1])
		}
	}
	if ifHoldsGate("x && (a]", "x") || ifHoldsGate("x &&", "x") {
		t.Errorf("ifHoldsGate accepts a malformed expression")
	}
	if !ifHoldsGate("y && x", "x") {
		t.Errorf("ifHoldsGate refuses a well-formed expression")
	}
}

// A blank inside a token or an operator, or an empty operand inside a negated group, is malformed, never a match.
func TestIfMalformedTokensAndNestedOperandsNeverMatch(t *testing.T) {
	if ifHoldsGate("matrix.name = = 'static'", "matrix.name == 'static'") {
		t.Error("ifHoldsGate accepts a split == operator")
	}
	if ifValueSame("${{ github.event_na me }}", "${{ github.event_name }}") {
		t.Error("ifValueSame accepts a blank inside a property name")
	}
	if ifHoldsGate("matrix.name == 'static' && !(true || )", "matrix.name == 'static'") {
		t.Error("ifHoldsGate accepts an empty operand inside a negated group")
	}
	if !ifHoldsGate("matrix.name == 'static' && !(a || b) && contains(x, 'a = = b')", "matrix.name == 'static'") {
		t.Error("ifHoldsGate must keep reading blanks inside quotes and after commas")
	}
}
