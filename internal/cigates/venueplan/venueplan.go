// Package venueplan plans the legs of the venue-oracles job: the longest-processing-time assignment of the registry's
// run rows over COUNT legs by the measured seconds in ci/venue_oracle_weights.d/. It imports the standard library only,
// so each CI leg compiles it alone (TestImportsOnlyTheStandardLibrary).
package venueplan

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// DefaultWeight is the seconds of a row that has no weights row.
const DefaultWeight = 60

// Row is one registry run row.
type Row struct{ Pkg, Test string }

// Weights maps (package dir, test) to measured seconds.
type Weights map[Row]float64

// ReadRows reads "<package dir>\t<test>" records, one per line. Like the awk reader it replaces, every record counts,
// an empty one too, and a field after the second tab is ignored.
func ReadRows(r io.Reader) ([]Row, error) {
	raw, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	var rows []Row
	for _, rec := range records(string(raw)) {
		f := strings.Split(rec, "\t")
		row := Row{Pkg: f[0]}
		if len(f) > 1 {
			row.Test = f[1]
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// records splits text into newline-terminated records; a last line without a newline is a record, an empty tail is not.
func records(text string) []string {
	if text == "" {
		return nil
	}
	return strings.Split(strings.TrimSuffix(text, "\n"), "\n")
}

// ReadWeights reads a weights directory (its *.tsv files concatenated in byte order of their names, dot files aside) or a
// single weights file. A path that cannot be read yields no weights and a warning: every row is then planned at the
// default weight, which costs balance, never coverage.
func ReadWeights(path string) (Weights, []string) {
	var warnings []string
	var text strings.Builder
	st, err := os.Stat(path)
	switch {
	case err == nil && st.IsDir():
		entries, _ := os.ReadDir(path)
		found := false
		for _, e := range entries {
			if !strings.HasSuffix(e.Name(), ".tsv") || strings.HasPrefix(e.Name(), ".") {
				continue
			}
			f := filepath.Join(path, e.Name())
			found = true
			b, err := os.ReadFile(f)
			if err != nil {
				warnings = append(warnings, fmt.Sprintf("venue-oracles: cannot read weights file %s: %v", f, err))
				continue
			}
			text.Write(b)
		}
		if !found {
			return Weights{}, append(warnings, fmt.Sprintf("venue-oracles: no *.tsv weight files in %s", path))
		}
	case err == nil:
		b, err := os.ReadFile(path)
		if err != nil {
			return Weights{}, append(warnings, fmt.Sprintf("venue-oracles: cannot read weights file %s: %v", path, err))
		}
		text.Write(b)
	default:
		return Weights{}, append(warnings, fmt.Sprintf("venue-oracles: weights not found: %s", path))
	}
	return ParseWeights(text.String()), warnings
}

// ParseWeights reads weights rows "<package dir>\t<test>\t<seconds>[\t...]". A blank or # line is skipped, a later row
// for the same test wins, and the seconds are read as awk reads a number (the leading numeric prefix, else 0).
func ParseWeights(text string) Weights {
	w := Weights{}
	for _, line := range records(text) {
		if blankOrComment(line) {
			continue
		}
		f := strings.Split(line, "\t")
		key := Row{Pkg: f[0]}
		if len(f) > 1 {
			key.Test = f[1]
		}
		secs := 0.0
		if len(f) > 2 {
			secs = awkNumber(f[2])
		}
		w[key] = secs
	}
	return w
}

func isSpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v'
}

func blankOrComment(line string) bool {
	i := 0
	for i < len(line) && isSpace(line[i]) {
		i++
	}
	return i == len(line) || line[i] == '#'
}

// awkNumber is the value awk gives a string in arithmetic: the longest decimal prefix after leading white space.
func awkNumber(s string) float64 {
	i := 0
	for i < len(s) && isSpace(s[i]) {
		i++
	}
	start := i
	if i < len(s) && (s[i] == '+' || s[i] == '-') {
		i++
	}
	digits := 0
	for i < len(s) && s[i] >= '0' && s[i] <= '9' {
		i++
		digits++
	}
	if i < len(s) && s[i] == '.' {
		i++
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
			digits++
		}
	}
	if digits == 0 {
		return 0
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		j := i + 1
		if j < len(s) && (s[j] == '+' || s[j] == '-') {
			j++
		}
		if j < len(s) && s[j] >= '0' && s[j] <= '9' {
			for j < len(s) && s[j] >= '0' && s[j] <= '9' {
				j++
			}
			i = j
		}
	}
	v, err := strconv.ParseFloat(s[start:i], 64)
	if err != nil {
		return 0
	}
	return v
}

// Plan is the assignment of rows to legs 1..Count.
type Plan struct {
	Rows   []Row
	Weight []float64
	Leg    []int
	Count  int
	Size   []int
	Load   []float64
}

// Assign hands each row, heaviest first (ties by package, then test, compared as awk compares two input fields, then
// input order), to the leg with the least load so far (the lowest index on a tie). The legs partition the rows whatever
// the weights say. A count of 0 (the shell verb took "00") puts every row on leg 1 and plans no leg.
func Assign(rows []Row, w Weights, count int) Plan {
	legs := max(count, 1) + 1
	p := Plan{Rows: rows, Weight: make([]float64, len(rows)), Leg: make([]int, len(rows)), Count: count,
		Size: make([]int, legs), Load: make([]float64, legs)}
	for i, r := range rows {
		if secs, ok := w[r]; ok {
			p.Weight[i] = secs
		} else {
			p.Weight[i] = DefaultWeight
		}
	}
	after := func(x, y int) bool {
		if p.Weight[x] != p.Weight[y] {
			return p.Weight[x] < p.Weight[y]
		}
		if c := awkCompare(rows[x].Pkg, rows[y].Pkg); c != 0 {
			return c > 0
		}
		return awkCompare(rows[x].Test, rows[y].Test) > 0
	}
	// The insertion sort of the awk planner, step for step: awk's field comparison is not a total order (a number and a
	// word compare as strings), so another sort can order such rows differently.
	order := make([]int, len(rows))
	for i := range order {
		order[i] = i
	}
	for i := 1; i < len(order); i++ {
		v := order[i]
		j := i - 1
		for j >= 0 && after(order[j], v) {
			order[j+1] = order[j]
			j--
		}
		order[j+1] = v
	}
	for _, k := range order {
		best := 1
		for s := 2; s <= count; s++ {
			if p.Load[s] < p.Load[best] {
				best = s
			}
		}
		p.Load[best] += p.Weight[k]
		p.Size[best]++
		p.Leg[k] = best
	}
	return p
}

// awkCompare compares two input fields as awk does: as numbers when both look like numbers, else as strings.
func awkCompare(a, b string) int {
	x, aNum := awkFieldNumber(a)
	y, bNum := awkFieldNumber(b)
	switch {
	case !aNum || !bNum:
		return strings.Compare(a, b)
	case x < y:
		return -1
	case x > y:
		return 1
	}
	return 0
}

// awkNumeric is awk's grammar of a field that looks like a number: an optional sign, decimal digits with an optional
// point, an optional exponent. Other forms Go reads as numbers (1_0, 0x10, 0b1, Inf, NaN) are words to awk.
var awkNumeric = regexp.MustCompile(`^[+-]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]+)?$`)

// awkFieldNumber is the value of an input field that looks like a decimal number (white space around it allowed).
func awkFieldNumber(s string) (float64, bool) {
	start, end := 0, len(s)
	for start < end && isSpace(s[start]) {
		start++
	}
	for end > start && isSpace(s[end-1]) {
		end--
	}
	t := s[start:end]
	if !awkNumeric.MatchString(t) {
		return 0, false
	}
	v, err := strconv.ParseFloat(t, 64)
	if errors.Is(err, strconv.ErrRange) {
		return v, true
	}
	return v, err == nil
}

// WriteSlice prints the rows of one leg, in input order, as "<package dir>\t<test>".
func (p Plan) WriteSlice(out io.Writer, leg int) error {
	var b strings.Builder
	for i, r := range p.Rows {
		if p.Leg[i] == leg {
			fmt.Fprintf(&b, "%s\t%s\n", r.Pkg, r.Test)
		}
	}
	_, err := io.WriteString(out, b.String())
	return err
}

// WritePlan prints every row as "<package dir>\t<test>\t<leg>\t<seconds>" in input order, then one
// "#leg\t<leg>\t<rows>\t<seconds>" line per leg; seconds are truncated to whole numbers.
func (p Plan) WritePlan(out io.Writer) error {
	var b strings.Builder
	for i, r := range p.Rows {
		fmt.Fprintf(&b, "%s\t%s\t%d\t%d\n", r.Pkg, r.Test, p.Leg[i], whole(p.Weight[i]))
	}
	for s := 1; s <= p.Count; s++ {
		fmt.Fprintf(&b, "#leg\t%d\t%d\t%d\n", s, p.Size[s], whole(p.Load[s]))
	}
	_, err := io.WriteString(out, b.String())
	return err
}

func whole(v float64) int64 { return int64(math.Trunc(v)) }
