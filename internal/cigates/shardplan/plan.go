// Package shardplan is the Go port of the shard planners of ci/check_go.sh: the longest-processing-time engine of
// ci/go_race_shard.awk (the race legs, the test legs, the auth legs and the split-name cut), ci/go_providersync_race_shard.awk,
// ci/go_race_missing_rows.awk and the go test -json guard ci/go_race_unweighted_slow.awk. Every function is pure: it takes
// the text the awk script read (its -v values, its tables, its input) and returns the bytes the script wrote and its exit
// code, with awk's rules for strings and numbers, so the output is the script's byte for byte (TestShardPlanMatchesTheAwk).
package shardplan

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// Result is what one run of a planner wrote and how it ended.
type Result struct {
	Stdout string
	Stderr string
	Code   int
}

// Table is one file a planner reads: Path as the caller named it ("" = not given) and its text. A missing or unreadable
// file reads as empty, as awk's getline reads it.
type Table struct {
	Path string
	Text string
}

// Config holds the settings of ci/go_race_shard.awk, one field per awk variable, as text: awk reads each as a string
// that may be a number. Shard and Count are read as numbers.
type Config struct {
	Mod      string
	Shard    string
	Count    string
	Defw     string
	Part     string
	Serial   string
	Serialx  string
	Chain    string
	Rserial  string
	Rk       string
	Rcap     string
	Cutkey   string
	Cutparts string
	Cutpart  string
	Restpart string
	Weights  Table
	Solo     Table
	Pin      Table
	Splits   Table
	Tests    Table
	Apart    Table
	Tapart   Table
	LaxTests Table
	// Walls prints the modelled wall of every shard instead of the shard's packages (chain=1 only).
	Walls bool
	// DecimalTests accepts a -tests row of decimal seconds (at most two decimals, at least 0.01): the unrounded v2 shares.
	DecimalTests bool
	// Legs prints what the plans of shards 1..Count print, one after another, from one placement: each item line led by its
	// shard number and a tab, and each shard's WARN lines (chain=0 only; Shard is not read).
	Legs bool
}

const planPrefix = "go_race_shard.awk: "

type item struct {
	path      string
	pidx      int
	nparts    int
	weight    float64
	serial    bool
	solo      bool
	pin       bool
	heavy     bool
	apartPart bool
	tgroup    string
}

type nameKey struct {
	key  string
	name string
}

type planner struct {
	c           Config
	chain       bool
	defw        float64
	w           map[string]float64
	isPin       map[string]bool
	parts       map[string]int
	isTApart    map[string]bool
	trow        map[nameKey]float64
	tname       map[string][]string
	isSolo      map[string]bool
	isHeavy     map[string]bool
	isApartPart map[string]bool
	cutDone     map[string]bool
	mpart       map[nameKey]int
	psum        map[string][]float64
	mtot        map[string]float64
	items       []item
	asg         []int
	legWarn     []strings.Builder
	out         strings.Builder
	errs        strings.Builder
}

// lines splits text into awk records (RS = newline): a final newline ends the last record and starts none.
func lines(text string) []string {
	if text == "" {
		return nil
	}
	out := strings.Split(text, "\n")
	if out[len(out)-1] == "" {
		out = out[:len(out)-1]
	}
	return out
}

// skipRow is the table-row filter of every script: a blank row or a comment, after leading white space.
func skipRow(line string) bool {
	i := 0
	for i < len(line) && isSpace(line[i]) {
		i++
	}
	return i == len(line) || line[i] == '#'
}

// rows is the table's rows, each split at every tab as awk's split(line, f, "\t") splits it.
func rows(t Table) [][]string {
	if t.Path == "" {
		return nil
	}
	var out [][]string
	for _, line := range lines(t.Text) {
		if skipRow(line) {
			continue
		}
		out = append(out, strings.Split(line, "\t"))
	}
	return out
}

func field(f []string, i int) string {
	if i < len(f) {
		return f[i]
	}
	return ""
}

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func allSpace(s string) bool {
	for i := 0; i < len(s); i++ {
		if !isSpace(s[i]) {
			return false
		}
	}
	return true
}

func noSpace(s string) bool {
	return s != "" && !strings.ContainsAny(s, " \t\n\v\f\r")
}

func itoa(i int) string {
	return strconv.Itoa(i)
}

func refusal(prefix string, err error) Result {
	return Result{Stderr: prefix + err.Error() + "\n", Code: 2}
}

// keyOf is the weights key of an import path: "." for the module, the path below it, or the path itself.
func keyOf(mod, pkg string) string {
	if pkg == mod {
		return "."
	}
	if strings.HasPrefix(pkg, mod+"/") {
		return pkg[len(mod)+1:]
	}
	return pkg
}

// Plan is one run of ci/go_race_shard.awk over input (the import paths, one per line; in names mode, c.Cutkey set, the
// test names go test -list printed).
func Plan(c Config, input string) Result {
	p := &planner{c: c, chain: truth(c.Chain)}
	p.w = map[string]float64{}
	p.isPin = map[string]bool{}
	p.parts = map[string]int{}
	p.isTApart = map[string]bool{}
	p.trow = map[nameKey]float64{}
	p.tname = map[string][]string{}
	p.isSolo = map[string]bool{}
	p.isHeavy = map[string]bool{}
	p.isApartPart = map[string]bool{}
	p.cutDone = map[string]bool{}
	p.mpart = map[nameKey]int{}
	p.psum = map[string][]float64{}
	p.mtot = map[string]float64{}
	if err := p.readTables(); err != nil {
		return refusal(planPrefix, err)
	}
	if c.Cutkey != "" {
		if err := p.names(input); err != nil {
			return refusal(planPrefix, err)
		}
		return Result{Stdout: p.out.String()}
	}
	if c.Walls && !p.chain {
		return refusal(planPrefix, errors.New("walls mode needs chain 1: it models the test legs only"))
	}
	if c.Legs && p.chain {
		return refusal(planPrefix, errors.New("legs mode needs chain 0"))
	}
	if err := p.readPlacementTables(); err != nil {
		return refusal(planPrefix, err)
	}
	if err := p.records(input); err != nil {
		return refusal(planPrefix, err)
	}
	p.place()
	return Result{Stdout: p.out.String(), Stderr: p.errs.String()}
}

// Cut is names mode (ci/go_race_shard.awk with cutkey): the part of each listed test name of the split package c.Cutkey.
func Cut(c Config, names string) Result {
	if c.Cutkey == "" {
		return Result{Stderr: planPrefix + "names mode needs cutkey\n", Code: 2}
	}
	return Plan(c, names)
}

// readTables reads the tables the BEGIN block of the script reads before names mode, in its order and with its refusals.
func (p *planner) readTables() error {
	c := p.c
	if p.chain && c.Solo.Path != "" {
		return errors.New("chain=1 takes no solo file")
	}
	for _, f := range rows(c.Weights) {
		p.w[f[0]] = Num(field(f, 1))
		if p.chain && strings.Contains(f[0], "#") {
			return errors.New("part row " + f[0] + " in " + c.Weights.Path + ": part weights are derived from the test rows (tests=), never kept by hand")
		}
	}
	for _, f := range rows(c.Pin) {
		p.isPin[f[0]] = true
	}
	for _, f := range rows(c.Splits) {
		if len(f) != 2 || !allDigits(f[1]) || Num(f[1]) < 2 {
			return errors.New("bad split row: " + strings.Join(f, "\t"))
		}
		if _, ok := p.parts[f[0]]; ok {
			return errors.New("split row repeats " + f[0])
		}
		p.parts[f[0]] = int(Num(f[1]))
	}
	if c.Tapart.Path != "" {
		if !p.chain {
			return errors.New("tapart= is for chain=1 (the test legs) only")
		}
		for _, f := range rows(c.Tapart) {
			if len(f) != 2 || !noSpace(f[0]) || allSpace(f[1]) {
				return errors.New("bad test apart row: " + strings.Join(f, "\t"))
			}
			if p.isTApart[f[0]] {
				return errors.New("test apart row repeats " + f[0])
			}
			p.isTApart[f[0]] = true
		}
	}
	for _, f := range rows(c.Tests) {
		named := len(f) == 3 && (strings.HasPrefix(f[1], "Test") || strings.HasPrefix(f[1], "Example") || strings.HasPrefix(f[1], "Fuzz"))
		if !named || !testRowWeight(f[2], c.DecimalTests) {
			return errors.New("bad test row: " + strings.Join(f, "\t"))
		}
		k := nameKey{f[0], f[1]}
		if _, ok := p.trow[k]; ok {
			return errors.New("test row repeats " + f[0] + " " + f[1])
		}
		if _, ok := p.parts[f[0]]; c.Splits.Path != "" && !ok {
			return errors.New("test row " + f[0] + " " + f[1] + ": " + f[0] + " is no split package (" + c.Splits.Path + ")")
		}
		p.trow[k] = Num(f[2])
		p.tname[f[0]] = append(p.tname[f[0]], f[1])
	}
	return nil
}

// testRowWeight is the -tests weight rule: a whole number of at least 1, or with decimal (the unrounded v2 shares,
// CHAOS-15209 S3c) also digits with one or two decimals, at least 0.01.
func testRowWeight(s string, decimal bool) bool {
	if allDigits(s) && Num(s) >= 1 {
		return true
	}
	whole, frac, ok := strings.Cut(s, ".")
	return decimal && ok && allDigits(whole) && allDigits(frac) && len(frac) <= 2 && Num(s) >= 0.01
}

// readPlacementTables reads the solo and apart tables (after names mode in the script).
func (p *planner) readPlacementTables() error {
	c := p.c
	for _, f := range rows(c.Solo) {
		p.isSolo[f[0]] = true
	}
	for _, f := range rows(c.Apart) {
		if len(f) != 3 || !noSpace(f[1]) || !allDigits(f[2]) || Num(f[2]) < 1 {
			return errors.New("bad apart row: " + strings.Join(f, "\t"))
		}
		v := Num(f[2])
		switch f[0] {
		case "heavy":
			if p.isHeavy[f[1]] {
				return errors.New("apart row repeats heavy " + f[1])
			}
			if _, ok := p.parts[f[1]]; ok {
				return errors.New("apart row: heavy " + f[1] + " is a split package")
			}
			if p.isSolo[f[1]] || p.isPin[f[1]] {
				return errors.New("apart row: heavy " + f[1] + " is solo or pinned")
			}
			if _, ok := p.w[f[1]]; c.Weights.Path != "" && !ok {
				return errors.New("apart row: heavy " + f[1] + " has no race weights row")
			}
			p.isHeavy[f[1]] = true
		case "part":
			n, ok := p.parts[f[1]]
			if !ok || v > float64(n) {
				return errors.New("apart row: part " + NumString(v) + " of " + f[1] + " is no race split part")
			}
			k := f[1] + "#" + NumString(v)
			if p.isApartPart[k] {
				return errors.New("apart row repeats part " + NumString(v) + " of " + f[1])
			}
			p.isApartPart[k] = true
		default:
			return errors.New("bad apart row: " + strings.Join(f, "\t"))
		}
	}
	p.defw = 2
	if c.Defw != "" {
		p.defw = Num(c.Defw)
	}
	return nil
}

// djb2 is the script's hash of a test name: h = h * 33 + byte, mod 2^32, from 5381.
func djb2(name string) uint64 {
	h := uint64(5381)
	for i := 0; i < len(name); i++ {
		h = (h*33 + uint64(name[i])) % 4294967296
	}
	return h
}

// cut places the measured names of key, longest first (ties: name), each on the lightest part (ties: the lowest index).
func (p *planner) cut(key string, np int) {
	if p.cutDone[key] {
		return
	}
	p.cutDone[key] = true
	o := append([]string(nil), p.tname[key]...)
	sort.SliceStable(o, func(a, b int) bool {
		wa := p.trow[nameKey{key, o[a]}]
		wb := p.trow[nameKey{key, o[b]}]
		if wa != wb {
			return wa > wb
		}
		return o[a] < o[b]
	})
	psum := make([]float64, np+1)
	total := 0.0
	for _, name := range o {
		best := 1
		for part := 2; part <= np; part++ {
			if psum[part] < psum[best] {
				best = part
			}
		}
		row := p.trow[nameKey{key, name}]
		p.mpart[nameKey{key, name}] = best
		psum[best] += row
		total += row
	}
	p.psum[key] = psum
	p.mtot[key] = total
}

func (p *planner) partOf(key string, np float64, name string) float64 {
	if part, ok := p.mpart[nameKey{key, name}]; ok {
		return float64(part)
	}
	if p.c.Restpart != "" {
		return Num(p.c.Restpart)
	}
	return math.Mod(float64(djb2(name)), np) + 1
}

// names is names mode: the part of each listed name, or the names of part c.Cutpart.
func (p *planner) names(input string) error {
	c := p.c
	np := Num(c.Cutparts)
	if np < 2 || c.Tests.Path == "" {
		return errors.New("names mode needs cutparts >= 2 and tests")
	}
	if c.Restpart != "" && (!allDigits(c.Restpart) || Num(c.Restpart) < 1 || Num(c.Restpart) > np) {
		return errors.New("restpart must be a part number 1.." + NumString(np) + ", got '" + c.Restpart + "'")
	}
	listed := map[string]bool{}
	var lname []string
	for _, line := range lines(input) {
		if line == "" {
			continue
		}
		listed[line] = true
		lname = append(lname, line)
	}
	p.dropLaxRows(c.Cutkey, listed)
	rowNames := p.tname[c.Cutkey]
	if float64(len(rowNames)) < np {
		return errors.New("split package " + c.Cutkey + " has " + itoa(len(rowNames)) + " test row(s) in " + c.Tests.Path + ", fewer than its " + NumString(np) + " parts")
	}
	for _, name := range rowNames {
		if !listed[name] {
			return errors.New("split package " + c.Cutkey + ": the row of " + name + " in " + c.Tests.Path + " names a test go test -list no longer reports (rename or remove the row)")
		}
	}
	p.cut(c.Cutkey, int(np))
	for _, name := range lname {
		part := p.partOf(c.Cutkey, np, name)
		if c.Cutpart == "" {
			p.out.WriteString(name + "\t" + NumString(part) + "\n")
		} else if part == Num(c.Cutpart) {
			p.out.WriteString(name + "\n")
		}
	}
	return nil
}

// dropLaxRows removes the rows of key that name a test go test -list no longer reports and that c.LaxTests marks as read from
// the shard-weights artifact (weights-effective): a pull request cannot edit an artifact row, so it must not fail the cut. A
// committed row of a gone test stays an error.
func (p *planner) dropLaxRows(key string, listed map[string]bool) {
	lax := map[string]bool{}
	for _, f := range rows(p.c.LaxTests) {
		if len(f) >= 2 && f[0] == key {
			lax[f[1]] = true
		}
	}
	if len(lax) == 0 {
		return
	}
	var kept []string
	for _, name := range p.tname[key] {
		if lax[name] && !listed[name] {
			delete(p.trow, nameKey{key, name})
			continue
		}
		kept = append(kept, name)
	}
	p.tname[key] = kept
}

// records turns every input line (an empty one too, as the script's main rule sees it) into its items: one per package,
// or one per part of a split package.
func (p *planner) records(input string) error {
	c := p.c
	for _, pkg := range lines(input) {
		key := keyOf(c.Mod, pkg)
		np := 1
		if n, ok := p.parts[key]; ok {
			np = n
		}
		if np > 1 && (p.isPin[key] || p.isSolo[key]) {
			return errors.New("split package " + key + " is also pinned or solo")
		}
		for pp := 1; pp <= np; pp++ {
			it := item{path: pkg, nparts: np}
			if np > 1 {
				it.pidx = pp
			}
			it.weight = p.defw
			if v, ok := p.w[key]; ok {
				it.weight = v
			}
			fnp := float64(np)
			if p.chain && np > 1 && c.Tests.Path != "" {
				p.cut(key, np)
				if len(p.tname[key]) < np {
					return errors.New("split package " + key + " has " + itoa(len(p.tname[key])) + " test row(s) in " + c.Tests.Path + ", fewer than its " + itoa(np) + " parts")
				}
				left := it.weight - p.mtot[key]
				if left < 0 {
					left = 0
				}
				q := (left + fnp - 1) / fnp
				it.weight = p.psum[key][pp] + math.Trunc(q)
				if it.weight < 1 {
					it.weight = 1
				}
			} else if np > 1 {
				q := (it.weight + fnp - 1) / fnp
				it.weight = math.Trunc(q)
			}
			if !p.chain && c.Serial != "" && key == c.Serial && Num(c.Serialx) > 0 {
				it.weight = it.weight * Num(c.Serialx)
			}
			it.serial = c.Serial != "" && key == c.Serial
			it.solo = p.isSolo[key]
			it.pin = p.isPin[key] && !p.isSolo[key]
			it.heavy = p.isHeavy[key]
			it.apartPart = np > 1 && p.isApartPart[key+"#"+itoa(pp)]
			if np > 1 && p.isTApart[key] {
				it.tgroup = key
			}
			p.items = append(p.items, it)
		}
	}
	return nil
}

// rwall is the modelled batch wall of a shard whose largest package is m and package sum l, with one more package of x.
func rwall(m, l, x, k float64) float64 {
	v := m
	if x > v {
		v = x
	}
	b := (l + x) / k
	if b > v {
		return b
	}
	return v
}

// wall2 is twice the modelled wall of a test shard with x more rest weight: max(2 * chain, rest + x) + 2 * serial.
func wall2(cl, rl, sl, x float64) float64 {
	r := rl + x
	if 2*cl > r {
		r = 2 * cl
	}
	return r + 2*sl
}

func movable(it item) bool {
	return it.nparts > 1 && !it.serial && !it.pin && it.tgroup == ""
}

// rebalance is tapartRebalance: while moving one unlisted split part off the most loaded shard, or swapping it with a
// lighter one, lowers the higher load of the two shards, the best such move is made.
func rebalance(items []item, order, asg []int, cl, sl []float64, count int) {
	for {
		s := 1
		for t := 2; t <= count; t++ {
			if cl[t]+sl[t] > cl[s]+sl[s] {
				s = t
			}
		}
		bm := cl[s] + sl[s]
		bi, bj, bt := -1, -1, 0
		for _, i := range order {
			if asg[i] != s || !movable(items[i]) {
				continue
			}
			for t := 1; t <= count; t++ {
				if t == s {
					continue
				}
				for oj := -1; oj < len(order); oj++ {
					j := -1
					if oj >= 0 {
						j = order[oj]
					}
					if j >= 0 && (asg[j] != t || !movable(items[j])) {
						continue
					}
					d := items[i].weight
					if j >= 0 {
						d = items[i].weight - items[j].weight
					}
					if d <= 0 {
						continue
					}
					from := cl[s] + sl[s] - d
					to := cl[t] + sl[t] + d
					nm := to
					if from > to {
						nm = from
					}
					if nm < bm {
						bm = nm
						bi = i
						bt = t
						bj = j
					}
				}
			}
		}
		if bi < 0 {
			return
		}
		cl[s] -= items[bi].weight
		cl[bt] += items[bi].weight
		asg[bi] = bt
		if bj >= 0 {
			cl[bt] -= items[bj].weight
			cl[s] += items[bj].weight
			asg[bj] = s
		}
	}
}

// place is the END block: the order, the passes of the mode, and the print of the shard's items.
func (p *planner) place() {
	c := p.c
	items := p.items
	n := len(items)
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(a, b int) bool {
		x := items[order[a]]
		y := items[order[b]]
		if x.weight != y.weight {
			return x.weight > y.weight
		}
		if x.path != y.path {
			return x.path < y.path
		}
		return x.pidx < y.pidx
	})
	count := int(Num(c.Count))
	if count < 0 {
		count = 0
	}
	shard := Num(c.Shard)
	shardText := strconv.Itoa(int(shard))
	size := count + 2
	load := make([]float64, size)
	keep := make([]bool, n)
	asg := make([]int, n)
	if c.Legs {
		p.legWarn = make([]strings.Builder, size)
	}
	isShard := func(s int) bool {
		return c.Legs || float64(s) == shard
	}
	lightest := func() int {
		best := 1
		for s := 2; s <= count; s++ {
			if load[s] < load[best] {
				best = s
			}
		}
		return best
	}
	rserial := truth(c.Rserial)
	if p.chain {
		p.placeChain(order, keep, count, size, isShard, shardText)
		if c.Walls {
			p.writeWalls(count, size)
			return
		}
	}
	for ppass := 0; ppass <= 1 && !p.chain; ppass++ {
		for _, k := range order {
			it := items[k]
			serial := 0
			if it.serial {
				serial = 1
			}
			if !it.pin || serial != ppass {
				continue
			}
			best := lightest()
			load[best] += it.weight
			asg[k] = best
			if isShard(best) {
				keep[k] = true
			}
		}
	}
	if rserial && !p.chain {
		p.placeRace(order, keep, asg, load, count, size, isShard, shardText)
	}
	for pass := 1; pass <= 2 && !p.chain && !rserial; pass++ {
		for _, k := range order {
			it := items[k]
			if it.pin || it.solo != (pass == 1) {
				continue
			}
			best := lightest()
			load[best] += it.weight
			asg[k] = best
			if isShard(best) {
				keep[k] = true
			}
		}
	}
	if c.Legs {
		for leg := 1; leg <= count; leg++ {
			p.errs.WriteString(p.legWarn[leg].String())
			for _, k := range order {
				if asg[k] == leg && (c.Part == "solo") == items[k].solo {
					p.out.WriteString(itoa(leg) + "\t")
					p.writeItem(items[k])
				}
			}
		}
		return
	}
	for _, k := range order {
		it := items[k]
		if !keep[k] || (c.Part == "solo") != it.solo {
			continue
		}
		p.writeItem(it)
	}
}

// writeItem prints one planned item: its import path, and for a part of a split package the part and the number of parts.
func (p *planner) writeItem(it item) {
	if it.pidx > 0 {
		p.out.WriteString(it.path + "\t" + itoa(it.pidx) + "\t" + itoa(it.nparts) + "\n")
	} else {
		p.out.WriteString(it.path + "\n")
	}
}

// placeChain is the chain=1 placement of the test legs (five passes, the tapart rule and its rebalance). The parts of the
// tapart packages go before the other chain items (CHAOS-15354): placed in weight order, the last listed package could find
// only the shard of a heavy item free of a group and chain all of its parts there.
func (p *planner) placeChain(order []int, keep []bool, count, size int, isShard func(int) bool, shardText string) {
	items := p.items
	cl := make([]float64, size)
	rl := make([]float64, size)
	sl := make([]float64, size)
	gOn := make([]string, size)
	asg := make([]int, len(items))
	gWant := map[string]bool{}
	gStarted := map[string]bool{}
	gLeft := 0
	for _, it := range items {
		if it.tgroup != "" && !gWant[it.tgroup] {
			gWant[it.tgroup] = true
			gLeft++
		}
	}
	gN := gLeft
	for cpass := 1; cpass <= 5; cpass++ {
		if cpass == 5 && gN > 0 {
			rebalance(items, order, asg, cl, sl, count)
		}
		for _, k := range order {
			it := items[k]
			onChain := it.nparts > 1 || it.serial
			want := 5
			switch {
			case it.pin && !onChain:
				want = 1
			case it.pin && onChain:
				want = 2
			case onChain && it.tgroup != "":
				want = 3
			case onChain:
				want = 4
			}
			if want != cpass {
				continue
			}
			best := 1
			switch {
			case onChain && it.tgroup != "":
				g := it.tgroup
				if !gStarted[g] {
					gLeft--
				}
				gFree := 0
				for s := 1; s <= count; s++ {
					if gOn[s] == "" {
						gFree++
					}
				}
				gAny := false
				okS := make([]bool, size)
				for s := 1; s <= count; s++ {
					okS[s] = gOn[s] == g || (gOn[s] == "" && (!gStarted[g] || gFree > gLeft))
					if okS[s] {
						gAny = true
					}
				}
				if !gAny {
					for s := 1; s <= count; s++ {
						okS[s] = true
					}
				}
				best = 0
				for s := 1; s <= count; s++ {
					if okS[s] && (best == 0 || cl[s]+sl[s] < cl[best]+sl[best]) {
						best = s
					}
				}
				if !gAny && isShard(best) {
					p.errs.WriteString(fmt.Sprintf("WARN test plan: %s part %d/%d beside another apart package on leg %s/%d\n", it.path, it.pidx, it.nparts, shardText, count))
				}
				gStarted[g] = true
				if gOn[best] == "" {
					gOn[best] = g
				}
				if it.serial {
					sl[best] += it.weight
				} else {
					cl[best] += it.weight
				}
			case onChain:
				for s := 2; s <= count; s++ {
					if cl[s]+sl[s] < cl[best]+sl[best] {
						best = s
					}
				}
				if it.serial {
					sl[best] += it.weight
				} else {
					cl[best] += it.weight
				}
			default:
				top := 0.0
				for s := 1; s <= count; s++ {
					if v := wall2(cl[s], rl[s], sl[s], 0); v > top {
						top = v
					}
				}
				best = 0
				for s := 1; s <= count; s++ {
					if wall2(cl[s], rl[s], sl[s], it.weight) <= top && (best == 0 || rl[s] < rl[best]) {
						best = s
					}
				}
				if best == 0 {
					best = 1
					for s := 2; s <= count; s++ {
						ws := wall2(cl[s], rl[s], sl[s], it.weight)
						wb := wall2(cl[best], rl[best], sl[best], it.weight)
						if ws < wb || (ws == wb && rl[s] < rl[best]) {
							best = s
						}
					}
				}
				rl[best] += it.weight
			}
			asg[k] = best
		}
	}
	for k := range items {
		if isShard(asg[k]) {
			keep[k] = true
		}
	}
	p.asg = asg
}

// writeWalls prints "shard<TAB>seconds" for every shard of the chain placement: the modelled wall wall2 / 2 of the items
// placeChain assigned to it (CHAOS-15209 S3c).
func (p *planner) writeWalls(count, size int) {
	cl := make([]float64, size)
	rl := make([]float64, size)
	sl := make([]float64, size)
	for k, it := range p.items {
		s := p.asg[k]
		switch {
		case it.serial:
			sl[s] += it.weight
		case it.nparts > 1:
			cl[s] += it.weight
		default:
			rl[s] += it.weight
		}
	}
	for s := 1; s <= count; s++ {
		w := wall2(cl[s], rl[s], sl[s], 0) / 2
		p.out.WriteString(itoa(s) + "\t" + strconv.FormatFloat(w, 'f', -1, 64) + "\n")
	}
}

// placeRace is the rserial=1 placement of the race legs: parts and solo packages, then the heavy packages, then the rest.
func (p *planner) placeRace(order []int, keep []bool, asg []int, load []float64, count, size int, isShard func(int) bool, shardText string) {
	items := p.items
	rk := 3.5
	if v := Num(p.c.Rk); v > 0 {
		rk = v
	}
	rcap := Num(p.c.Rcap)
	mx := make([]float64, size)
	ser := make([]float64, size)
	heavyOn := make([]bool, size)
	partOn := make([]bool, size)
	for pass := 1; pass <= 3; pass++ {
		for _, k := range order {
			it := items[k]
			if it.pin {
				continue
			}
			isSer := it.solo || it.nparts > 1
			want := 3
			if isSer {
				want = 1
			} else if it.heavy {
				want = 2
			}
			if want != pass {
				continue
			}
			capOk := make([]bool, size)
			fits := false
			for s := 1; s <= count; s++ {
				total := load[s] + ser[s] + it.weight
				capOk[s] = rcap <= 0 || total <= rcap
				if capOk[s] {
					fits = true
				}
			}
			if !fits {
				for s := 1; s <= count; s++ {
					capOk[s] = true
				}
			}
			apartOk := true
			allowed := make([]bool, size)
			if pass == 2 {
				apartOk = false
				for s := 1; s <= count; s++ {
					if capOk[s] && !heavyOn[s] && !partOn[s] {
						apartOk = true
					}
				}
				for s := 1; s <= count; s++ {
					allowed[s] = capOk[s] && (!apartOk || (!heavyOn[s] && !partOn[s]))
				}
			} else {
				copy(allowed, capOk)
			}
			best := 0
			if isSer {
				for s := 1; s <= count; s++ {
					if capOk[s] && (best == 0 || mx[s]+ser[s] < mx[best]+ser[best]) {
						best = s
					}
				}
				ser[best] += it.weight
				if it.apartPart {
					partOn[best] = true
				}
			} else {
				for s := 1; s <= count; s++ {
					if !allowed[s] {
						continue
					}
					if best == 0 {
						best = s
						continue
					}
					a := rwall(mx[s], load[s], it.weight, rk) + ser[s]
					b := rwall(mx[best], load[best], it.weight, rk) + ser[best]
					if a < b || (a == b && load[s] < load[best]) {
						best = s
					}
				}
				if it.weight > mx[best] {
					mx[best] = it.weight
				}
				load[best] += it.weight
				if it.heavy {
					heavyOn[best] = true
				}
			}
			asg[k] = best
			if !isShard(best) {
				continue
			}
			keep[k] = true
			warn, legText := &p.errs, shardText
			if p.c.Legs {
				warn, legText = &p.legWarn[best], itoa(best)
			}
			if !fits {
				part := ""
				if it.pidx > 0 {
					part = " part " + itoa(it.pidx) + "/" + itoa(it.nparts)
				}
				warn.WriteString("WARN race plan: " + it.path + part + " over the leg weight cap on leg " + legText + "/" + itoa(count) + "\n")
			}
			if !apartOk {
				warn.WriteString("WARN race plan: " + it.path + " heavy, no leg without a heavy package or a listed part, on leg " + legText + "/" + itoa(count) + "\n")
			}
		}
	}
}
