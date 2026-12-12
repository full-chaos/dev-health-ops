package shardplan

import (
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// IntegrationTargets are the name-partitioned targets of ci/check_go.sh that the integration matrix lists before its packages
// legs, in the order of its split_targets array.
var IntegrationTargets = []string{"providersync", "daily", "workerservice", "queryapiserver", "remaining"}

const integrationManifestHead = "integration shard manifest "

// IntegrationManifestSource is what DEV_HEALTH_GO_INTEGRATION_SHARD_MANIFEST names: a directory (Dir; Files are its *.tsv files
// in byte order, dot files left out, each with the path the bash glob gives it), a regular file (Found; Files holds it) or
// neither.
type IntegrationManifestSource struct {
	Path  string
	Dir   bool
	Found bool
	Files []Table
}

// IntegrationManifest is the manifest as load_integration_shard_manifest of ci/check_go.sh read it before CHAOS-15236: the
// shards row, a weight per package key, the split-by-test parts of a package and the measured seconds of its test rows
// (key, then test name).
type IntegrationManifest struct {
	Shards       int64
	Weights      map[string]int64
	SplitParts   map[string]int64
	SplitSeconds map[string]map[string]int64
}

func isTestRowKey(key string) bool {
	for _, prefix := range []string{"Test", "Fuzz", "Example"} {
		if rest, ok := strings.CutPrefix(key, prefix); ok {
			for i := 0; i < len(rest); i++ {
				c := rest[i]
				if c != '_' && !('a' <= c && c <= 'z') && !('A' <= c && c <= 'Z') && !('0' <= c && c <= '9') {
					return false
				}
			}
			return true
		}
	}
	return false
}

// ReadIntegrationManifest is load_integration_shard_manifest and load_integration_shard_manifest_file. Known differences,
// failure only (pm ruling on CHAOS-15236): a value with a leading zero or past int64 is refused with the non-numeric text
// (the bash breaks later in its arithmetic); in a single file a test row is read in ASCII (the bash reads [A-Za-z] in the host
// locale; the directory form runs under LC_ALL=C).
func ReadIntegrationManifest(src IntegrationManifestSource) (IntegrationManifest, Result) {
	m := IntegrationManifest{Weights: map[string]int64{}, SplitParts: map[string]int64{}, SplitSeconds: map[string]map[string]int64{}}
	if src.Dir {
		if len(src.Files) == 0 {
			return m, dieResult("", integrationManifestHead+"directory has no *.tsv files: "+src.Path)
		}
	} else if !src.Found {
		return m, dieResult("", integrationManifestHead+"not found: "+src.Path)
	}
	seenShards := false
	for _, f := range src.Files {
		if r := m.readFile(f, src.Dir, &seenShards); r.Code != 0 {
			return m, r
		}
	}
	if !seenShards {
		return m, dieResult("", integrationManifestHead+"must declare one 'shards' row")
	}
	if m.Shards < 2 {
		return m, dieResult("", integrationManifestHead+"must declare at least two shards")
	}
	return m, Result{}
}

func (m *IntegrationManifest) readFile(f Table, asDir bool, seenShards *bool) Result {
	base := f.Path[strings.LastIndex(f.Path, "/")+1:]
	fileKey := ""
	packageRows := 0
	for i, line := range readLines(f.Text) {
		at := integrationManifestHead + f.Path + ":" + strconv.Itoa(i+1)
		key, value, extra := ifsWhite(line)
		if key == "" || strings.HasPrefix(key, "#") {
			continue
		}
		if extra != "" {
			return dieResult("", at+" must contain exactly two fields")
		}
		n, bad := manifestValue(value)
		switch bad {
		case "non-numeric":
			return dieResult("", at+" has non-numeric value '"+value+"'")
		case "positive":
			return dieResult("", at+" values must be positive")
		}
		switch {
		case key == "shards":
			if asDir && base != "_shards.tsv" {
				return dieResult("", at+": the 'shards' row belongs in _shards.tsv")
			}
			if *seenShards {
				return dieResult("", integrationManifestHead+"declares 'shards' more than once")
			}
			*seenShards = true
			m.Shards = n
		case key == "split-by-test" || isTestRowKey(key):
			if asDir && base == "_shards.tsv" {
				return dieResult("", at+": _shards.tsv holds only the 'shards' row")
			}
			if fileKey == "" {
				return dieResult("", at+": a '"+key+"' row belongs below its package row")
			}
			if key == "split-by-test" {
				if n < 2 {
					return dieResult("", at+": split-by-test needs at least 2 parts, got '"+value+"'")
				}
				if _, dup := m.SplitParts[fileKey]; dup {
					return dieResult("", at+": split-by-test more than once for '"+fileKey+"'")
				}
				m.SplitParts[fileKey] = n
				continue
			}
			if _, ok := m.SplitParts[fileKey]; !ok {
				return dieResult("", at+": test rows need a split-by-test row above them")
			}
			if _, dup := m.SplitSeconds[fileKey][key]; dup {
				return dieResult("", at+": test '"+key+"' more than once for '"+fileKey+"'")
			}
			if m.SplitSeconds[fileKey] == nil {
				m.SplitSeconds[fileKey] = map[string]int64{}
			}
			m.SplitSeconds[fileKey][key] = n
		default:
			if asDir {
				if base == "_shards.tsv" {
					return dieResult("", at+": _shards.tsv holds only the 'shards' row")
				}
				want := strings.ReplaceAll(key, "/", "__") + ".tsv"
				if base != want {
					return dieResult("", at+": the row for '"+key+"' must live in "+want)
				}
				packageRows++
				if packageRows != 1 {
					return dieResult("", at+": one package row per file")
				}
			}
			if _, dup := m.Weights[key]; dup {
				return dieResult("", integrationManifestHead+"lists '"+key+"' more than once")
			}
			m.Weights[key] = n
			fileKey = key
		}
	}
	if asDir && base != "_shards.tsv" && packageRows == 0 {
		return dieResult("", integrationManifestHead+f.Path+" holds no package row")
	}
	return Result{}
}

// IntegrationPackage is one discovered integration package: its module directory and its "./dir" in that module.
type IntegrationPackage struct {
	Module string
	Pkg    string
}

// Key is the manifest key of the package: the module directory and the package below it, with a leading "./" taken off.
func (p IntegrationPackage) Key() string {
	return strings.TrimPrefix(p.Module+"/"+strings.TrimPrefix(p.Pkg, "./"), "./")
}

// IntegrationSetup is what the planner reads besides the manifest: the discovered packages in discovery order, the keys of
// INTEGRATION_DENYLIST, INTEGRATION_ISOLATED_PACKAGE_KEYS as the bash holds it (words with a space at each end) and the key
// of each of the IntegrationTargets.
type IntegrationSetup struct {
	Manifest IntegrationManifest
	Packages []IntegrationPackage
	Denied   []string
	Isolated string
	Targets  map[string]string
}

func (s IntegrationSetup) isolated(key string) bool {
	return strings.Contains(s.Isolated, " "+key+" ")
}

func (s IntegrationSetup) isTarget(key string) bool {
	for _, k := range s.Targets {
		if k == key {
			return true
		}
	}
	return false
}

// splitPackages are the discovered packages that have a split-by-test row, module by module in byte order and in discovery
// order inside a module: the order plan_integration_split_units discovers and plans them in.
func (s IntegrationSetup) splitPackages() []IntegrationPackage {
	byModule := map[string][]IntegrationPackage{}
	for _, p := range s.Packages {
		if _, ok := s.Manifest.SplitParts[p.Key()]; ok {
			byModule[p.Module] = append(byModule[p.Module], p)
		}
	}
	var out []IntegrationPackage
	for _, module := range slices.Sorted(maps.Keys(byModule)) {
		out = append(out, byModule[module]...)
	}
	return out
}

// IntegrationCheck is the first half of plan_integration_shards and of plan_integration_split_units: the manifest and the
// discovered packages must be the same set, the isolated keys must be discovered, the shard count must not pass the package
// count, and a split-by-test package must be discovered, must not run as its own test shards and must not be isolated. It
// returns the split packages (the ones whose tests the caller discovers next). Known difference, failure only: the bash names
// the first manifest key it finds in hash order; this names the first in byte order.
func IntegrationCheck(s IntegrationSetup) ([]IntegrationPackage, Result) {
	m := s.Manifest
	denied := map[string]bool{}
	for _, k := range s.Denied {
		denied[k] = true
	}
	discovered := map[string]bool{}
	runnable := 0
	for _, p := range s.Packages {
		key := p.Key()
		if denied[key] {
			continue
		}
		discovered[key] = true
		runnable++
		if _, ok := m.Weights[key]; !ok {
			return nil, dieResult("", integrationManifestHead+"is missing discovered package '"+key+"'")
		}
	}
	for _, key := range slices.Sorted(maps.Keys(m.Weights)) {
		if !discovered[key] {
			return nil, dieResult("", integrationManifestHead+"names undiscovered or denylisted package '"+key+"'")
		}
	}
	for _, key := range strings.FieldsFunc(s.Isolated, func(r rune) bool { return r == ' ' || r == '\t' || r == '\n' }) {
		if !discovered[key] {
			return nil, dieResult("", "isolated integration package '"+key+"' matches no discovered package")
		}
	}
	if len(m.Weights) != runnable {
		return nil, dieResult("", "integration shard manifest/package count mismatch after equality validation")
	}
	if m.Shards > int64(runnable) {
		return nil, dieResult("", integrationManifestHead+"declares more shards than runnable packages")
	}
	found := map[string]bool{}
	for _, p := range s.Packages {
		found[p.Key()] = true
	}
	for _, key := range slices.Sorted(maps.Keys(m.SplitParts)) {
		switch {
		case !found[key]:
			return nil, dieResult("", "split-by-test package '"+key+"' matches no discovered integration package")
		case s.isTarget(key):
			return nil, dieResult("", "split-by-test package '"+key+"' already runs as its own test shards")
		case s.isolated(key):
			return nil, dieResult("", "split-by-test package '"+key+"' is an isolated package")
		}
	}
	return s.splitPackages(), Result{}
}

// IntegrationState is the plan the runners and the matrix read: the shard count, the manifest weights, the shard of each whole
// package, the count of non-target packages of each shard, the target keys, and for each split-by-test package its parts, its
// names (byte order, no duplicate), the shard of each name, its shards in the order they were opened and its weight in each.
type IntegrationState struct {
	Count       int
	Weights     map[string]int64
	ByKey       map[string]int
	NonProvider map[int]int
	Targets     map[string]string
	SplitParts  map[string]int64
	SplitNames  map[string][]string
	UnitShard   map[string]map[string]int
	SplitShards map[string][]int
	SplitWeight map[string]map[int]int64
}

const integrationStateFrame = "integration-plan-state\t1"

func newIntegrationState() IntegrationState {
	var st IntegrationState
	st.Weights = map[string]int64{}
	st.ByKey = map[string]int{}
	st.NonProvider = map[int]int{}
	st.Targets = map[string]string{}
	st.SplitParts = map[string]int64{}
	st.SplitNames = map[string][]string{}
	st.UnitShard = map[string]map[string]int{}
	st.SplitShards = map[string][]int{}
	st.SplitWeight = map[string]map[int]int64{}
	return st
}

// String is the state file: a frame line, then one tab-separated row per fact, in byte order within each kind.
func (st IntegrationState) String() string {
	var b strings.Builder
	b.WriteString(integrationStateFrame + "\n")
	fmt.Fprintf(&b, "shards\t%d\n", st.Count)
	for _, t := range slices.Sorted(maps.Keys(st.Targets)) {
		fmt.Fprintf(&b, "target\t%s\t%s\n", t, st.Targets[t])
	}
	for _, k := range slices.Sorted(maps.Keys(st.Weights)) {
		fmt.Fprintf(&b, "weight\t%s\t%d\n", k, st.Weights[k])
	}
	for _, k := range slices.Sorted(maps.Keys(st.ByKey)) {
		fmt.Fprintf(&b, "by\t%s\t%d\n", k, st.ByKey[k])
	}
	for _, s := range slices.Sorted(maps.Keys(st.NonProvider)) {
		fmt.Fprintf(&b, "nonprovider\t%d\t%d\n", s, st.NonProvider[s])
	}
	for _, k := range slices.Sorted(maps.Keys(st.SplitParts)) {
		fmt.Fprintf(&b, "split\t%s\t%d\n", k, st.SplitParts[k])
		for _, name := range st.SplitNames[k] {
			fmt.Fprintf(&b, "name\t%s\t%s\t%d\n", k, name, st.UnitShard[k][name])
		}
		var shards []string
		for _, s := range st.SplitShards[k] {
			shards = append(shards, strconv.Itoa(s))
		}
		fmt.Fprintf(&b, "shardsof\t%s\t%s\n", k, strings.Join(shards, " "))
		for _, s := range slices.Sorted(maps.Keys(st.SplitWeight[k])) {
			fmt.Fprintf(&b, "splitweight\t%s\t%d\t%d\n", k, s, st.SplitWeight[k][s])
		}
	}
	return b.String()
}

// ParseIntegrationState reads what String wrote.
func ParseIntegrationState(text string) (IntegrationState, error) {
	st := newIntegrationState()
	rows := lines(text)
	if len(rows) == 0 || rows[0] != integrationStateFrame {
		return st, fmt.Errorf("the state file does not start with %q", integrationStateFrame)
	}
	for i, row := range rows[1:] {
		f := strings.Split(row, "\t")
		bad := fmt.Errorf("state row %d is not one of the planner's rows: %q", i+2, row)
		num := func(s string) (int64, bool) {
			n, err := strconv.ParseInt(s, 10, 64)
			return n, err == nil
		}
		idx := func(s string) (int, bool) {
			n, err := strconv.Atoi(s)
			return n, err == nil
		}
		switch {
		case f[0] == "shards" && len(f) == 2:
			n, ok := idx(f[1])
			if !ok {
				return st, bad
			}
			st.Count = n
		case f[0] == "target" && len(f) == 3:
			st.Targets[f[1]] = f[2]
		case f[0] == "weight" && len(f) == 3:
			n, ok := num(f[2])
			if !ok {
				return st, bad
			}
			st.Weights[f[1]] = n
		case f[0] == "by" && len(f) == 3:
			n, ok := idx(f[2])
			if !ok {
				return st, bad
			}
			st.ByKey[f[1]] = n
		case f[0] == "nonprovider" && len(f) == 3:
			s, ok1 := idx(f[1])
			n, ok2 := idx(f[2])
			if !ok1 || !ok2 {
				return st, bad
			}
			st.NonProvider[s] = n
		case f[0] == "split" && len(f) == 3:
			n, ok := num(f[2])
			if !ok {
				return st, bad
			}
			st.SplitParts[f[1]] = n
		case f[0] == "name" && len(f) == 4:
			n, ok := idx(f[3])
			if !ok {
				return st, bad
			}
			st.SplitNames[f[1]] = append(st.SplitNames[f[1]], f[2])
			if st.UnitShard[f[1]] == nil {
				st.UnitShard[f[1]] = map[string]int{}
			}
			st.UnitShard[f[1]][f[2]] = n
		case f[0] == "shardsof" && len(f) == 3:
			for _, w := range strings.Fields(f[2]) {
				n, ok := idx(w)
				if !ok {
					return st, bad
				}
				st.SplitShards[f[1]] = append(st.SplitShards[f[1]], n)
			}
		case f[0] == "splitweight" && len(f) == 4:
			s, ok1 := idx(f[2])
			n, ok2 := num(f[3])
			if !ok1 || !ok2 {
				return st, bad
			}
			if st.SplitWeight[f[1]] == nil {
				st.SplitWeight[f[1]] = map[int]int64{}
			}
			st.SplitWeight[f[1]][s] = n
		default:
			return st, bad
		}
	}
	return st, nil
}

// cleanNames are the names of one split package as the bash makes them: no empty line, byte order, no duplicate.
func cleanNames(raw []string) []string {
	var out []string
	for _, n := range raw {
		if n != "" {
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return slices.Compact(out)
}

type integrationRow struct {
	weight int64
	key    string
	part   int
}

func (r integrationRow) partText() string {
	if r.part == 0 {
		return ""
	}
	return "#" + strconv.Itoa(r.part)
}

// IntegrationPlan is the second half of plan_integration_shards and plan_integration_split_units, after IntegrationCheck
// passed: names holds, for each split package, the names the caller discovered (the integration-tagged ones, and the untagged
// ones too when the package has a tag-only hook), in discovery order. It cuts each split package into its parts, places the
// parts and the whole packages longest first on the lightest open shard, checks that every name sits in a shard and prints
// the plan; the state is what the runners and the matrix read. Known difference, failure only: with two stale test rows or
// more in one split package the bash names the first in hash order; this names the first in byte order. Another: the bash
// discovers and checks module by module; the caller discovers every module first.
func IntegrationPlan(s IntegrationSetup, names map[string][]string) (Result, IntegrationState) {
	m := s.Manifest
	if m.Shards < 0 || m.Shards > math.MaxInt32 {
		return dieResult("", integrationManifestHead+"declares more shards than runnable packages"), newIntegrationState()
	}
	count := int(m.Shards)
	st := newIntegrationState()
	st.Count, st.Weights, st.Targets, st.SplitParts = count, m.Weights, s.Targets, m.SplitParts
	denied := map[string]bool{}
	for _, k := range s.Denied {
		denied[k] = true
	}
	runnable := 0
	for _, p := range s.Packages {
		if !denied[p.Key()] {
			runnable++
		}
	}
	for _, p := range s.splitPackages() {
		key := p.Key()
		list := cleanNames(names[key])
		if len(list) == 0 {
			return dieResult("", "split-by-test package '"+key+"' selects no test"), st
		}
		st.SplitNames[key] = list
	}
	var out strings.Builder
	n := strconv.Itoa
	partOf := map[string]map[string]int{}
	var rows []integrationRow
	for _, key := range slices.Sorted(maps.Keys(m.SplitParts)) {
		list := st.SplitNames[key]
		here := map[string]bool{}
		var measured int64
		unmeasured := 0
		for _, name := range list {
			here[name] = true
			if v, ok := m.SplitSeconds[key][name]; ok {
				measured += v
			} else {
				unmeasured++
			}
		}
		for _, name := range slices.Sorted(maps.Keys(m.SplitSeconds[key])) {
			if !here[name] {
				return dieResult(out.String(), integrationManifestHead[:len(integrationManifestHead)-1]+": '"+key+"' has a test row for '"+name+"', which its shards do not run"), st
			}
		}
		parts := m.SplitParts[key]
		if parts > int64(len(list)) {
			return dieResult(out.String(), "split-by-test package '"+key+"' declares "+strconv.FormatInt(parts, 10)+" parts but its shards run "+n(len(list))+" test(s)"), st
		}
		weight := m.Weights[key]
		left := weight - measured
		share := int64(1)
		if unmeasured > 0 && left > int64(unmeasured) {
			share = (left + int64(unmeasured) - 1) / int64(unmeasured)
		}
		weightOf := func(name string) int64 {
			if v, ok := m.SplitSeconds[key][name]; ok {
				return v
			}
			return share
		}
		order := slices.Clone(list)
		sort.SliceStable(order, func(i, j int) bool {
			if weightOf(order[i]) != weightOf(order[j]) {
				return weightOf(order[i]) > weightOf(order[j])
			}
			return order[i] < order[j]
		})
		total := make([]int64, parts+1)
		partOf[key] = map[string]int{}
		for _, name := range order {
			best := 1
			for part := 2; int64(part) <= parts; part++ {
				if total[part] < total[best] {
					best = part
				}
			}
			partOf[key][name] = best
			total[best] += weightOf(name)
		}
		out.WriteString("integration split package " + key + ": " + n(len(list)) + " test(s) in " + strconv.FormatInt(parts, 10) + " part(s), " +
			n(len(list)-unmeasured) + " measured, weight " + strconv.FormatInt(weight, 10) + "s, unmeasured test weight " + strconv.FormatInt(share, 10) + "s\n")
		for part := 1; int64(part) <= parts; part++ {
			rows = append(rows, integrationRow{total[part], key, part})
		}
	}
	for _, key := range slices.Sorted(maps.Keys(m.Weights)) {
		if _, split := m.SplitParts[key]; !split {
			rows = append(rows, integrationRow{m.Weights[key], key, 0})
		}
	}
	sort.SliceStable(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if a.weight != b.weight {
			return a.weight > b.weight
		}
		if a.key != b.key {
			return a.key < b.key
		}
		return a.partText() < b.partText()
	})
	totals := make([]int64, count+1)
	pkgCounts := make([]int, count+1)
	closed := map[int]bool{}
	for _, r := range rows {
		selected := 0
		var selectedTotal int64
		if r.part > 0 {
			for shard := 1; shard <= count; shard++ {
				if closed[shard] || slices.Contains(st.SplitShards[r.key], shard) {
					continue
				}
				if selected == 0 || totals[shard] < selectedTotal {
					selected, selectedTotal = shard, totals[shard]
				}
			}
			if selected == 0 {
				return dieResult(out.String(), "integration shard plan has no shard left for '"+r.key+"' part "+n(r.part)), st
			}
			for _, name := range st.SplitNames[r.key] {
				if partOf[r.key][name] == r.part {
					if st.UnitShard[r.key] == nil {
						st.UnitShard[r.key] = map[string]int{}
					}
					st.UnitShard[r.key][name] = selected
				}
			}
			totals[selected] += r.weight
			if !slices.Contains(st.SplitShards[r.key], selected) {
				st.SplitShards[r.key] = append(st.SplitShards[r.key], selected)
				pkgCounts[selected]++
				st.NonProvider[selected]++
			}
			if st.SplitWeight[r.key] == nil {
				st.SplitWeight[r.key] = map[int]int64{}
			}
			st.SplitWeight[r.key][selected] += r.weight
			continue
		}
		isolated := s.isolated(r.key)
		for shard := 1; shard <= count; shard++ {
			if closed[shard] || (isolated && pkgCounts[shard] != 0) {
				continue
			}
			if selected == 0 || totals[shard] < selectedTotal {
				selected, selectedTotal = shard, totals[shard]
			}
		}
		if selected == 0 {
			return dieResult(out.String(), "integration shard plan has no shard left for '"+r.key+"'"), st
		}
		if isolated {
			closed[selected] = true
		}
		st.ByKey[r.key] = selected
		totals[selected] += r.weight
		pkgCounts[selected]++
		if !s.isTarget(r.key) {
			st.NonProvider[selected]++
		}
	}
	for _, key := range slices.Sorted(maps.Keys(m.SplitParts)) {
		placed := 0
		for _, name := range st.SplitNames[key] {
			shard := st.UnitShard[key][name]
			if shard < 1 || shard > count {
				return dieResult(out.String(), "integration shard plan placed no shard for '"+key+"' test '"+name+"'"), st
			}
			if !slices.Contains(st.SplitShards[key], shard) {
				return dieResult(out.String(), "integration shard plan lost shard "+n(shard)+" of '"+key+"'"), st
			}
			placed++
		}
		if placed == 0 {
			return dieResult(out.String(), "integration shard plan placed no test of split-by-test package '"+key+"'"), st
		}
	}
	out.WriteString("integration shard plan: " + n(count) + " shard(s), " + n(runnable) + " package(s)\n")
	for shard := 1; shard <= count; shard++ {
		out.WriteString("integration shard " + n(shard) + ": estimated " + strconv.FormatInt(totals[shard], 10) + "s, " + n(pkgCounts[shard]) + " package(s)\n")
		for _, p := range s.Packages {
			key := p.Key()
			if st.ByKey[key] == shard {
				out.WriteString("  SHARD " + n(shard) + " " + key + " weight=" + strconv.FormatInt(m.Weights[key], 10) + "s\n")
			}
			if slices.Contains(st.SplitShards[key], shard) {
				out.WriteString("  SHARD-SPLIT-PACKAGE " + n(shard) + " " + key + " weight=" + strconv.FormatInt(st.SplitWeight[key][shard], 10) + "s\n")
				for _, name := range st.SplitNames[key] {
					if st.UnitShard[key][name] == shard {
						out.WriteString("  SHARD-SPLIT-UNIT " + n(shard) + " " + key + " " + name + "\n")
					}
				}
			}
		}
	}
	return Result{Stdout: out.String()}, st
}

// readIntegrationSelection is load_affected_selection: it reports whether the selection filters (NONE and AFFECTED do, FULL
// and no file do not) and which packages it selects, and writes the lines the bash prints to out.
func readIntegrationSelection(st IntegrationState, sel Table, found bool, out *strings.Builder) (bool, map[string]bool, Result) {
	if sel.Path == "" {
		return false, nil, Result{}
	}
	if !found {
		return false, nil, dieResult("", "INTEGRATION_AFFECTED_FILE not found: "+sel.Path)
	}
	first, rest, hasRest := strings.Cut(sel.Text, "\n")
	switch {
	case strings.HasPrefix(first, "AFFECTED "):
	case first == "NONE":
		if strings.Count(sel.Text, "\n") > 1 {
			return false, nil, dieResult("", "INTEGRATION_AFFECTED_FILE "+sel.Path+": a NONE selection lists no package")
		}
		out.WriteString("integration affected selection: NONE -- no integration package runs\n")
		return true, map[string]bool{}, Result{}
	case strings.HasPrefix(first, "FULL "):
		out.WriteString("integration affected selection: " + first + " -- running the full suite\n")
		return false, nil, Result{}
	default:
		return false, nil, dieResult("", "INTEGRATION_AFFECTED_FILE "+sel.Path+" has an unknown first line '"+first+"'")
	}
	declared := strings.TrimPrefix(first, "AFFECTED ")
	if !allDigits(declared) {
		return false, nil, dieResult("", "INTEGRATION_AFFECTED_FILE count is not numeric: '"+declared+"'")
	}
	chosen := map[string]bool{}
	count := 0
	if hasRest {
		for _, line := range readLines(rest) {
			if line == "" {
				continue
			}
			if _, ok := st.Weights[line]; !ok {
				return false, nil, dieResult("", "affected selection names '"+line+"', which is not a planned integration package")
			}
			if chosen[line] {
				return false, nil, dieResult("", "affected selection lists '"+line+"' more than once")
			}
			chosen[line] = true
			count++
		}
	}
	if want, err := strconv.ParseInt(declared, 10, 64); err != nil || want != int64(count) {
		return false, nil, dieResult("", "affected selection declares "+declared+" package(s) but lists "+strconv.Itoa(count))
	}
	out.WriteString("integration affected selection: " + strconv.Itoa(count) + " package(s)\n")
	for _, key := range slices.Sorted(maps.Keys(chosen)) {
		out.WriteString("  AFFECTED " + key + "\n")
	}
	return true, chosen, Result{}
}

// IntegrationMatrix is emit_integration_shard_matrix: the selection lines, the matrix of the targets' legs (counts is the
// shard count of each target) and of the packages shards that hold a selected package, and the leg count. The second result
// is what the bash appends to GITHUB_OUTPUT.
func IntegrationMatrix(st IntegrationState, counts map[string]int, sel Table, selFound bool) (Result, string) {
	var out strings.Builder
	active, chosen, r := readIntegrationSelection(st, sel, selFound, &out)
	if r.Code != 0 {
		return r, ""
	}
	targetKeys := map[string]bool{}
	for _, k := range st.Targets {
		targetKeys[k] = true
	}
	var items []string
	for _, target := range IntegrationTargets {
		if active && !chosen[st.Targets[target]] {
			continue
		}
		for shard := 1; shard <= counts[target]; shard++ {
			items = append(items, "{\"target\":\""+target+"\",\"shard\":"+strconv.Itoa(shard)+"}")
		}
	}
	for shard := 1; shard <= st.Count; shard++ {
		if st.NonProvider[shard] <= 0 {
			continue
		}
		if active {
			hit := false
			for key, at := range st.ByKey {
				if at == shard && !targetKeys[key] && chosen[key] {
					hit = true
				}
			}
			for key, shards := range st.SplitShards {
				if slices.Contains(shards, shard) && chosen[key] {
					hit = true
				}
			}
			if !hit {
				continue
			}
		}
		items = append(items, "{\"target\":\"packages\",\"shard\":"+strconv.Itoa(shard)+"}")
	}
	matrix := "{\"include\":[" + strings.Join(items, ",") + "]}"
	legs := strconv.Itoa(len(items))
	out.WriteString("integration shard matrix: " + matrix + "\n")
	out.WriteString("integration shard legs: " + legs + "\n")
	return Result{Stdout: out.String()}, "matrix=" + matrix + "\nlegs=" + legs + "\n"
}
