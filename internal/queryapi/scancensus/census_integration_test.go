//go:build integration

package scancensus

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/chschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
)

var destTypes = map[string]reflect.Type{
	"float64": reflect.TypeOf(float64(0)), "float32": reflect.TypeOf(float32(0)),
	"int64": reflect.TypeOf(int64(0)), "int32": reflect.TypeOf(int32(0)),
	"int16": reflect.TypeOf(int16(0)), "int8": reflect.TypeOf(int8(0)), "int": reflect.TypeOf(int(0)),
	"uint64": reflect.TypeOf(uint64(0)), "uint32": reflect.TypeOf(uint32(0)),
	"uint16": reflect.TypeOf(uint16(0)), "uint8": reflect.TypeOf(uint8(0)), "uint": reflect.TypeOf(uint(0)),
	"string": reflect.TypeOf(""), "bool": reflect.TypeOf(false),
	"time.Time": reflect.TypeOf(time.Time{}), "[]string": reflect.TypeOf([]string(nil)),
}

func destType(name string) (reflect.Type, bool) {
	stars := 0
	for strings.HasPrefix(name, "*") {
		stars++
		name = name[1:]
	}
	slice := strings.HasPrefix(name, "[]")
	t, ok := destTypes[strings.TrimPrefix(name, "[]")]
	if !ok || stars == 0 {
		return nil, false
	}
	if slice {
		t = reflect.SliceOf(t)
	}
	for i := 0; i < stars; i++ {
		t = reflect.PointerTo(t)
	}
	return t, true
}

// nullableInner is the type inside a Nullable column type, looking through
// LowCardinality(...) wrappers: LowCardinality(Nullable(String)) is as Nullable
// as Nullable(String).
func nullableInner(chType string) (string, bool) {
	t := chType
	for {
		inner, ok := strings.CutPrefix(t, "LowCardinality(")
		if !ok {
			break
		}
		t = strings.TrimSuffix(inner, ")")
	}
	inner, ok := strings.CutPrefix(t, "Nullable(")
	if !ok {
		return "", false
	}
	return strings.TrimSuffix(inner, ")"), true
}

func probeExpr(chType string) string {
	if inner, ok := nullableInner(chType); ok {
		return fmt.Sprintf("CAST(defaultValueOfTypeName('%s') AS %s)", strings.ReplaceAll(inner, "'", `\'`), chType)
	}
	return fmt.Sprintf("defaultValueOfTypeName('%s')", strings.ReplaceAll(chType, "'", `\'`))
}

// nullProbeExpr is a NULL of a Nullable column type; ok is false for any other type.
func nullProbeExpr(chType string) (string, bool) {
	if _, ok := nullableInner(chType); !ok {
		return "", false
	}
	return fmt.Sprintf("CAST(NULL AS %s)", chType), true
}

type pairKey struct {
	ch, dest string
	null     bool
}

// scannable asks the real driver whether a value of chType scans into dest.
// With null set it probes a NULL of the (Nullable) type instead of a default
// non-NULL value: a plain *T destination passes the default probe of a
// Nullable column and still fails on a NULL row.
func scannable(ctx context.Context, conn driver.Conn, chType, dest string, null bool) error {
	rt, ok := destType(dest)
	if !ok {
		return fmt.Errorf("destination type %s is not modelled by the census", dest)
	}
	expr, kind := probeExpr(chType), "value"
	if null {
		nullExpr, nullable := nullProbeExpr(chType)
		if !nullable {
			return fmt.Errorf("a NULL probe needs a Nullable type, got %s", chType)
		}
		expr, kind = nullExpr, "NULL"
	}
	rows, err := conn.Query(ctx, "SELECT "+expr)
	if err != nil {
		return fmt.Errorf("%s probe of %s: %w", kind, chType, err)
	}
	defer rows.Close()
	if !rows.Next() {
		return fmt.Errorf("%s probe of %s returned no row", kind, chType)
	}
	target := reflect.New(rt.Elem())
	if target.Elem().Kind() == reflect.Pointer {
		// A variable reused across rows already points at the previous row's value.
		target.Elem().Set(reflect.New(target.Elem().Type().Elem()))
	}
	if err := rows.Scan(target.Interface()); err != nil {
		return fmt.Errorf("%s probe of %s: %w", kind, chType, err)
	}
	// A pointer destination (**T) is NULL-safe only because the driver sets it to nil: check that
	// it did, per type, instead of assuming it from the shape of the destination.
	if null && target.Elem().Kind() == reflect.Pointer && !target.Elem().IsNil() {
		return fmt.Errorf("NULL probe of %s: the driver left the %s destination non-nil", chType, dest)
	}
	return nil
}

func describe(ctx context.Context, conn driver.Conn, statement string) ([]string, error) {
	var last error
	for _, variant := range Neutralize(statement) {
		cols, err := describeOne(ctx, conn, variant)
		if err == nil {
			return cols, nil
		}
		last = err
	}
	return nil, last
}

func describeOne(ctx context.Context, conn driver.Conn, statement string) ([]string, error) {
	rows, err := conn.Query(ctx, "DESCRIBE ("+statement+")")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var types []string
	for rows.Next() {
		var name, typ, a, b, c, d, e string
		if err := rows.Scan(&name, &typ, &a, &b, &c, &d, &e); err != nil {
			return nil, err
		}
		types = append(types, typ)
	}
	return types, rows.Err()
}

// Verdict of one site against the server.
type Verdict struct {
	Site       Site
	Unresolved string
	Mismatches []string
	// NullablePlain lists the columns the server types Nullable that the site
	// scans into a plain destination ("col<i>:<type>"). clickhouse-go scans a
	// NULL there without an error and leaves the destination untouched (the zero
	// value of a fresh variable, the previous row's value of a reused one), so no
	// probe fails and the read turns NULL into a value silently.
	NullablePlain []string
}

// Classify pairs every site's destinations with the column types the server
// infers for its statement.
func Classify(ctx context.Context, conn driver.Conn, sites []Site) []Verdict {
	probed := map[pairKey]error{}
	var out []Verdict
	for _, s := range sites {
		v := Verdict{Site: s}
		if len(s.Dests) == 1 && strings.HasPrefix(s.Dests[0], "[]") {
			v.Unresolved = "variadic destinations"
			out = append(out, v)
			continue
		}
		var matched bool
		var describeErr error
		var failing []string
		for _, st := range s.Statements {
			if SelectListSplices(st) {
				describeErr = fmt.Errorf("the select list holds a spliced fragment")
				continue
			}
			cols, err := describe(ctx, conn, st)
			if err != nil {
				describeErr = err
				continue
			}
			if len(cols) != len(s.Dests) {
				continue
			}
			matched = true
			for i, ct := range cols {
				_, nullable := nullProbeExpr(ct)
				if nullable && !strings.HasPrefix(s.Dests[i], "**") {
					v.NullablePlain = append(v.NullablePlain, fmt.Sprintf("col%d:%s", i+1, ct))
				}
				for _, null := range []bool{false, true} {
					if null && !nullable {
						continue
					}
					k := pairKey{ct, s.Dests[i], null}
					err, seen := probed[k]
					if !seen {
						err = scannable(ctx, conn, ct, s.Dests[i], null)
						probed[k] = err
					}
					if err != nil {
						failing = append(failing, fmt.Sprintf("column %d: %s into %s: %s", i+1, ct, s.Dests[i], firstLine(err.Error())))
					}
				}
			}
		}
		v.Mismatches = failing
		if !matched {
			v.Unresolved = "no statement of the function resolves to the destination count"
			if describeErr != nil {
				v.Unresolved += ": " + firstLine(describeErr.Error())
			}
		}
		out = append(out, v)
	}
	return out
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}

// siteKey names a site without its line, so an unrelated edit above it does not
// disturb the pin, and carries a digest of the function, the SQL constants of its file and of the
// statements the census evaluated: any change to a pinned site fails the pin
// until it is read again.
func siteKey(s Site) string {
	file := s.File
	if i := strings.Index(file, "internal/queryapi/"); i >= 0 {
		file = file[i:]
	}
	digest := sha256.New()
	digest.Write([]byte(s.Source))
	for _, st := range s.Statements {
		digest.Write([]byte{0})
		digest.Write([]byte(st))
	}
	return file + "|" + s.Func + "|" + strings.Join(s.Dests, ",") + "|" + hex.EncodeToString(digest.Sum(nil))[:12]
}

// reasonClass names why a site is unverified: statement-not-static (the
// statement is built from a struct field or a value the census cannot
// evaluate), spliced-select-list (a runtime fragment stands in a select item),
// not-describable (the neutralized statement is refused by the server, so its
// columns are unknown) or variadic-destinations (Scan receives a spread slice).
func reasonClass(unresolved string) string {
	switch {
	case unresolved == "variadic destinations":
		return "variadic-destinations"
	case strings.Contains(unresolved, "spliced fragment"):
		return "spliced-select-list"
	case strings.Contains(unresolved, "code: "):
		return "not-describable"
	}
	return "statement-not-static"
}

func openCensusConn(t *testing.T) (context.Context, driver.Conn) {
	t.Helper()
	ctx := context.Background()
	inst, err := containers.StartClickHouse(ctx)
	if err != nil {
		t.Fatalf("start ClickHouse: %v", err)
	}
	t.Cleanup(func() { _ = inst.Close(context.Background()) })
	chschema.Apply(ctx, t, inst)
	opts, err := clickhouse.ParseDSN(inst.URI)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := clickhouse.Open(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return ctx, conn
}

// TestScanTypeCensus pairs every Scan of a query-API read with the column types
// the real migrated ClickHouse infers for its statement and has the real driver
// scan a value of each type into the destination. RED on the class CHAOS-5866
// named: sum()/count() are UInt64, which the driver refuses to scan into
// *float64 or *int64.
//
// A site the census cannot resolve to a statement (a statement built from a
// struct field, a template whose select list is spliced) is not checked, and the
// census says so: such a site must be in unverifiedSites, and a site that is
// neither verified nor listed fails, so a new reader cannot skip the census
// without a reviewed line in that list. A listed site the census can now verify
// fails too, so the list only shrinks.
func TestScanTypeCensus(t *testing.T) {
	ctx, conn := openCensusConn(t)
	sites, err := LoadSites("../../..", "./internal/queryapi/...")
	if err != nil {
		t.Fatal(err)
	}
	var unresolved, bad, nullPlain []string
	for _, v := range Classify(ctx, conn, sites) {
		for _, np := range v.NullablePlain {
			nullPlain = append(nullPlain, siteKey(v.Site)+"|nullable-into-plain|"+np)
		}
		if v.Unresolved != "" {
			unresolved = append(unresolved, siteKey(v.Site)+"|"+reasonClass(v.Unresolved))
		}
		for _, m := range v.Mismatches {
			bad = append(bad, fmt.Sprintf("%s:%d %s -- %s", v.Site.File, v.Site.Line, v.Site.Func, m))
		}
	}
	for _, b := range bad {
		t.Errorf("MISMATCH %s", b)
	}
	sort.Strings(unresolved)
	listed := strings.Split(strings.TrimSpace(unverifiedSites), "\n")
	changed, added, stale := diffPins(listed, unresolved)
	if len(stale) > 0 && os.Getenv("SCANCENSUS_WRITE_PINS") == "1" {
		rewritePins(t, "unverifiedSites", removePins(listed, stale))
		stale = nil
	}
	for _, c := range changed {
		t.Errorf("pinned site changed and is still unverifiable: %s\nA changed pin is never regenerated. Read the new statement against the column types, then edit the pin line by hand (digest and a reason) in unverifiedSites and say why in the PR.", c)
	}
	for _, a := range added {
		t.Errorf("site the census cannot verify is not pinned: %s\nResolve it so the census can check it, or add a pin line by hand with a reason after reading its statement against the column types.", a)
	}
	for _, st := range stale {
		t.Errorf("pin for a site that is now verified or gone: %s\nRemove it (SCANCENSUS_WRITE_PINS=1 removes such pins).", st)
	}
	sort.Strings(nullPlain)
	var listedNull []string
	if strings.TrimSpace(nullableIntoPlainSites) != "" {
		listedNull = strings.Split(strings.TrimSpace(nullableIntoPlainSites), "\n")
	}
	nChanged, nAdded, nStale := diffPins(listedNull, nullPlain)
	if len(nStale) > 0 && os.Getenv("SCANCENSUS_WRITE_PINS") == "1" {
		rewritePins(t, "nullableIntoPlainSites", removePins(listedNull, nStale))
		nStale = nil
	}
	for _, c := range nChanged {
		t.Errorf("nullable-into-plain pin changed and the column is still scanned into a plain destination: %s\nA changed pin is never regenerated. Decide per site whether a NULL left as the destination's value is right, then edit the pin by hand and say why in the PR.", c)
	}
	for _, a := range nAdded {
		t.Errorf("a Nullable column is scanned into a plain destination and is not pinned: %s\nclickhouse-go leaves the destination untouched on a NULL there, without an error. Scan into a pointer (**T) or CAST/coalesce in SQL; a pin is a reviewed exception, never added to make the census pass.", a)
	}
	for _, st := range nStale {
		t.Errorf("nullable-into-plain pin for a site that no longer scans a Nullable column into a plain destination (or is gone): %s\nRemove it (SCANCENSUS_WRITE_PINS=1 removes such pins).", st)
	}
	t.Logf("verified %d of %d sites; %d nullable-into-plain column(s) pinned", len(sites)-len(unresolved), len(sites), len(nullPlain))
}

// rewritePins replaces unverifiedSites in this file with pins. It is only ever
// handed the current pins minus the stale ones: the census can remove a pin,
// never add one or refresh the digest of a site it cannot verify.
func rewritePins(t *testing.T, constName string, pins []string) {
	t.Helper()
	const path = "census_integration_test.go"
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	text := string(data)
	marker := "const " + constName + " = `\n"
	start := strings.Index(text, marker)
	if start < 0 {
		t.Fatalf("%s not found", constName)
	}
	start += len(marker)
	end := start + strings.Index(text[start:], "\n`")
	if err := os.WriteFile(path, []byte(text[:start]+strings.Join(pins, "\n")+text[end:]), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("removed %d stale pin(s) from %s; review the diff", len(strings.Split(text[start:end], "\n"))-len(pins), path)
}

// TestScanTypeCensusRejectsAUInt64IntoFloat64 plants the CHAOS-5866 defect: a
// bare sum() over an unsigned column scanned into *float64, and its two fixes.
func TestScanTypeCensusRejectsAUInt64IntoFloat64(t *testing.T) {
	ctx, conn := openCensusConn(t)
	statement := func(expr string) []string {
		return []string{"SELECT status, " + expr + " AS n FROM work_item_state_durations_daily GROUP BY status"}
	}
	cases := []struct {
		name      string
		expr      string
		dest      string
		wantClean bool
	}{
		{"planted: sum() into *float64", "sum(items_touched)", "*float64", false},
		{"planted: count() into *int64", "count()", "*int64", false},
		{"fix: CAST in SQL", "CAST(sum(items_touched) AS Float64)", "*float64", true},
		{"fix: scan at the real type", "sum(items_touched)", "*uint64", true},
	}
	for _, c := range cases {
		verdict := Classify(ctx, conn, []Site{{File: "planted.go", Func: "planted", Dests: []string{"*string", c.dest}, Statements: statement(c.expr)}})[0]
		if verdict.Unresolved != "" {
			t.Fatalf("%s: unresolved: %s", c.name, verdict.Unresolved)
		}
		if got := len(verdict.Mismatches) == 0; got != c.wantClean {
			t.Errorf("%s: clean=%v, want %v (%v)", c.name, got, c.wantClean, verdict.Mismatches)
		}
	}
}

// TestScanTypeCensusProbesNullForANullableColumn pins what the real driver
// does with a NULL: since clickhouse-go v2.50 it refuses a NULL in a plain
// destination with an error and leaves the destination untouched, and it sets a
// pointer destination to nil. That is why nullableIntoPlainSites stays empty (a
// Nullable column scanned into a plain destination fails the read), and why a
// driver that goes back to a silent NULL-to-zero must turn this red.
func TestScanTypeCensusProbesNullForANullableColumn(t *testing.T) {
	ctx, conn := openCensusConn(t)
	if err := scannable(ctx, conn, "Nullable(Float64)", "*float64", true); err == nil {
		t.Fatal("the driver scanned a NULL into a plain destination without an error: a Nullable column into a plain destination is a silent NULL-to-zero again, revisit nullableIntoPlainSites")
	}
	// A NULL into a plain destination is an error that leaves it untouched, and it sets a
	// pointer destination to nil, for every type a pinned or scanned column has.
	sentinel := map[string]any{
		"float64": 42.5, "string": "kept", "uint64": uint64(7), "int64": int64(7), "uint8": uint8(7),
		"bool": true, "time.Time": time.Date(2001, 2, 3, 4, 5, 6, 0, time.UTC),
	}
	for _, c := range []struct{ chType, goType string }{
		{"Nullable(Float64)", "float64"},
		{"Nullable(String)", "string"},
		{"LowCardinality(Nullable(String))", "string"},
		{"Nullable(UInt64)", "uint64"},
		{"Nullable(Int64)", "int64"},
		{"Nullable(UInt8)", "uint8"},
		{"Nullable(Bool)", "bool"},
		{"Nullable(Date)", "time.Time"},
		{"Nullable(DateTime64(3, 'UTC'))", "time.Time"},
	} {
		expr, _ := nullProbeExpr(c.chType)
		rt, _ := destType("*" + c.goType)
		plain := reflect.New(rt.Elem())
		plain.Elem().Set(reflect.ValueOf(sentinel[c.goType]))
		ptr := reflect.New(reflect.PointerTo(rt.Elem()))
		ptr.Elem().Set(reflect.New(rt.Elem()))
		for _, dest := range []reflect.Value{plain, ptr} {
			rows, err := conn.Query(ctx, "SELECT "+expr)
			if err != nil || !rows.Next() {
				t.Fatalf("NULL probe of %s: %v", c.chType, err)
			}
			err = rows.Scan(dest.Interface())
			rows.Close()
			if wantErr := dest == plain; (err != nil) != wantErr {
				t.Fatalf("scan NULL of %s into %s: err = %v, want an error = %v", c.chType, dest.Type(), err, wantErr)
			}
		}
		if got := plain.Elem().Interface(); got != sentinel[c.goType] {
			t.Errorf("NULL of %s over a plain %s changed it to %v, want it untouched", c.chType, c.goType, got)
		}
		if !ptr.Elem().IsNil() {
			t.Errorf("NULL of %s into **%s left the pointer non-nil", c.chType, c.goType)
		}
		if err := scannable(ctx, conn, c.chType, "**"+c.goType, true); err != nil {
			t.Errorf("the NULL probe of %s into **%s: %v", c.chType, c.goType, err)
		}
	}
	if err := scannable(ctx, conn, "Float64", "*float64", true); err == nil {
		t.Fatal("a NULL probe of a non-Nullable type must be refused, not pass")
	}
	// A Nullable column into a plain destination is now also a NULL-probe mismatch: the read fails.
	for _, c := range []struct {
		dest, chType string
		want         []string
	}{
		{"*float64", "Nullable(Float64)", []string{"col2:Nullable(Float64)"}},
		{"**float64", "Nullable(Float64)", nil},
		{"*string", "LowCardinality(Nullable(String))", []string{"col2:LowCardinality(Nullable(String))"}},
		{"**string", "LowCardinality(Nullable(String))", nil},
	} {
		statement := []string{"SELECT status, CAST(NULL AS " + c.chType + ") AS n FROM work_item_state_durations_daily GROUP BY status"}
		verdict := Classify(ctx, conn, []Site{{File: "planted.go", Func: "planted", Dests: []string{"*string", c.dest}, Statements: statement}})[0]
		wantMismatch := c.want != nil
		if verdict.Unresolved != "" || (len(verdict.Mismatches) != 0) != wantMismatch {
			t.Fatalf("%s: unexpected verdict %+v", c.dest, verdict)
		}
		if wantMismatch && (len(verdict.Mismatches) != 1 || !strings.Contains(verdict.Mismatches[0], "column 2:") || !strings.Contains(verdict.Mismatches[0], "converting NULL")) {
			t.Fatalf("%s: want one NULL-probe mismatch on column 2, got %v", c.dest, verdict.Mismatches)
		}
		if !reflect.DeepEqual(verdict.NullablePlain, c.want) {
			t.Errorf("%s: NullablePlain = %v, want %v", c.dest, verdict.NullablePlain, c.want)
		}
	}
}

// TestScanTypeCensusPinsAnOuterSplicedSelectItem: a spliced fragment in the
// outer select list is never neutralized to a literal that scans cleanly, even
// when a sibling subquery holds a WHERE.
func TestScanTypeCensusPinsAnOuterSplicedSelectItem(t *testing.T) {
	ctx, conn := openCensusConn(t)
	statement := "SELECT (SELECT count() FROM repos WHERE id != toUUID('00000000-0000-0000-0000-000000000000')) AS c, %s AS n FROM work_item_state_durations_daily"
	verdict := Classify(ctx, conn, []Site{{File: "planted.go", Func: "planted", Dests: []string{"*uint64", "*uint8"}, Statements: []string{statement}}})[0]
	if verdict.Unresolved == "" || len(verdict.Mismatches) != 0 {
		t.Errorf("verdict = %+v, want unresolved without a verdict on the spliced column", verdict)
	}
}

// nullableIntoPlainSites is `file|func|destinations|digest|nullable-into-plain|col<i>:<type>`: a Nullable column
// scanned into a plain destination, which reads a NULL as whatever the destination held (the zero value of a fresh variable). It is empty and stays empty: scan a Nullable column into a **T.
const nullableIntoPlainSites = `
`

// CHAOS-14148: eight pins re-pinned by hand, digests copied from the local TestScanTypeCensus failure output (not computed):
// flow_opportunities.go (loadRepoFlowRows, loadTeamFlowRows), operatingreview.go (fetchChangeFailureAgg, fetchStateDurations,
// fetchWorkItems), people/summary.go (fetchPersonCollaboration) and analytics/timeseries.go (ExecuteOrgTimeseries,
// ExecuteTimeseries). The readers of the four pooled daily tables (migration 164) add the live-row rule (a WHERE or HAVING
// predicate, or the live-row wrapper of the dedup source), which changes the file's SQL digest of every site; no select list,
// scan target or column type changed, and the reason class of each pin is kept.
//
// CHAOS-7508: six forecast pins re-pinned by hand, digests copied from the hosted TestScanTypeCensus failure output of
// job 137387914420 (not computed). The reads add the newest day they already pick and two counts to their select lists;
// the file SQL digest of every site moved. loadThroughput (capacity) and loadBacklog, loadThroughputHistory
// (throughput): select lists unchanged, digest only. Read by hand against the column types: capacity loadBacklog
// sum() of the UInt32 wip is UInt64 (*uint64), countIf() is UInt64 (*uint64, twice), minIf() of the Date day is Date
// (*time.Time); its countIf/minIf take the live-row rule as a spliced fragment, so it is now spliced-select-list.
// loadStaleWIP: avg() of the Nullable(Float64) ages stays Nullable (**float64, twice), count() and countIf() are UInt64
// (*uint64), min() of max(day) is Date (*time.Time). loadWorkItemOverlay: avg() of the UInt32 day sums is Float64
// (*float64), sum() and countIf() are UInt64 (*uint64), minIf() of the Date day is Date (*time.Time).
// unverifiedSites is `file|func|destinations|digest|reason`; see reasonClass.
//
// CHAOS-14406: two capacityforecast pins re-pinned by hand, digests copied from the local TestScanTypeCensus failure
// output (not computed): loadBacklog 26ee34e4be86 -> 351faa81d67b, loadThroughput d73049462fd5 -> e8a0485f064b. Their
// source (capacitySource) now picks each key's version by (computed_at, cityHash64(measures)) instead of FINAL; the
// select lists did not change (day is Date, *time.Time; sum() over UInt32 is UInt64, *uint64), so each pin keeps its
// reason class.
// CHAOS-14376 merge of main (the CHAOS-14355 slice 3 tie-break of the throughput forecast reads): four throughputforecast
// pins re-pinned by hand, digests copied from the local TestScanTypeCensus output (not computed): loadBacklog,
// loadStaleWIP, loadThroughputHistory, loadWorkItemOverlay. The newest version is now the argMax of the value tuple by
// (computed_at, cityHash64(values)) and the measures are its picked.N elements; the scan targets read the same element
// types as before (UInt32 sums are UInt64, the Date day/min day is *time.Time, avg() is Float64, the Nullable wip ages
// stay Nullable), so each pin keeps its reason class.
// CHAOS-14376: six forecast pins added by hand, digests copied from the local TestScanTypeCensus output (not computed):
// capacityforecast/clickhouse.go (loadBacklog, loadThroughput) and throughputforecast/clickhouse.go (loadBacklog,
// loadStaleWIP, loadThroughputHistory, loadWorkItemOverlay). Their FROM is now a source chosen at run time (the table, or
// the served team view of one team), which the census cannot neutralize. Read by hand against the column types: the
// select lists did not change. day is Date (*time.Time); sum() and countIf() over UInt32 are UInt64 (*uint64); avg() of
// a UInt32 sum is Float64 (*float64); avg() of the Nullable(Float64) wip ages is Nullable (**float64); minIf() of a
// Date is Date (*time.Time).
//
// aianalytics/scope.go ownerTeams (digest c0b3734eb92d) is not-describable because the census
// cannot resolve its coalesce() expression; read by hand: owner_repo_id (the coalesce) and
// owner_team_id are plain String, not Nullable, so the scan into *string is safe.
// CHAOS-13705: three explain pins re-pinned by hand, digests copied from the hosted TestScanTypeCensus failure output of job 132076907184
// (not computed): scope filter now from the unresolved branch, types unchanged (no column or type change):
//
//	09e3a4863c03 -> 06f0dd79850a
//	ed3ed30df2f7 -> 696073003934
//	42ca92597595 -> cc6f1e4e4f8c
//
// ai_opportunities.go re-pinned by hand, digests copied from the local TestScanTypeCensus failure output (not computed):
// flakyStatement now weighs only the days with a flake rate (sumIf/nullIf over the Nullable flake_rate), which changes
// the file's SQL digest of every site. loadClusters and loadDocDrift: SQL and scan unchanged, digest only. loadFlaky:
// weighted_flake_rate is Nullable(Float64) (NULL for a repository with no day that measured cases; the HAVING drops it),
// scanned into **float64 so a NULL is never read as a plain 0:
//
//	loadClusters 7ecb45f4962b -> e251e44419fd
//	loadDocDrift e303544dfe85 -> 1b7d64b044ee
//	loadFlaky 0232862afb43 -> a06340e42973
//
// ai_opportunities.go re-pinned by hand again (CHAOS-13843), digests copied from the local TestScanTypeCensus failure output
// (not computed): flakyStatement is now the share of distinct cases that flaked (SUM(flake_cases)/SUM(distinct_cases)
// with a count guard), which changes the file's SQL digest of every site. loadClusters and loadDocDrift: SQL and scan
// unchanged, digest only. loadFlaky: the scan targets *string,*uint64,**float64 are unchanged; flake_share is
// Nullable(Float64) (NULL for a repository with a day without counts or with no distinct case), scanned into **float64
// so a NULL is never read as a plain 0:
//
//	loadClusters e251e44419fd -> 8c4f62d6f207
//	loadDocDrift 1b7d64b044ee -> ed7df227e4af
//	loadFlaky a06340e42973 -> 28265e8c788f
//
// ai_opportunities.go re-pinned by hand again (CHAOS-14256), digests copied from the local TestScanTypeCensus failure output
// (not computed): loadDocDrift and loadFlaky now build their opportunity with the unclamped score (scoreDeltaRaw), and the
// impact read gains an ORDER BY over its group key. The SQL and the scan targets of both sites are unchanged
// (*string,*uint64,*uint64 and *string,*uint64,**float64; flake_share stays Nullable(Float64) into **float64):
//
//	loadDocDrift ce3024a41da9 -> f049a4598b46
//	loadFlaky 32950ea2e0be -> be2a35ea7bc8
//
// loadClusters re-pinned by hand (CHAOS-14256, r1), digest copied from the local TestScanTypeCensus failure output (not
// computed): the body now sorts each cluster's pull request refs (sortPRRefs) after the scan. The SQL and the scan
// targets (*string,*string,*uint64,*[]string and *string,*uint64,*[]string) are unchanged:
//
//	loadClusters f62124ab26af -> 0dcb9c7aceb8
//
// ai_opportunities.go re-pinned by hand again (CHAOS-14258), digests copied from the local TestScanTypeCensus failure output
// (not computed): the four workflow reads end with a total ORDER BY (each read's own GROUP BY key after its count) before
// LIMIT 100. Only ORDER BY terms are added: the SELECT columns, their types and the scan targets of loadClusters, loadDocDrift
// and loadFlaky are unchanged:
//
//	loadClusters 0dcb9c7aceb8 -> 9b80cc03e333
//	loadDocDrift f049a4598b46 -> 3a7b416f4596
//	loadFlaky be2a35ea7bc8 -> f848d53341ed
//
// ai_opportunities.go re-pinned by hand again (CHAOS-14258 round 1), digests copied from the local TestScanTypeCensus failure
// output (not computed): the repetitive read selects two more columns, cluster_author (the author email, else the author
// name, else empty; String) and cluster_work_type (the work item type, else pull_request; String), scanned into two more *string targets; its
// ORDER BY uses them. Both are non-Nullable String expressions, so *string is the right target. The other sites' SQL and scan
// targets are unchanged (the file's SQL digest moved):
//
//	loadClusters (with prefix) *string,*string,*uint64,*[]string 9b80cc03e333 -> *string,*string,*uint64,*[]string,*string,*string 6782179e5bab
//	loadClusters (no prefix) 9b80cc03e333 -> 6782179e5bab
//	loadDocDrift 3a7b416f4596 -> 9d9f4e10b7aa
//	loadFlaky f848d53341ed -> e2c82e8e8355
//
// timeseries.go ExecuteOrgTimeseries re-pinned by hand, digest copied from the local TestScanTypeCensus failure output
// (not computed): the org series of the pooled TestOps measures (PIPELINE_DURATION_P95, TEST_SUITE_DURATION_P95,
// PIPELINE_QUEUE_TIME) take the bucket value unscaled when the sample count is above 0. The statement and the scan
// targets are unchanged in type: numerator is toFloat64 of a Nullable(Float64) (the pooled percentile or the exact queue
// mean, NULL for a bucket with no sample) and denominator toFloat64(count(...)), both scanned into **float64:
//
//	ExecuteOrgTimeseries 30a7cdd2fa01 -> 1e3ee3af097b
//
// CHAOS-13928: five pins re-pinned by hand after reading each moved statement, digests copied from the local TestScanTypeCensus
// failure output (not computed). A testops_test_metrics_daily row that retires a day carries the new UInt8 column retracted
// (not Nullable); the readers add its liverow predicate to the WHERE of the statement and select no new column. flakyStatement
// (loadClusters, loadDocDrift: digest only; loadFlaky: same scan targets, flake_share still Nullable scanned into **float64) and
// dedupFromMeasureSource (ExecuteOrgTimeseries, ExecuteTimeseries: SELECT * wrapped in a WHERE; scan targets and types
// unchanged) change only a filter:
//
//	loadClusters 8c4f62d6f207 -> f62124ab26af
//	loadDocDrift ed7df227e4af -> ce3024a41da9
//	loadFlaky 28265e8c788f -> 37c05084ba13
//	ExecuteOrgTimeseries 1e3ee3af097b -> 6637e944ff79
//	ExecuteTimeseries f2eec06b6811 -> 8842c256cd1a
//
// liverow gained a third rule form for a table with a Retracted column in its own writer (cicd_metrics_daily,
// migration 159): Predicate and NewestPredicate have one more return statement, and the census evaluates every return
// of a helper a site calls, so six sites that call liverow got more evaluated statements. Re-pinned by hand,
// digests copied from the local TestScanTypeCensus failure output (not computed). Read (statements dumped at base and
// head): every base statement is still there; an added statement is the same query with the new rule text in its WHERE
// or HAVING, or a repeat of a statement already listed (no select item, column or scan target changes); the sites stay
// not-describable for their old reason:
//
//	clickhouse.go fetchCycleBreakdown a003456ad69e -> a0d30b3aefa3
//	flow_opportunities.go loadTeamFlowRows cef9073b1eae -> 9719c8e633d4
//	coverage.go MetricLineage 61037e7ece4e -> a3f56be4ccc9
//	operatingreview.go fetchStateDurations 2999640fe32f -> 11d3ca602c18
//	operatingreview.go fetchWorkItems a3d0e349ea87 -> 64839a153860
//	search.go BuildSearchResponse 168278cbea0a -> afd45e38cfbd
//
// Both together (the retired-day predicate of testops_test_metrics_daily and the third liverow rule form) move one more
// evaluated statement of flakyStatement, copied from the local TestScanTypeCensus failure output (not computed); scan
// targets unchanged:
//
//	loadFlaky 37c05084ba13 -> 32950ea2e0be
//
// CHAOS-14339: MetricLineage counts the org view of work_item_metrics_daily (countIf of rowview.OrgPredicate); its statement text
// changed and the site stays not-describable. Digest copied from the local TestScanTypeCensus failure output (not computed):
//
//	coverage.go MetricLineage a3f56be4ccc9 -> bb9897d55705
//
// testopsrisk.go readDaily is pinned by hand (CHAOS-14009), digest copied from the local TestScanTypeCensus failure output
// (not computed): dailyQuery now applies the live-row rule (liverow.NewestPredicate in the release and stability HAVING,
// liverow.Predicate in the FINAL drag WHERE), and the census evaluates every return of those helpers, so the variants that
// name another table's marker columns are refused by the server. Read by hand: the select list, the column types and the
// nine scan targets are unchanged (day Date into **time.Time, the Float64 means and Nullable(Float64) sums into **float64,
// partial_rows UInt64 into **uint64); only a WHERE line and two HAVING clauses were added.
// CHAOS-14387: the readDaily pin is re-pinned by hand, digest copied from the hosted TestScanTypeCensus failure output (not computed):
// the release-confidence subquery also counts, per day, the repository rows whose factor is unknown (countIf of a Nullable(Float64)
// read of factors_json, wrapped in toUInt64). The four new columns are UInt64 (Nullable after the FULL OUTER JOIN, join_use_nulls = 1),
// scanned into **uint64 like partial_rows; the nine earlier columns and their targets are unchanged.
// CHAOS-14847: the readDaily pin is re-pinned by hand, digest copied from the hosted TestScanTypeCensus failure output: four more UInt64 columns
// (the report-run sums and the unmeasured-row count, Nullable after the join), scanned into **uint64; the thirteen earlier columns and targets are unchanged.
// CHAOS-14008: two pins re-pinned by hand after reading the moved statement, digests copied from the local TestScanTypeCensus
// failure output (not computed). The testops_coverage_metrics_daily row that retires a day carries the new UInt8 column retracted
// (not Nullable); dedupFromMeasureSource wraps its SELECT * in a WHERE (liverow predicate); scan targets and types are unchanged:
//
//	ExecuteOrgTimeseries 1e3ee3af097b -> 6637e944ff79
//	ExecuteTimeseries f2eec06b6811 -> 8842c256cd1a
//
// CHAOS-14266: ai_opportunities.go re-pinned by hand, digests copied from the local TestScanTypeCensus failure output (not
// computed), on the merge with CHAOS-14256 (total served order). repetitiveStatement selects two more columns,
// cluster_author and cluster_work_type: the author and work type coalesce expressions it already grouped by, both String
// (coalesce with a non-null last argument), scanned into *string. The cluster read's scan targets gain *string,*string;
// the other sites of the file change digest only:
//
//	loadClusters (repetitive) 0dcb9c7aceb8 -> 4ae1cede92ca, scan +*string,*string
//	loadClusters (title toil) 0dcb9c7aceb8 -> 4ae1cede92ca
//	loadDocDrift f049a4598b46 -> ee855478db42
//	loadFlaky be2a35ea7bc8 -> 74566417b303
//
// CHAOS-14266 anchor (acp ruling: no author in the id input): repetitiveStatement selects one more column,
// cluster_anchor = argMin(pr.number, (pr.created_at, pr.number)), UInt32 (the number column, not Nullable), scanned into
// *uint32; cluster_author stays selected (a GROUP BY key and a sort value) and is scanned but never read. Re-pinned by
// hand, digests copied from the local TestScanTypeCensus failure output (not computed):
//
//	loadClusters (repetitive) 4ae1cede92ca -> b1659de79ad1, scan +*uint32
//	loadClusters (title toil) 4ae1cede92ca -> b1659de79ad1
//	loadDocDrift ee855478db42 -> 84c1bc669446
//	loadFlaky 74566417b303 -> 32baba4ff289
//
// CHAOS-14218: six pins re-pinned for the nillable scan destinations clickhouse-go v2.51 needs (breakdown, flow-matrix nodes and
// edges, both timeseries reads, quadrant metric rows); the statements are unchanged, digests copied from the hosted
// TestScanTypeCensus failure output (job 135986472250), not computed.
// CHAOS-14271: two pins re-pinned by hand, digests copied from the local TestScanTypeCensus failure output (not computed).
// executeSankeyGrouped's statement gains, on the health path, a post-aggregation condition per node set (a NULL node key is
// dropped, as the edge sets already did); its scan targets are unchanged. scanMetricRows leaves a row with a NULL value
// out after the scan (no point, never a 0); its destinations are the CHAOS-14218 ones:
//
//	executeSankeyGrouped 02426fb74c03 -> 06df22123891
//	scanMetricRows 261210b712cd -> 9b55a7ceff60
//
// CHAOS-14266 on the merge with CHAOS-14258 (total order at the workflow cut): repetitiveStatement keeps the CHAOS-14258 ORDER BY
// and our cluster_anchor column (scan +*uint32); re-pinned by hand, digests copied from the local TestScanTypeCensus failure
// output (not computed), the old values being the CHAOS-14258 pins:
//
//	loadClusters (repetitive) 6782179e5bab -> 02e42d9124bc
//	loadClusters (title toil) 6782179e5bab -> 02e42d9124bc
//	loadDocDrift 9d9f4e10b7aa -> 74e03d28cf3f
//	loadFlaky e2c82e8e8355 -> 7740a9c9e213
//
// CHAOS-14281 (health TEAM key projection): the SELECT names the empty team "unassigned" and GROUP BY / ORDER BY keep the
// stored column; scan targets are unchanged in type (a String key, a Float64 value). Re-pinned by hand, digests copied
// from the local TestScanTypeCensus failure output (not computed):
//
//	executeBreakdownRaw e6927e7d3bab -> 7d5055461009
//	ExecuteOrgTimeseries 7a0e4208d61e -> 06967e304c8f
//	ExecuteTimeseries 5ed46b8e987a -> d06318794cbb
//
// CHAOS-14294 (the author is no input to the served order): repetitiveStatement no longer selects cluster_author (a String
// coalesce, scanned into *string and never read) and orders by cluster_anchor as its last key (after cluster_work_type); the author expression stays in
// GROUP BY only. The scan loses one *string; cluster_work_type (String) and cluster_anchor (UInt32, not Nullable) keep
// their targets. Re-pinned by hand, digests copied from the local TestScanTypeCensus failure output (not computed):
//
//	loadClusters (repetitive) 02e42d9124bc -> 3306241167e7, scan -*string
//	loadClusters (title toil) 02e42d9124bc -> 3306241167e7
//	loadDocDrift 74e03d28cf3f -> 018c6639543c
//	loadFlaky 7740a9c9e213 -> c0315233e3ef
//
// CHAOS-14285: the repetitive and title-toil reads read git_pull_requests FINAL (and work_graph_issue_pr FINAL), and the
// repetitive count is uniqExact(pr.number) with groupUniqArray refs: UInt64 and Array(String) as before, so the scan
// targets are unchanged; the file's SQL digest moved for every site. Re-pinned by hand on the merge with CHAOS-14294,
// digests copied from the local TestScanTypeCensus failure output (not computed), the old values being the CHAOS-14294 pins:
//
//	loadClusters (repetitive) 3306241167e7 -> 70a278016bab
//	loadClusters (title toil) 3306241167e7 -> 70a278016bab
//	loadDocDrift 018c6639543c -> cb6682629840
//	loadFlaky c0315233e3ef -> 965f0e7bc997
//
// CHAOS-14286: flakyStatement orders the newest-row pick by computed_at DESC, cityHash64(tuple(*)) DESC (a total order for
// two versions of one day in one second). The selected columns, their types and the scan targets are unchanged; the file's
// SQL digest moved for every site. Re-pinned by hand, digests copied from the local TestScanTypeCensus failure output (not computed):
//
//	loadClusters (repetitive) 70a278016bab -> 87d2d1cf0eaf
//	loadClusters (title toil) 70a278016bab -> 87d2d1cf0eaf
//	loadDocDrift cb6682629840 -> 598c61985afe
//	loadFlaky 965f0e7bc997 -> 2673b9f034d0
//
// CHAOS-14351: the repo-flow and change-failure newest-row picks order by computed_at DESC, cityHash64(tuple(*)) DESC
// (a total order for two versions of one day in one second). The selected columns, their types and the scan targets are
// unchanged; the file's SQL digest moved. Re-pinned by hand, digests copied from the local TestScanTypeCensus failure output (not computed):
//
//	loadRepoFlowRows 39a7e63ddf0e -> d2aa188ecd2d
//	loadTeamFlowRows 2653b84e5b21 -> 7f2f10dcf329
//	fetchChangeFailureAgg 73d54a21b859 -> 78aa9a6d5455
//
// CHAOS-14355: the argMax(x, computed_at) reads of aianalytics pick ONE version per key, ordered by (computed_at,
// cityHash64(tuple(values))) (loadImpactRowsForOpportunities in ai_opportunities.go; dailyStatement and
// concentrationStatement in loaders.go). The statements of the four pinned sites below are not edited; the SQL digest of
// their file moved. Their scan targets and column types are unchanged. Re-pinned by hand, digests copied from the local
// TestScanTypeCensus failure output (not computed):
//
//	loadClusters (repetitive) 87d2d1cf0eaf -> e67003e26fc2
//	loadClusters (title toil) 87d2d1cf0eaf -> e67003e26fc2
//	loadDocDrift 598c61985afe -> 3c8b7092e723
//	loadFlaky 2673b9f034d0 -> 9c8219b2ccb8
//	loadLabels ffbc61d0410c -> 9df0068c57ab
//
// CHAOS-14355 (operating review): the argMax(x, computed_at) period reads pick ONE version per key, ordered by
// (computed_at, cityHash64(tuple(values))), and test liveness with liverow.Predicate on the picked row in an outer WHERE
// (no per-column HAVING). fetchWorkItems and fetchStateDurations: same select list, column types and scan targets; the
// statement text changed. fetchChangeFailureAgg: statement not edited, the file's SQL digest moved. Re-pinned by hand,
// digests copied from the local TestScanTypeCensus failure output (not computed):
//
//	fetchChangeFailureAgg 78aa9a6d5455 -> 33e78a54a14c
//	fetchStateDurations 4e40f48a6488 -> dd682a464928
//	fetchWorkItems 02d2157b4812 -> 6adb8910eb84
//
// CHAOS-14355 (Home signals): the compounding-risk read picks ONE version per key, ordered by (computed_at,
// cityHash64(tuple(values))) in both the day picker and the served rows, and tests liveness with liverow.Predicate on
// the picked row in an outer WHERE (no per-column HAVING). The select list, the column types and the scan targets of
// fetchRiskSignals are unchanged (the tuple keeps elements 1..11 at their indexes); the statement text changed and the
// site stays not-describable. Re-pinned by hand, digest copied from the local TestScanTypeCensus failure output (not
// computed):
//
//	fetchRiskSignals 54de9ad8afd6 -> 06cb489933a0
//
// CHAOS-14395: the TEAM and REPO flow-matrix templates filter blank team ids with match() instead of an empty-string test. Select lists,
// column types and scan targets are unchanged; only the statement text moved. Re-pinned by hand, digests copied from the
// local TestScanTypeCensus failure output (not computed):
//
//	queryEdges 5935396ef678 -> 7cdf790f21f3
//	queryNodes 3dacd49c8128 -> 3c13f441d675
//
// CHAOS-14393: the WORK_TYPE nodes and edges templates filter blank types with match() instead of an empty-string test. Select lists,
// column types and scan targets are unchanged; only the statement text moved. Re-pinned by hand, digests copied from the
// local TestScanTypeCensus failure output (not computed):
//
//	queryEdges 5935396ef678 -> d6369bb81568
//	queryNodes 3dacd49c8128 -> 92e198fc2e0f
//
// With both the CHAOS-14395 and the CHAOS-14393 filters on the same file the pinned digests are (copied from the failing
// TestScanTypeCensus run at the merged tree):
//
//	queryEdges 7cdf790f21f3 -> f32e4fde7205
//	queryNodes 3c13f441d675 -> 3d7e7d56784d
//
// CHAOS-14379: one team reads the served team view in home, explain, sankey, operatingreview, aggflame and the flow
// opportunities (FROM a run-time source; the org form text is unchanged). The selected columns, their types and the
// scan targets are unchanged; the SQL digest of each file moved. Re-pinned by hand, digests copied from the local
// TestScanTypeCensus failure output (not computed):
//
//	flow_opportunities.go loadRepoFlowRows d2aa188ecd2d -> 78e2918e5b07
//	flow_opportunities.go loadTeamFlowRows 7f2f10dcf329 -> 35f61e5aa3ff
//	metrics.go fetchChangeFailureView 74d73326912d -> 3bdc10632c75
//	metrics.go fetchMetricContributors 06f0dd79850a -> cefd207be352
//	metrics.go fetchMetricDriverDelta 696073003934 -> 2bfd5d011d4f
//	metrics.go fetchMetricValue 67264c7b19cb -> aff9d26238c0
//	queries_metrics.go fetchBlockedHours 626f0d2551e1 -> 192873704868
//	queries_metrics.go fetchChangeFailureView cf1d07948519 -> fb135e9cbe2e
//	queries_metrics.go fetchMetricDriverDelta 66779bcf8e59 -> d0ccbc5bb0ed
//	queries_metrics.go fetchMetricSeries 8fb98d9737e7 -> c8e2b0f2634a
//	queries_metrics.go fetchMetricValue dc4e9ea6b024 -> 271ec8ba88d7
//	queries_metrics.go fetchPRReworkView edd1ff81c902 -> a0f9dc8a97b2
//	queries_metrics.go fetchRateDriverDelta b707a8dcf55e -> 58589d38e782
//	operatingreview.go fetchChangeFailureAgg 33e78a54a14c -> 3230768230ad
//	queries.go fetchExpenseCounts d97047e82483 -> beafb805c7a1
//	queries.go fetchStateStatusCounts d810cfa8eeb7 -> ee523b48a4d1
//
// Removed: the census reports these three sites as verified now ("pin for a site that is now verified or gone"; the
// functions still exist), so they hold no pin:
//
//	clickhouse.go fetchCycleBreakdown a0d30b3aefa3
//	operatingreview.go fetchStateDurations dd682a464928
//	operatingreview.go fetchWorkItems 6adb8910eb84
//
// CHAOS-14379 (one answer for one team): the contributor and driver rows of a one-team request read the same served
// team view as its value. Select lists, column types and scan targets are unchanged; the statement source moved.
// Re-pinned by hand, digests copied from the failing local TestScanTypeCensus run (logs/ops2a2-a-scan-1.log 91136a731bee), not
// computed:
//
//	metrics.go fetchMetricContributors cefd207be352 -> 21d612f437ea
//	metrics.go fetchMetricDriverDelta 2bfd5d011d4f -> 69d32d6caccb
//	queries_metrics.go fetchMetricDriverDelta d0ccbc5bb0ed -> 5dc97fbe04a7
//
// CHAOS-14379 (the driver of one team comes from its value): the Home driver reads keep main's org form again, so the
// fetchMetricDriverDelta statement is main's. Re-pinned by hand from the failing local TestScanTypeCensus run
// (logs/ops2a2-d2-scan-1.log a918098a3514), not computed:
//
//	queries_metrics.go fetchMetricDriverDelta 5dc97fbe04a7 -> d0ccbc5bb0ed
//
// CHAOS-14379 merge of main (CHAOS-14405: rowview.ServedTeamSource takes the version order): the one-team calls pass
// the order (sankey, flow, home, explain, aggflame ""; operatingreview its own version order). Select lists, column
// types and scan targets are unchanged; the file SQL digest moved. Re-pinned by hand from the failing local
// TestScanTypeCensus run (logs/ops2a2-o-scan-1.log c05255b89b03), not computed:
//
//	flow_opportunities.go loadTeamFlowRows 35f61e5aa3ff -> fd4698b2bdd9
//	queries_metrics.go fetchBlockedHours 192873704868 -> ccb3ecc2e76c
//	queries.go fetchExpenseCounts beafb805c7a1 -> e965eeadaf1b
//	queries.go fetchStateStatusCounts ee523b48a4d1 -> 0ef755127f61
//
// CHAOS-14379 merge of main c19f334bcd53 (CHAOS-14406: rowview.WorkItemMetricsNewestOrder): the operating review
// work_items read takes the shared order const (the same expression, other whitespace); the file SQL digest moved.
// Select lists, column types and scan targets are unchanged. Re-pinned by hand from the failing local
// TestScanTypeCensus run (logs/ops2a2-g-scan-1.log a089023a5bc4), not computed:
//
//	operatingreview.go fetchChangeFailureAgg 3230768230ad -> 69446d48d9d3
//
// CHAOS-14441 / CHAOS-14425: the Home driver reads (fetchMetricDriverDelta, fetchRateDriverDelta, the batched
// metricDriverSelect) take the value's reducer and status filter and rank a move from a measured 0 by the absolute rise;
// the rank column (delta_pct or delta_abs) is spliced into the select list. Scan targets are unchanged; the file SQL
// digest moved, and the two driver reads are now classed spliced-select-list (was not-describable). Re-pinned by hand,
// digests copied from the failing local TestScanTypeCensus run (logs/l14441-scan-1.log 90931ff2a2d3), not computed:
//
//	queries_metric_drivers_batch.go fetchMetricDriversBatch 61d29f14b0f2 -> e7e8b7f8955e
//	queries_metrics.go fetchBlockedHours ccb3ecc2e76c -> 224ae017b462
//	queries_metrics.go fetchChangeFailureView fb135e9cbe2e -> 02b9a54bef69
//	queries_metrics.go fetchMetricDriverDelta d0ccbc5bb0ed -> 1d471ff67adb (not-describable -> spliced-select-list)
//	queries_metrics.go fetchMetricSeries c8e2b0f2634a -> 600ac24505e4
//	queries_metrics.go fetchMetricValue 271ec8ba88d7 -> 32cfbee5d369
//	queries_metrics.go fetchPRReworkView a0f9dc8a97b2 -> f2e5aa5edd0b
//	queries_metrics.go fetchRateDriverDelta 58589d38e782 -> fef6e4dd8810 (not-describable -> spliced-select-list)
//
// CHAOS-14441 (the driver of a repository sum under a team scope takes the value's share weight): fetchMetricDriverDelta
// takes shareSQL. Scan targets unchanged. Re-pinned by hand from the failing local TestScanTypeCensus run
// (logs/l14441-censuses-2.log 706932d1bfc2), not computed:
//
//	queries_metrics.go fetchMetricDriverDelta 1d471ff67adb -> be0937cb6512
//
// CHAOS-14441 (one tie key in every driver read): the summary reads order a tie on the rank by toString(id), as the
// caption batch does (a repository id is a UUID, ordered apart from its string form). Scan targets unchanged.
// Re-pinned by hand from the failing local TestScanTypeCensus run (logs/l14441-scan-3.log 6afdcbc254b7), not computed:
//
//	queries_metric_drivers_batch.go fetchMetricDriversBatch e7e8b7f8955e -> 281275fa72d7
//	queries_metrics.go fetchMetricDriverDelta be0937cb6512 -> 96cabf4f5482
//	queries_metrics.go fetchRateDriverDelta fef6e4dd8810 -> b365611c6c29
//
// CHAOS-14430 (one version per key on a computed_at tie): the Home, explain and aggflame dedup sources pick ONE version
// of the measures (argMax(tuple(...), order) AS picked) and read the live-row rule from it. Select lists, column types
// and scan targets of the served statements are unchanged; the statement source moved. fetchCycleBreakdown's inner
// select list is now spliced (rowview.VersionPick), so the census cannot verify it: pinned. Re-pinned by hand,
// digests copied from the failing local TestScanTypeCensus run (AFTER-MAIN-14430-1.log), not computed:
//
//	metrics.go fetchChangeFailureView 3bdc10632c75 -> f1de7f538dbf
//	metrics.go fetchMetricContributors 21d612f437ea -> 0f1564c7d703
//	metrics.go fetchMetricDriverDelta 69d32d6caccb -> e323d4521397
//	metrics.go fetchMetricValue aff9d26238c0 -> 91d0bd625cba
//	queries_metrics.go fetchBlockedHours 224ae017b462 -> f5f7d6db9c6c
//	queries_metrics.go fetchChangeFailureView 02b9a54bef69 -> 5c69758db38b
//	queries_metrics.go fetchMetricDriverDelta 96cabf4f5482 -> 5c30782ec285
//	queries_metrics.go fetchMetricSeries 600ac24505e4 -> d260e9570730
//	queries_metrics.go fetchMetricValue 32cfbee5d369 -> f3f0c40e81ae
//	queries_metrics.go fetchPRReworkView f2e5aa5edd0b -> 1403432e956f
//	queries_metrics.go fetchRateDriverDelta b365611c6c29 -> f2372ec26b43
//	clickhouse.go fetchCycleBreakdown (new pin) 566971fe4c3c
//
// CHAOS-14480: three compoundingrisk read.go pins re-pinned by hand; the id filter parameter of each reader became an
// interface (a request list cut at maxRows, or a resolved set bound whole). Function text only: the evaluated statements
// are byte-equal at base and head (statement digests c6cab394d615, 8f94719e3398, 0b2e10eba277 at both), scan targets
// unchanged. Digests computed with siteKey's formula over LoadSites, not copied from a census run:
//
//	read.go latestDay 818fa20627a4 -> 8f7b3f43c903
//	read.go latestRowsLimit 484e5d4507e3 -> 9e94c37b431b
//	read.go repoTrend e90c541be45a -> a72217e8d045
//
// CHAOS-14674: two complexitytimeseries pins re-pinned by hand. A team scope now splices the ownership condition
// (teamscope.RepoCondition) into the WHERE of both reads (and into the default top-N subquery of the repository read);
// the select lists did not change (the spliced day expression is still why both are spliced-select-list), and the scan
// targets are unchanged. Digests computed with siteKey's formula over LoadSites, not copied from a census run; the same
// formula gives the old pins at base:
//
//	complexitytimeseries.go fetchFileTimeseries 69bcb13af3df -> 4dff162101e5
//	complexitytimeseries.go fetchRepoTimeseries 2d500256c88b -> 7f4adf295b79
//
// CHAOS-14669: four throughputforecast pins re-pinned by hand, digests copied from the hosted TestScanTypeCensus failure
// output (Go run 45657937091, job 139360810269, census_integration_test.go:338) and equal to siteKey's formula over
// LoadSites at the head (the same formula gives the old pins at base): loadBacklog 53728f78dd4b -> 38f1bee4d08a,
// loadStaleWIP b29281653aa5 -> 27d229821c06, loadThroughputHistory 42e43e97bdd9 -> 85ba11309681, loadWorkItemOverlay
// 4c3134c2ff27 -> 4ad4b98a6a6e. None of the four changed: a site's digest covers every SQL string constant of its file,
// and the review and incident overlay statements of the same file gained the team clause (overlayTeamClause). The four
// stay not-describable for their old reason; select lists and scan targets are unchanged.
// CHAOS-9925: every digest below is re-pinned once. A site digest now covers the function, the SQL constants it names and the
// same-package functions it reaches, no longer every SQL constant of its file. Digests are the siteKey output of the census
// loader; select lists, scan targets and reasons are unchanged.
// CHAOS-14020: ExecuteOrgTimeseries re-pinned by hand, digest copied from the hosted TestScanTypeCensus failure output (Go
// run 46726434873, job 142927294484, census_integration_test.go:338), not computed. It now reaches pipelineRunCountSum:
// a pipeline run count's ORG bucket is its sum, scanned into the same nillable numerator. The statement shape and the
// scan targets (**time.Time, **float64, **float64) are unchanged: ExecuteOrgTimeseries 9216454ae633 -> c59a2452b58f.
// CHAOS-14771: ten Home and explain pins re-pinned by hand, digests copied from the hosted TestScanTypeCensus failure
// output (Go run 46752057184, job 143018481373, census_integration_test.go:338), not computed. The sites reach
// metricFromClause, whose rows grouped by team now read the served team view (FROM source only); select lists, scan
// targets and reasons are unchanged: explain fetchChangeFailureView 3e2a9b908be3 -> 8c1a78007123,
// fetchMetricContributors cfcf01b34f2d -> 7a67825ca7f9, fetchMetricDriverDelta 6ce0a128d6f6 -> bb205771c9cf,
// fetchMetricValue 6b6d12451fe0 -> 0b3346837b29; home fetchMetricDriversBatch 803040158fd5 -> b18f7f62fc86,
// fetchChangeFailureView 4d82f038760d -> c7fa004bc3ad, fetchMetricDriverDelta c88c5168066e -> 54d4f747bd0b,
// fetchMetricSeries d8a210c1334a -> 30772b786706, fetchMetricValue 56544cf74e57 -> 25b5beb46682, fetchPRReworkView
// 792028805d66 -> 169d591d6eba.
// CHAOS-14789: four Home and explain pins re-pinned by hand, digests copied from the hosted TestScanTypeCensus failure
// output (Go run 46797941210, job 143177114798, census_integration_test.go:338), not computed. The sites reach the
// team-set value read (teamSetFromClause, rowview.ServedTeamSetSource; FROM source only); select lists, scan targets and
// reasons are unchanged: explain fetchMetricValue 0b3346837b29 -> e8a66082f05c; home fetchBlockedHours b0845d98f589 ->
// f283e31b9656, fetchMetricSeries 30772b786706 -> ae3f31aa5bcd, fetchMetricValue 25b5beb46682 -> 896846ae52c1.
// CHAOS-14799: six forecast pins edited by hand, digests copied from the hosted TestScanTypeCensus failure output (Go
// run 46829755822, job 143284289649, census_integration_test.go:338/341), not computed. A team set reads the team-set
// view (rowview.ServedTeamSetSource / ServedTeamSetPick; FROM source only), select lists, scan targets and reasons
// unchanged: capacity loadBacklog 3b868291ef47 -> 6c6fc040d7c4; throughput loadBacklog b73eee9a590c -> 3b5624d422db,
// loadStaleWIP 90aec60d04a6 -> 489a3c40fec3, loadWorkItemOverlay c53f15329d7a -> 05ae2d0d00c2. capacity loadThroughput
// and throughput loadThroughputHistory now scan a destination list (variadic-destinations): (day Date -> *time.Time,
// sum(items_completed) UInt64 -> *uint64) and, for a team set only, doubly_seen = sumIf(items_completed UInt32) UInt64
// -> *uint64 and team_set_rows = countIf UInt64 -> *uint64.
// CHAOS-14844: loadFlaky re-pinned by hand, digest copied from the hosted TestScanTypeCensus failure output (Go run
// 47159559936, job 144444184228, census_integration_test.go:345/348), not computed. flakyStatement selects four more
// columns, the report completeness sums of the same days (toUInt64 of ifNull(sum(...), 0) three times and toUInt64 of a
// countIf: UInt64, never NULL), scanned into *uint64: loadFlaky 30a056d1bfa6 -> f33c24f2e38b, scan +*uint64 x4.
// CHAOS-14845: ExecuteTimeseries and ExecuteOrgTimeseries re-pinned by hand, digests copied from the hosted
// TestScanTypeCensus failure output (Go run 47238733828, job 144725328662, census_integration_test.go:345/348), not
// computed. Both now scan a destination list (variadic-destinations): the three columns as before (bucket Date ->
// **time.Time; dimension_value String -> **string, or numerator/denominator Float64 -> **float64; value Float64 ->
// **float64) and, for TEST_PASS_RATE, TEST_FAILURE_RATE and TEST_FLAKE_RATE only, the four report completeness columns
// (toUInt64 of ifNull(sum(...), 0) three times and toUInt64 of a countIf: UInt64, never NULL) into *uint64:
// ExecuteOrgTimeseries c59a2452b58f -> 7e2a267a3c6f, ExecuteTimeseries 0dbfd25dfe9b -> 77d9eec42ac9.
// CHAOS-14866: executeBreakdownRaw re-pinned by hand. The digest was computed locally from LoadSites with this file's
// siteKey rule (a scratch cell, not kept), checked against two known pins of the same run (ExecuteTimeseries
// 77d9eec42ac9 and ExecuteOrgTimeseries 7e2a267a3c6f, both reproduced). It now scans a destination list
// (variadic-destinations): dimension_value String -> **string and value Float64 -> **float64 as before and, for
// TEST_PASS_RATE, TEST_FAILURE_RATE and TEST_FLAKE_RATE only, the four report completeness columns (UInt64, never NULL)
// into *uint64: executeBreakdownRaw 4b403622c934 -> f2e2d4d4e71f.
const unverifiedSites = `
internal/queryapi/aggflame/clickhouse.go|fetchCycleBreakdown|*string,*float64,*uint64|b8b32f9d95ce|not-describable
internal/queryapi/aianalytics/ai_opportunities.go|loadClusters|*string,*string,*uint64,*[]string,*string,*uint32|b58eaff2e339|not-describable
internal/queryapi/aianalytics/ai_opportunities.go|loadClusters|*string,*uint64,*[]string|b58eaff2e339|not-describable
internal/queryapi/aianalytics/ai_opportunities.go|loadDocDrift|*string,*uint64,*uint64|b9af3899a8aa|not-describable
internal/queryapi/aianalytics/ai_opportunities.go|loadFlaky|*string,*uint64,**float64,*uint64,*uint64,*uint64,*uint64|f33c24f2e38b|not-describable
internal/queryapi/aianalytics/flow_opportunities.go|loadRepoFlowRows|*string,*uint64,**float64,**float64,**float64,**float64|ef00bca3cfd0|not-describable
internal/queryapi/aianalytics/flow_opportunities.go|loadTeamFlowRows|*string,*uint64,**float64,**float64,**float64|d367281f4246|not-describable
internal/queryapi/aianalytics/loaders.go|loadLabels|*string,*string|6fd7dd825355|spliced-select-list
internal/queryapi/aianalytics/scope.go|ownerTeams|*string,*string|b553597f506d|not-describable
internal/queryapi/analytics/breakdown.go|executeBreakdownRaw|[]any|f2e2d4d4e71f|variadic-destinations
internal/queryapi/analytics/catalog.go|executeCatalogValues|*string,*uint64|2b4e08174a0a|statement-not-static
internal/queryapi/analytics/flowmatrix.go|queryEdges|*string,*string,**string,**string,**float64|c6a868f2003d|statement-not-static
internal/queryapi/analytics/flowmatrix.go|queryNodes|*string,**string,**float64|98de1600de5e|statement-not-static
internal/queryapi/analytics/investmentquality.go|executeEvidenceQualityByGroup|*string,*float64,*uint64,*uint64|96fb96d27474|statement-not-static
internal/queryapi/analytics/investmentquality.go|executeInvestmentQualityStats|*uint64,*uint64,*float64,*float64,*uint64,*uint64,*uint64,*uint64,*uint64,*uint64,*uint64|515006059140|statement-not-static
internal/queryapi/analytics/sankeycoverage.go|runSankeyCoverageQuery|*float64,*float64,*float64,*float64,**float64,**float64,**float64,**float64,**float64|b0a1ad094d28|statement-not-static
internal/queryapi/analytics/sankeygrouped.go|executeSankeyGrouped|[]any|db63dddaded8|variadic-destinations
internal/queryapi/analytics/timeseries.go|ExecuteOrgTimeseries|[]any|7e2a267a3c6f|variadic-destinations
internal/queryapi/analytics/timeseries.go|ExecuteTimeseries|[]any|77d9eec42ac9|variadic-destinations
internal/queryapi/capacityforecast/clickhouse.go|loadBacklog|*uint64,*uint64,*uint64,*time.Time|6c6fc040d7c4|spliced-select-list
internal/queryapi/capacityforecast/clickhouse.go|loadThroughput|[]any|f8a400f253cc|variadic-destinations
internal/queryapi/cognitiveload/cognitiveload.go|fetchOwnershipCandidates|*string,*string,*uint8,*uint16|97aab825a28d|spliced-select-list
internal/queryapi/complexitytimeseries/complexitytimeseries.go|fetchFileTimeseries|*time.Time,*string,*string,**uint32,**float64,**uint32,**uint32|9bcc3fe51e5c|spliced-select-list
internal/queryapi/complexitytimeseries/complexitytimeseries.go|fetchRepoTimeseries|*time.Time,*string,**uint64,**uint64,**float64,**uint64,**uint64|29e1e0d0d0ac|spliced-select-list
internal/queryapi/compoundingrisk/read.go|latestDay|**time.Time|76c97b6bae01|not-describable
internal/queryapi/compoundingrisk/read.go|latestRowsLimit|*string,**float64,*string,**float64,**float64,**float64,**float64,**float64,**float64,**float64,**float64,**float64,**float64,*float64,*float64,*float64,*float64,*float64,*float64,*time.Time,**float64,**float64,**float64|0fda2d4d7c48|not-describable
internal/queryapi/compoundingrisk/read.go|repoTrend|*time.Time,**float64|08d7d1ffd280|not-describable
internal/queryapi/datahealth/connectors.go|Connectors|*string,*string,*[]byte,**time.Time,**bool,**string,*[]byte,**time.Time,**int32,**time.Time,**time.Time,*[]byte,**string|9689c6e6abc7|not-describable
internal/queryapi/datahealth/coverage.go|MetricLineage|**time.Time,*uint64|b1206298af50|not-describable
internal/queryapi/datahealth/sourcehealth.go|SourceHealth|*string,**string,*bool,**time.Time,*bool,*string,*[]byte,**time.Time,**bool,*bool,**time.Time,**string,*bool,**time.Time,**time.Time,**string,**string|907bee8846e2|not-describable
internal/queryapi/drilldown/issues.go|BuildIssuesResponse|*string,*string,*string,**string,**string,**float64,**float64,**time.Time,**time.Time|d0e37509483a|not-describable
internal/queryapi/drilldown/issues.go|buildBlockedIssuesResponse|*string,*string,**string,**string,*uint64|448e9a7d8d6f|not-describable
internal/queryapi/explain/metrics.go|fetchChangeFailureView|[]any|8c1a78007123|variadic-destinations
internal/queryapi/explain/metrics.go|fetchMetricContributors|*string,**float64|7a67825ca7f9|spliced-select-list
internal/queryapi/explain/metrics.go|fetchMetricDriverDelta|*string,**float64,*uint8,*uint8,**float64|bb205771c9cf|not-describable
internal/queryapi/explain/metrics.go|fetchMetricValue|**float64,*uint64|e8a66082f05c|spliced-select-list
internal/queryapi/explain/repositories.go|fetchWorkItemProviders|*string|a8b99433a687|not-describable
internal/queryapi/home/queries_metric_drivers_batch.go|fetchMetricDriversBatch|*string,*string|b18f7f62fc86|not-describable
internal/queryapi/home/queries_metrics.go|fetchBlockedHours|*time.Time,*float64|f283e31b9656|not-describable
internal/queryapi/home/queries_metrics.go|fetchChangeFailureView|[]any|c7fa004bc3ad|variadic-destinations
internal/queryapi/home/queries_metrics.go|fetchMetricDriverDelta|*string,**float64,**float64|54d4f747bd0b|spliced-select-list
internal/queryapi/home/queries_metrics.go|fetchMetricSeries|*time.Time,**float64|ae3f31aa5bcd|spliced-select-list
internal/queryapi/home/queries_metrics.go|fetchMetricValue|*int64,**float64|896846ae52c1|spliced-select-list
internal/queryapi/home/queries_metrics.go|fetchPRReworkView|[]any|169d591d6eba|variadic-destinations
internal/queryapi/home/queries_metrics.go|fetchRateDriverDelta|*string,**float64,**float64|dba20d4ef6dd|spliced-select-list
internal/queryapi/home/queries_signals.go|fetchRiskSignals|*string,*string,**float64,*string,*time.Time,**float64|40e2414350f4|not-describable
internal/queryapi/home/queries_sync.go|FetchLatestSuccessfulSyncAt|**time.Time|d338fa6502b6|statement-not-static
internal/queryapi/home/repolinked.go|readBasis|*string,*string,*uint8|bec283b1dd8b|spliced-select-list
internal/queryapi/hotspots/hotspots.go|queryHotspotRows|*string,*string,*uint64,*uint32,*uint32,*float64,**float64,*float64|837ac7d59944|not-describable
internal/queryapi/investment/qualitystats.go|FetchInvestmentQualityStats|*uint64,*uint64,*float64,*float64,*uint64,*uint64,*uint64,*uint64,*uint64,*uint64,*uint64|5e6e950d6208|not-describable
internal/queryapi/investment/sunburst.go|FetchInvestmentSunburst|*string,*string,*string,*float64|912a79b71758|spliced-select-list
internal/queryapi/investmentexplain/reader.go|FetchInvestmentBreakdown|*string,*string,*float64|3203de4e94e6|spliced-select-list
internal/queryapi/investmentexplain/reader.go|FetchInvestmentThemeEffort|*string,*float64,*float64,*float64|84aa6b292d6b|spliced-select-list
internal/queryapi/investmentexplain/workunitreader.go|fetchWorkUnitInvestmentsPage|*string,**string,**string,*time.Time,*time.Time,**string,**string,**string,**float64,*float64,*[]string,*[]float64,*[]string,*[]float64,**string,**float64,**string,**string,**string,**string,*time.Time|570d1afdd9ce|spliced-select-list
internal/queryapi/operatingreview/operatingreview.go|fetchChangeFailureAgg|[]any|aad205e1a63c|variadic-destinations
internal/queryapi/people/metricqueries.go|fetchPersonBreakdown|*string,*float64|47087aebeb8d|spliced-select-list
internal/queryapi/people/metricqueries.go|fetchPersonMetricSeries|*time.Time,*float64|246c8d13498d|spliced-select-list
internal/queryapi/people/metricqueries.go|fetchPersonMetricValue|*uint64,*float64|85338cc757de|spliced-select-list
internal/queryapi/people/search.go|BuildSearchResponse|*string,*time.Time|35b493f7bd8f|not-describable
internal/queryapi/people/summary.go|fetchPersonCollaboration|*string,*string,*float64|b0d2ab1e0966|not-describable
internal/queryapi/pooledmttr/pooledmttr.go|scorecard|*string,**string,**float64|3c5e836b3607|spliced-select-list
internal/queryapi/producttelemetry/platform.go|LoadOrgNames|*string,*string,*string|0e7317ac0bc9|not-describable
internal/queryapi/quadrant/quadrant.go|scanMetricRows|**time.Time,**string,**string,**float64|8bb93c1920f2|statement-not-static
internal/queryapi/reports/reports.go|scanCount|*int64|20f8f30b4a39|not-describable
internal/queryapi/reports/reports.go|scanReportRun|*string,*string,*string,**time.Time,**time.Time,**float64,**string,**string,**string,**string,*string,*time.Time|2fdc7017e1fb|not-describable
internal/queryapi/reports/reports.go|scanSavedReport|*string,*string,*string,**string,**string,*bool,**string,**string,**string,*bool,**time.Time,**string,*time.Time,*time.Time,**string|4e5a072c2a67|not-describable
internal/queryapi/reports/writer.go|clone|*string,**string,**string,**string,**string|2c4d3a572749|statement-not-static
internal/queryapi/reports/writer.go|trigger|*bool|e8daf783f996|statement-not-static
internal/queryapi/reports/writer.go|update|*string,*string,*string,**string,**time.Time,*time.Time|e1eadbb2a115|statement-not-static
internal/queryapi/routeswitch/class_decision_switch.go|Enabled|*string|8149f326de3a|not-describable
internal/queryapi/sankey/queries.go|fetchExpenseCounts|*float64,*float64,*float64|ac8f72260b87|not-describable
internal/queryapi/sankey/queries.go|fetchStateStatusCounts|*string,*float64|f8e8e662bfe4|not-describable
internal/queryapi/server/mcp_route.go|Scan|[]any|1e279b7ab0b3|variadic-destinations
internal/queryapi/testopsrisk/testopsrisk.go|readDaily|**time.Time,**float64,**float64,**float64,**float64,**float64,**float64,**uint64,**float64,**uint64,**uint64,**uint64,**uint64,**uint64,**uint64,**uint64,**uint64|5a2f6354e4a9|not-describable
internal/queryapi/throughputforecast/clickhouse.go|loadBacklog|*uint64,*uint64,*uint64,*time.Time|3b5624d422db|not-describable
internal/queryapi/throughputforecast/clickhouse.go|loadStaleWIP|**float64,**float64,*uint64,*uint64,*time.Time|489a3c40fec3|not-describable
internal/queryapi/throughputforecast/clickhouse.go|loadThroughputHistory|[]any|60c44c98cbac|variadic-destinations
internal/queryapi/throughputforecast/clickhouse.go|loadWorkItemOverlay|*float64,*uint64,*uint64,*time.Time|05ae2d0d00c2|not-describable
internal/queryapi/workgraph/edges.go|countMatchingEdges|*uint64|cfe470977b69|not-describable
internal/queryapi/workgraph/edges.go|fetchDedupedEdgeRows|*string,*string,*string,*string,*string,*string,*string,*string,*string,*float64,*string|94a967d1f176|statement-not-static
internal/queryapi/workgraph/edges.go|queryDependencyEdges|*string,*string,*string,*string,*string,*string,*string,*string,*string,*float64,*string|a7fbb0735a1c|statement-not-static
internal/queryapi/workgraph/membership.go|batchResolveMembership|*string,*string,*string,*string|00bb03603acd|not-describable
internal/queryapi/workgraph/scope.go|detectMembershipDegradedReason|*uint64,*uint64|89eccf3c45b4|spliced-select-list
internal/queryapi/workgraph/teamattribution.go|resolveWorkUnitTeamAttributions|*string,*string,*string,*string,*string,*uint64|2b2afb3e6031|not-describable
`
