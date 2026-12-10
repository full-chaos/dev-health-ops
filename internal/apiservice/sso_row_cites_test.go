package apiservice

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/testsupport/routescan"
)

const ssoSource = "internal/api/sso/sso.go"

// Every go-api row whose source is internal/api/sso/sso.go names exactly one mounted route, no other row names it, and it
// cites the file and line of the registration that mounts it; every route registered in sso.go has such a row. Every
// mounted route resolves to a registration, and one that sso.go may register resolves to exactly one. The history check
// accepts a stale cite whose old text is unique at both revisions, and the row check only counts line drift.
func TestSSORowsCiteTheirRegistrationLine(t *testing.T) {
	failures, cited, registered := ssoRowCiteFailures(t, scanRegistrations(t, "../api", "."), mountedRoutes(t), loadGoAPIRows(t))
	for _, failure := range failures {
		t.Error(failure)
	}
	if registered == 0 || cited == 0 {
		t.Fatalf("%d routes registered in %s, %d rows cite it: the check read nothing", registered, ssoSource, cited)
	}
	t.Logf("%d rows cite %s; %d mounted routes are registered there", cited, ssoSource, registered)
}

// ssoRowCiteFailures is the check of TestSSORowsCiteTheirRegistrationLine over its inputs: one line per failure, the
// number of mounted keys rows cite, and the number of mounted keys registered in sso.go.
func ssoRowCiteFailures(t *testing.T, regs []registration, routes []mountedRoute, rows []map[string]any) (failures []string, cited, registered int) {
	t.Helper()
	mounted := map[string][]mountedRoute{}
	for _, route := range routes {
		mounted[route.key()] = append(mounted[route.key()], route)
	}
	citedKeys := map[string]bool{}
	for _, row := range rows {
		source := row["source"].(map[string]any)
		if source["file"].(string) != ssoSource {
			continue
		}
		key := rowKey(t, row)
		if citedKeys[key] {
			failures = append(failures, fmt.Sprintf("%s: cited by 2 rows of %s, want 1", key, ssoSource))
			continue
		}
		citedKeys[key] = true
		routes := mounted[key]
		if len(routes) != 1 {
			failures = append(failures, fmt.Sprintf("%s: cites %s but names %d mounted routes, want 1", key, ssoSource, len(routes)))
			continue
		}
		reg, ok := registrationFor(regs, routes[0])
		if !ok {
			failures = append(failures, fmt.Sprintf("%s: no registration found in the source", key))
			continue
		}
		if file, line := treePath(reg.File), int(source["line"].(float64)); file != ssoSource || line != reg.Line {
			failures = append(failures, fmt.Sprintf("%s: row cites %s:%d, its registration is at %s:%d", key, ssoSource, line, file, reg.Line))
		}
	}
	for key, routes := range mounted {
		reg, problem := ssoProvenance(regs, routes[0])
		if problem != "" {
			failures = append(failures, key+": "+problem)
			continue
		}
		if treePath(reg.File) != ssoSource {
			continue
		}
		registered++
		if !citedKeys[key] {
			failures = append(failures, fmt.Sprintf("%s: registered at %s:%d but no row cites %s", key, ssoSource, reg.Line, ssoSource))
		}
	}
	sort.Strings(failures)
	return failures, len(citedKeys), registered
}

// ssoProvenance is the registration that mounts m and "", or "" and the problem: no registration resolves it, or it has
// no single exact-pattern registration while one of its candidates (exact, or a literal head or tail) is in sso.go.
func ssoProvenance(regs []registration, m mountedRoute) (registration, string) {
	var exact []registration
	inSSO := false
	for _, reg := range regs {
		if reg.Method != "" && reg.Method != m.Method {
			continue
		}
		switch {
		case reg.Pattern != "" && reg.Pattern == m.Pattern:
			exact = append(exact, reg)
		case reg.Pattern != "":
			continue
		case !(reg.Head != "" && strings.HasPrefix(m.Pattern, reg.Head)) && !(reg.Tail != "" && strings.HasSuffix(m.Pattern, reg.Tail)):
			continue
		}
		inSSO = inSSO || treePath(reg.File) == ssoSource
	}
	if len(exact) == 1 {
		return exact[0], ""
	}
	if inSSO {
		var at []string
		for _, reg := range exact {
			at = append(at, fmt.Sprintf("%s:%d", treePath(reg.File), reg.Line))
		}
		return registration{}, fmt.Sprintf("provenance ambiguous: %d exact registrations %q and a candidate in %s, want 1 exact", len(exact), at, ssoSource)
	}
	reg, ok := registrationFor(regs, m)
	if !ok {
		return registration{}, "provenance unresolved: no registration in the scanned source mounts it"
	}
	return reg, ""
}

// ssoPlantRegistrations scans source as one planted file and files its registrations under scanned (a scanned path such
// as "../api/sso/sso.go"), so the plant stands in that file.
func ssoPlantRegistrations(t *testing.T, scanned, source string) []registration {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "plant.go"), []byte(source), 0o644); err != nil {
		t.Fatal(err)
	}
	regs, err := routescan.Scan(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i := range regs {
		regs[i].File = scanned
	}
	return regs
}

// TestSSORowCitesCatchPlantedDefects plants one defect per arm into the real inputs of TestSSORowsCiteTheirRegistrationLine;
// each arm must fail with its own line. Control: the unplanted inputs fail nothing.
func TestSSORowCitesCatchPlantedDefects(t *testing.T) {
	regs, routes, rows := scanRegistrations(t, "../api", "."), mountedRoutes(t), loadGoAPIRows(t)
	if failures, _, _ := ssoRowCiteFailures(t, regs, routes, rows); len(failures) != 0 {
		t.Fatalf("control (no plant) fails: %q", failures)
	}
	var ssoRow map[string]any
	for _, row := range rows {
		if source, _ := row["source"].(map[string]any); source != nil && source["file"] == ssoSource {
			ssoRow = row
			break
		}
	}
	if ssoRow == nil {
		t.Fatalf("no row cites %s", ssoSource)
	}
	arm := func(name string, regs []registration, routes []mountedRoute, rows []map[string]any, want string) {
		t.Run(name, func(t *testing.T) {
			failures, _, _ := ssoRowCiteFailures(t, regs, routes, rows)
			for _, failure := range failures {
				if strings.HasPrefix(failure, want) {
					return
				}
			}
			t.Errorf("the check over the plant fails %q, want a line starting %q", failures, want)
		})
	}
	arm("second_row_for_one_key", regs, routes, append(append([]map[string]any{}, rows...), ssoRow), rowKey(t, ssoRow)+": cited by 2 rows")

	late := mountedRoute{Listener: "api", Method: "GET", Pattern: "/api/v1/zz-late-14979"}
	lateSource := "package sso\n\nfunc lateRoute(h http.Handler) httpapi.Route {\n\tlate := httpapi.Route{Method: http.MethodGet, Handler: h}\n\tlate.Pattern = \"/api/v1/zz-late-14979\"\n\treturn late\n}\n"
	lateRegs := append(append([]registration{}, regs...), ssoPlantRegistrations(t, "../api/sso/sso.go", lateSource)...)
	arm("pattern_set_by_field_assignment", lateRegs, append(append([]mountedRoute{}, routes...), late), rows, late.key()+": registered at "+ssoSource)

	unregistered := mountedRoute{Listener: "api", Method: "GET", Pattern: "/zz-unregistered-14979"}
	arm("unresolved_provenance", regs, append(append([]mountedRoute{}, routes...), unregistered), rows, unregistered.key()+": provenance unresolved")

	twinSource := "package zzplant\n\nvar _ = httpapi.Route{Method: http.MethodGet, Pattern: \"/api/v1/auth/sso/providers\"}\n"
	twinRegs := append(append([]registration{}, regs...), ssoPlantRegistrations(t, "../api/zzplant/plant.go", twinSource)...)
	arm("ambiguous_provenance", twinRegs, routes, rows, "GET /api/v1/auth/sso/providers@api: provenance ambiguous")
}
