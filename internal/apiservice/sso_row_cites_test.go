package apiservice

import "testing"

const ssoSource = "internal/api/sso/sso.go"

// Every go-api row whose source is internal/api/sso/sso.go names exactly one mounted route, and cites the file and line of
// the registration that mounts it; every route registered in sso.go has such a row. The history check accepts a stale cite
// whose old text is unique at both revisions, and the row check only counts line drift.
func TestSSORowsCiteTheirRegistrationLine(t *testing.T) {
	regs := scanRegistrations(t, "../api", ".")
	mounted := map[string][]mountedRoute{}
	for _, route := range mountedRoutes(t) {
		mounted[route.key()] = append(mounted[route.key()], route)
	}
	cited := map[string]bool{}
	for _, row := range loadGoAPIRows(t) {
		source := row["source"].(map[string]any)
		if source["file"].(string) != ssoSource {
			continue
		}
		key := rowKey(t, row)
		cited[key] = true
		routes := mounted[key]
		if len(routes) != 1 {
			t.Errorf("%s: cites %s but names %d mounted routes, want 1", key, ssoSource, len(routes))
			continue
		}
		reg, ok := registrationFor(regs, routes[0])
		if !ok {
			t.Errorf("%s: no registration found in the source", key)
			continue
		}
		if file, line := treePath(reg.File), int(source["line"].(float64)); file != ssoSource || line != reg.Line {
			t.Errorf("%s: row cites %s:%d, its registration is at %s:%d", key, ssoSource, line, file, reg.Line)
		}
	}
	registered := 0
	for key, routes := range mounted {
		reg, ok := registrationFor(regs, routes[0])
		if !ok || treePath(reg.File) != ssoSource {
			continue
		}
		registered++
		if !cited[key] {
			t.Errorf("%s: registered at %s:%d but no row cites %s", key, ssoSource, reg.Line, ssoSource)
		}
	}
	if registered == 0 || len(cited) == 0 {
		t.Fatalf("%d routes registered in %s, %d rows cite it: the check read nothing", registered, ssoSource, len(cited))
	}
	t.Logf("%d rows cite %s; %d mounted routes are registered there", len(cited), ssoSource, registered)
}
