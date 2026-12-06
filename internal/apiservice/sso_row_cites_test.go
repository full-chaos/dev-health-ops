package apiservice

import "testing"

// Each go-api row whose source is internal/api/sso/sso.go cites the line of the registration that mounts its route. The
// history check accepts a stale cite whose old text is unique at both revisions, and the row check only counts drift.
func TestSSORowsCiteTheirRegistrationLine(t *testing.T) {
	regs := scanRegistrations(t, "../api", ".")
	byKey := map[string]map[string]any{}
	for _, row := range loadGoAPIRows(t) {
		byKey[rowKey(t, row)] = row
	}
	checked := 0
	for _, route := range mountedRoutes(t) {
		row := byKey[route.key()]
		if row == nil {
			continue
		}
		source := row["source"].(map[string]any)
		if source["file"].(string) != "internal/api/sso/sso.go" {
			continue
		}
		reg, ok := registrationFor(regs, route)
		if !ok {
			t.Errorf("%s: no registration found in the source", route.key())
			continue
		}
		checked++
		if got := int(source["line"].(float64)); got != reg.Line {
			t.Errorf("%s: row cites sso.go:%d, its registration is at sso.go:%d", route.key(), got, reg.Line)
		}
	}
	if checked < 19 {
		t.Fatalf("only %d sso.go rows were checked against their registrations, want at least 19", checked)
	}
}
