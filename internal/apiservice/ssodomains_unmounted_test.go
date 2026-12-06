package apiservice

import (
	"strings"
	"testing"
)

// go-api builds no SSO domain proof client yet, so sso.Routes gets a nil Domains and the four domain proof routes are not
// registered on any listener: every path answers what main answers. The routes mount with their switch and rows (CHAOS-14958).
func TestSSODomainRoutesAreNotMounted(t *testing.T) {
	routes := mountedRoutesWith(t, nil)
	if len(routes) == 0 {
		t.Fatal("no mounted route: the check would measure nothing")
	}
	providers := 0
	for _, route := range routes {
		if strings.HasSuffix(route.Pattern, "/sso/providers") {
			providers++
		}
		if strings.Contains(route.Pattern, "/sso/domains") {
			t.Errorf("%s %s %s is mounted; the SSO domain proof routes must stay unmounted until their switch and rows land", route.Listener, route.Method, route.Pattern)
		}
	}
	if providers == 0 {
		t.Fatal("no /sso/providers route mounted: the sso routes are not in the set, so the check would measure nothing")
	}
}
