package devhealth_test

import (
	"fmt"
	"testing"

	"gopkg.in/yaml.v3"
)

// The NetworkPolicy oracle must read an ipBlock peer: a policy that admits 0.0.0.0/0 on a trusted port is a hole, and an
// oracle that treats the peer as "admits nobody" lets it pass every reachability cell.

func ipBlockPolicy(t *testing.T, peers string) []netpolDoc {
	t.Helper()
	var doc netpolDoc
	manifest := `
kind: NetworkPolicy
metadata: {name: np-dev-health-query-api-internal}
spec:
  podSelector:
    matchLabels: {app.kubernetes.io/component: query-api}
  policyTypes: [Ingress]
  ingress:
    - from: ` + peers + `
      ports:
        - {protocol: TCP, port: 8091}
`
	if err := yaml.Unmarshal([]byte(manifest), &doc); err != nil {
		t.Fatalf("fixture does not parse: %v", err)
	}
	return []netpolDoc{doc}
}

func TestOracleReadsIPBlockPeers(t *testing.T) {
	t.Parallel()

	sources := []netpolSource{sourceStranger, sourceOtherNamespace, sourceController}
	cases := map[string]struct {
		peers string
		want  func(netpolSource) bool
	}{
		"everywhere (planted 0.0.0.0/0)": {`[{ipBlock: {cidr: 0.0.0.0/0}}]`, func(netpolSource) bool { return true }},
		"pod CIDR":                       {`[{ipBlock: {cidr: 10.42.0.0/16}}]`, func(netpolSource) bool { return true }},
		"outside every pod":              {`[{ipBlock: {cidr: 192.0.2.0/24}}]`, func(netpolSource) bool { return false }},
		"one pod address":                {fmt.Sprintf(`[{ipBlock: {cidr: %s/32}}]`, sourceStranger.ip()), func(s netpolSource) bool { return s.name == sourceStranger.name }},
		"everywhere but one pod":         {fmt.Sprintf(`[{ipBlock: {cidr: 0.0.0.0/0, except: [%s/32]}}]`, sourceStranger.ip()), func(s netpolSource) bool { return s.name != sourceStranger.name }},
		"block beside a selector peer":   {`[{ipBlock: {cidr: 192.0.2.0/24}}, {podSelector: {matchLabels: {app: stranger}}}]`, func(s netpolSource) bool { return s.name == sourceStranger.name }},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			policies := ipBlockPolicy(t, c.peers)
			for _, source := range sources {
				got, selected := admittedFrom(policies, npComponent("query-api"), []int{8090, 8091}, source)
				if !selected {
					t.Fatal("the fixture policy does not select the query-api pods")
				}
				want := []int(nil)
				if c.want(source) {
					want = []int{8091}
				}
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Errorf("%s reaches %v, want %v", source.name, got, want)
				}
			}
		})
	}
}
