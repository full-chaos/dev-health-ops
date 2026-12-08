package devhealth_test

import (
	"sort"
	"strings"
	"testing"
)

// CHAOS-13346: with networkPolicy.enabled the in-chart Valkey admits TCP 6379 from its 9 real clients (plus valkey.networkPolicy.extraPeers,
// default none), sends nothing, and leaves the release-wide policy. Pods that only envFrom the shared ConfigMap hold a URL but are not admitted.
// Every check reads the render.

var valkeyURLNames = []string{"VALKEY_URI", "REDIS_URL", "AUTH_VALKEY_URI"}

var valkeyProdShape = append(append(append([]string{}, goAPIPhase4Inputs...), authValkey...),
	"--set", "networkPolicy.enabled=true", "--set", "goWorkers.pgbouncer.postgres.networkPolicyCIDR=10.0.0.0/24",
	"--set", "goApi.enabled=true", "--set", "goApi.internal.enabled=true", "--set", "queryApi.enabled=true", "--set", "valkey.networkPolicy.enabled=true")

var valkeyClientWorkloads = []string{
	"a-dev-health-auth-service", "a-dev-health-go-api", "a-dev-health-go-heavy", "a-dev-health-go-stream-external", "a-dev-health-go-stream-ingest",
	"a-dev-health-go-stream-pagerduty", "a-dev-health-go-sync", "a-dev-health-go-sync-provider", "a-dev-health-web",
}

type valkeyWorkload struct {
	kind, name string
	labels     map[string]string
	carries    []string
}

func valkeyRender(t *testing.T, args ...string) ([]map[string]any, []valkeyWorkload) {
	t.Helper()
	docs, out, err := renderAuth(t, args...)
	if err != nil {
		t.Fatalf("render failed: %v\n%.600s", err, out)
	}
	keysOf := func(kind, name string) []string {
		doc := authDoc(docs, kind, name)
		var keys []string
		for _, field := range []string{"data", "stringData"} {
			for k := range aMap(at(doc, field)) {
				keys = append(keys, k)
			}
		}
		return keys
	}
	var workloads []valkeyWorkload
	for _, doc := range docs {
		kind := aStr(doc["kind"])
		if kind != "Deployment" && kind != "StatefulSet" && kind != "Job" {
			continue
		}
		name := aStr(at(doc, "metadata", "name"))
		if name == "a-dev-health-valkey" {
			continue
		}
		w := valkeyWorkload{kind: kind, name: name, labels: map[string]string{}}
		for k, v := range aMap(at(doc, "spec", "template", "metadata", "labels")) {
			w.labels[k] = aStr(v)
		}
		carry := map[string]bool{}
		for _, c := range append(aList(at(doc, "spec", "template", "spec", "containers")), aList(at(doc, "spec", "template", "spec", "initContainers"))...) {
			for _, e := range aList(at(c, "env")) {
				n := aStr(at(e, "name"))
				for _, v := range valkeyURLNames {
					if n == v || n == v+"_FILE" {
						carry[n] = true
					}
				}
			}
			for _, f := range aList(at(c, "envFrom")) {
				var keys []string
				if cm := aStr(at(f, "configMapRef", "name")); cm != "" {
					keys = keysOf("ConfigMap", cm)
				}
				if sec := aStr(at(f, "secretRef", "name")); sec != "" {
					keys = keysOf("Secret", sec)
				}
				for _, k := range keys {
					for _, v := range valkeyURLNames {
						if k == v {
							carry[k+" (envFrom)"] = true
						}
					}
				}
			}
		}
		for k := range carry {
			w.carries = append(w.carries, k)
		}
		sort.Strings(w.carries)
		workloads = append(workloads, w)
	}
	return docs, workloads
}

func valkeyPolicy(docs []map[string]any) map[string]any {
	return authDoc(docs, "NetworkPolicy", "a-dev-health-valkey")
}

func peerMatches(peer any, labels map[string]string) bool {
	match := aMap(at(peer, "podSelector", "matchLabels"))
	if len(match) == 0 {
		return true
	}
	for k, v := range match {
		if labels[k] != aStr(v) {
			return false
		}
	}
	return true
}

func TestValkeyPolicyAdmitsExactlyTheNineClients(t *testing.T) {
	docs, workloads := valkeyRender(t, valkeyProdShape...)
	policy := valkeyPolicy(docs)
	if policy == nil {
		t.Fatal("no Valkey NetworkPolicy rendered")
	}
	if at(policy, "spec", "podSelector", "matchLabels", "app.kubernetes.io/component") != "valkey" {
		t.Errorf("the policy selects %v, want the valkey component", at(policy, "spec", "podSelector"))
	}
	if got := strings.Join(toStrings(at(policy, "spec", "policyTypes")), ","); got != "Ingress,Egress" {
		t.Errorf("policyTypes = %s", got)
	}
	// (v) empty egress
	if eg, ok := aMap(policy["spec"])["egress"]; !ok || len(aList(eg)) != 0 {
		t.Errorf("egress = %v, want an empty list", eg)
	}
	rules := aList(at(policy, "spec", "ingress"))
	if len(rules) != 1 {
		t.Fatalf("%d ingress rules, want 1", len(rules))
	}
	ports := aList(at(rules, 0, "ports"))
	if len(ports) != 1 || aStr(at(ports, 0, "protocol")) != "TCP" || at(ports, 0, "port") != 6379 {
		t.Errorf("ports = %v, want TCP 6379 only", ports)
	}
	peers := aList(at(rules, 0, "from"))
	if len(peers) != len(valkeyClientWorkloads) {
		t.Errorf("%d peers, want %d", len(peers), len(valkeyClientWorkloads))
	}
	for _, p := range peers {
		if len(aMap(at(p, "podSelector", "matchLabels"))) == 0 || at(p, "namespaceSelector") != nil || at(p, "ipBlock") != nil {
			t.Errorf("peer %v is not one pod selector with labels", p)
		}
	}
	// (i) allowed set == the 9 clients
	var allowed []string
	for _, w := range workloads {
		for _, p := range peers {
			if peerMatches(p, w.labels) {
				allowed = append(allowed, w.name)
				break
			}
		}
	}
	sort.Strings(allowed)
	if strings.Join(allowed, " ") != strings.Join(valkeyClientWorkloads, " ") {
		t.Errorf("admitted workloads = %v\nwant %v", allowed, valkeyClientWorkloads)
	}
}

func TestValkeyLeavesTheReleaseWidePolicy(t *testing.T) {
	docs, _ := valkeyRender(t, valkeyProdShape...)
	wide := authDoc(docs, "NetworkPolicy", "a-dev-health")
	if wide == nil {
		t.Fatal("no release-wide policy")
	}
	var notIn []string
	for _, e := range aList(at(wide, "spec", "podSelector", "matchExpressions")) {
		if at(e, "key") == "app.kubernetes.io/component" && at(e, "operator") == "NotIn" {
			notIn = toStrings(at(e, "values"))
		}
	}
	if !contains(notIn, "valkey") {
		t.Errorf("the release-wide policy NotIn list %v does not exclude valkey", notIn)
	}
}

// (iv) every client still gets a URL: web, auth-service and the groups from the chart (envFrom of the shared ConfigMap for the
// groups); go-api from its values file, as the deploy values set it.
func TestValkeyEveryClientStillGetsItsURL(t *testing.T) {
	_, workloads := valkeyRender(t, append(append([]string{}, valkeyProdShape...), "--set", "goApi.extraEnv[0].name=VALKEY_URI", "--set", "goApi.extraEnv[0].value=redis://x:6379/1")...)
	seen := 0
	for _, w := range workloads {
		if contains(valkeyClientWorkloads, w.name) {
			seen++
			if len(w.carries) == 0 {
				t.Errorf("client %s carries no Valkey URL", w.name)
			}
		}
	}
	if seen != len(valkeyClientWorkloads) {
		t.Errorf("%d client workloads rendered, want %d", seen, len(valkeyClientWorkloads))
	}
}

// (vi) the gate is off by default and with networkPolicy.enabled=false: no Valkey policy, valkey not excluded.
func TestValkeyPolicyOffChangesNothing(t *testing.T) {
	var gateDefault, npOff []string
	for i := 0; i < len(valkeyProdShape); i++ {
		a := valkeyProdShape[i]
		if a == "valkey.networkPolicy.enabled=true" {
			gateDefault = gateDefault[:len(gateDefault)-1]
		} else {
			gateDefault = append(gateDefault, a)
		}
		if a == "valkey.networkPolicy.enabled=true" || a == "networkPolicy.enabled=true" || a == "goWorkers.pgbouncer.postgres.networkPolicyCIDR=10.0.0.0/24" {
			if len(npOff) > 0 {
				npOff = npOff[:len(npOff)-1]
			}
			continue
		}
		npOff = append(npOff, a)
	}
	for name, args := range map[string][]string{"gate default": gateDefault, "networkPolicy off": npOff} {
		t.Run(name, func(t *testing.T) {
			docs, _ := valkeyRender(t, args...)
			if valkeyPolicy(docs) != nil {
				t.Error("a Valkey policy rendered")
			}
			if wide := authDoc(docs, "NetworkPolicy", "a-dev-health"); wide != nil {
				for _, e := range aList(at(wide, "spec", "podSelector", "matchExpressions")) {
					if contains(toStrings(at(e, "values")), "valkey") {
						t.Error("the release-wide policy excludes valkey")
					}
				}
			}
		})
	}
}

// The gate renders NetworkPolicy objects only: gate on differs from gate off in NetworkPolicy manifests alone (no env, checksum, ConfigMap).
func TestValkeyGateRendersNetworkPolicyObjectsOnly(t *testing.T) {
	var gateDefault []string
	for i := 0; i < len(valkeyProdShape); i++ {
		if valkeyProdShape[i] == "valkey.networkPolicy.enabled=true" {
			gateDefault = gateDefault[:len(gateDefault)-1]
			continue
		}
		gateDefault = append(gateDefault, valkeyProdShape[i])
	}
	nonPolicy := func(args []string) string {
		docs, out, err := renderAuth(t, args...)
		if err != nil {
			t.Fatalf("render failed: %v\n%.600s", err, out)
		}
		var keep []string
		for _, d := range strings.Split(out, "\n---\n") {
			if !strings.Contains(d, "\nkind: NetworkPolicy\n") {
				keep = append(keep, d)
			}
		}
		if len(docs) == 0 {
			t.Fatal("empty render")
		}
		return strings.Join(keep, "\n---\n")
	}
	if nonPolicy(gateDefault) != nonPolicy(valkeyProdShape) {
		t.Error("with the gate on a manifest other than a NetworkPolicy differs from the gate-off render")
	}
}

func TestValkeyExtraPeersAreAdmittedAndDefaultKeepsTheNine(t *testing.T) {
	extra := append(append([]string{}, valkeyProdShape...), "--set-json", `valkey.networkPolicy.extraPeers=[{"matchLabels":{"app.kubernetes.io/component":"collector","app.kubernetes.io/name":"otel-collector"}}]`)
	docs, _ := valkeyRender(t, extra...)
	policy := valkeyPolicy(docs)
	if policy == nil {
		t.Fatal("no Valkey NetworkPolicy rendered")
	}
	peers := aList(at(aList(at(policy, "spec", "ingress")), 0, "from"))
	if len(peers) != len(valkeyClientWorkloads)+1 {
		t.Fatalf("%d peers, want %d", len(peers), len(valkeyClientWorkloads)+1)
	}
	if !peerMatches(peers[len(peers)-1], map[string]string{"app.kubernetes.io/component": "collector", "app.kubernetes.io/name": "otel-collector"}) {
		t.Errorf("last peer %v is not the extra collector peer", peers[len(peers)-1])
	}
	if ports := aList(at(policy, "spec", "ingress", 0, "ports")); len(ports) != 1 {
		t.Errorf("ports = %v, want TCP 6379 only", ports)
	}
	defDocs, _ := valkeyRender(t, valkeyProdShape...)
	if n := len(aList(at(aList(at(valkeyPolicy(defDocs), "spec", "ingress")), 0, "from"))); n != len(valkeyClientWorkloads) {
		t.Errorf("default renders %d peers, want %d", n, len(valkeyClientWorkloads))
	}
}

func TestValkeyExtraPeerWithoutLabelsIsRefusedBySchema(t *testing.T) {
	bad := append(append([]string{}, valkeyProdShape...), "--set-json", `valkey.networkPolicy.extraPeers=[{"matchLabels":{}}]`)
	if _, _, err := renderAuth(t, bad...); err == nil {
		t.Error("an extra peer with no labels rendered; it would admit every pod")
	}
}
