package contracts

import (
	"encoding/json"
	"sort"
	"strings"
	"testing"
)

const inventoryDiffFile = "credential-inventory-wave0-diff.tsv"

// wave0ClassIDs are the classes of the registry at the Wave 0 base (commit f36ffe29fb).
var wave0ClassIDs = []string{
	"acr_client_credential", "acr_device_flow_code", "acr_web_assertion", "acr_workload_identity_exchange",
	"auth_js_browser_session", "effective_principal_envelope", "email_verification_token", "external_push_ingest_token",
	"github_app_installation_token", "github_webhook_signature", "gitlab_webhook_signature", "impersonation_session",
	"infrastructure_deployment_credentials", "internal_svc_acr_token", "internal_svc_authsess_token", "internal_svc_worker_token",
	"jira_webhook_signature", "kubernetes_sa_token_exchange", "license_key", "link_credential", "llm_api_keys",
	"ops_access_token_hs256", "ops_refresh_token", "org_context_header", "org_invite_token", "pagerduty_oauth_credential",
	"pagerduty_webhook_signature", "password_reset_token", "refresh_credential", "social_oauth_exchange", "sso_oidc_exchange",
	"sso_saml_exchange", "stripe_webhook_signature", "user_access_token", "workload_bootstrap_credential", "workload_token",
}

type diffRow struct{ change, reason string }

// parseInventoryDiff reads the tsv: class_id, wave0_status, status_now, change, changed_fields, reason.
func parseInventoryDiff(raw string) (map[string]diffRow, []string) {
	rows := map[string]diffRow{}
	var problems []string
	for _, line := range strings.Split(raw, "\n") {
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "class_id\t") {
			continue
		}
		cells := strings.Split(line, "\t")
		if len(cells) != 6 {
			problems = append(problems, "row without 6 cells: "+line)
			continue
		}
		rows[cells[0]] = diffRow{change: strings.TrimSpace(cells[3]), reason: strings.TrimSpace(cells[5])}
	}
	return rows, problems
}

// inventoryDiffViolations names every gap between the registry, the Wave 0 id list and the diff table.
func inventoryDiffViolations(registry []string, rows map[string]diffRow) []string {
	var out []string
	inRegistry := map[string]bool{}
	for _, id := range registry {
		inRegistry[id] = true
		if _, ok := rows[id]; !ok {
			out = append(out, id+": registry class has no diff row")
		}
	}
	for _, id := range wave0ClassIDs {
		if !inRegistry[id] {
			if row, ok := rows[id]; !ok || row.change != "removed" {
				out = append(out, id+": Wave 0 class is gone from the registry and is not a removed row")
			}
		}
	}
	wave0 := map[string]bool{}
	for _, id := range wave0ClassIDs {
		wave0[id] = true
	}
	for id, row := range rows {
		if strings.TrimSpace(row.reason) == "" || row.reason == "-" {
			out = append(out, id+": empty reason")
		}
		switch row.change {
		case "added":
			if wave0[id] {
				out = append(out, id+": marked added but is a Wave 0 class")
			}
		case "changed", "retired", "removed":
			if !wave0[id] {
				out = append(out, id+": marked "+row.change+" but is not a Wave 0 class")
			}
		default:
			out = append(out, id+": unknown change "+row.change)
		}
	}
	sort.Strings(out)
	return out
}

func registryClassIDs(t *testing.T, raw []byte) []string {
	t.Helper()
	var document struct {
		Classes []struct {
			ClassID string `json:"class_id"`
		} `json:"classes"`
	}
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, c := range document.Classes {
		ids = append(ids, c.ClassID)
	}
	if len(ids) == 0 {
		t.Fatal("credential classes: no class read")
	}
	return ids
}

func TestEveryCredentialClassHasAWave0DiffRowWithAReason(t *testing.T) {
	rows, problems := parseInventoryDiff(string(readContractFile(t, inventoryDiffFile)))
	if len(rows) == 0 {
		t.Fatal("the Wave 0 diff table has no row")
	}
	for _, p := range problems {
		t.Error(p)
	}
	for _, v := range inventoryDiffViolations(registryClassIDs(t, readContractFile(t, "credential-classes.json")), rows) {
		t.Error(v)
	}
}

func TestTheWave0DiffGateRefusesEachPlantedGap(t *testing.T) {
	good := map[string]diffRow{"a": {"changed", "why"}, "b": {"added", "why"}}
	saved := wave0ClassIDs
	defer func() { wave0ClassIDs = saved }()
	wave0ClassIDs = []string{"a"}
	if v := inventoryDiffViolations([]string{"a", "b"}, good); len(v) != 0 {
		t.Fatalf("clean input refused: %v", v)
	}
	cases := map[string]struct {
		registry []string
		rows     map[string]diffRow
	}{
		"a new class with no row":      {[]string{"a", "b", "c"}, good},
		"an empty reason":              {[]string{"a", "b"}, map[string]diffRow{"a": {"changed", " "}, "b": {"added", "why"}}},
		"a Wave 0 class silently gone": {[]string{"b"}, map[string]diffRow{"b": {"added", "why"}}},
		"an added row for a Wave 0 id": {[]string{"a", "b"}, map[string]diffRow{"a": {"added", "why"}, "b": {"added", "why"}}},
	}
	for name, c := range cases {
		if v := inventoryDiffViolations(c.registry, c.rows); len(v) == 0 {
			t.Errorf("%s: not refused", name)
		}
	}
}

type anchorCensus struct{ ops, acr, web, opsPython int }

func countAnchors(o any, c *anchorCensus) {
	switch v := o.(type) {
	case map[string]any:
		path, _ := v["path"].(string)
		repo, _ := v["repo"].(string)
		if _, hasLine := v["line"]; hasLine && path != "" && repo != "" {
			switch repo {
			case "ops":
				c.ops++
				if strings.HasSuffix(path, ".py") {
					c.opsPython++
				}
			case "acr":
				c.acr++
			case "web":
				c.web++
			}
		}
		for _, x := range v {
			countAnchors(x, c)
		}
	case []any:
		for _, x := range v {
			countAnchors(x, c)
		}
	}
}

func anchorCensusOf(t *testing.T, raw []byte) anchorCensus {
	t.Helper()
	var document any
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	var c anchorCensus
	countAnchors(document, &c)
	return c
}

func TestTheAnchorCensusReadsAnchorsAndNoOpsAnchorIsPython(t *testing.T) {
	c := anchorCensusOf(t, readContractFile(t, "credential-classes.json"))
	if c.ops == 0 {
		t.Fatal("zero ops anchors read: the census measured nothing")
	}
	if c.opsPython != 0 {
		t.Errorf("%d ops anchors end in .py: the Python tree is deleted", c.opsPython)
	}
	if c.acr != 50 || c.web != 20 {
		t.Errorf("foreign anchors: acr %d (want 50), web %d (want 20); re-pin this count with the registry change", c.acr, c.web)
	}
}

func TestTheAnchorCensusRefusesEachPlantedDefect(t *testing.T) {
	if c := anchorCensusOf(t, []byte(`{"classes":[]}`)); c.ops != 0 {
		t.Fatalf("empty registry read %d ops anchors", c.ops)
	}
	c := anchorCensusOf(t, []byte(`{"x":[{"repo":"ops","path":"a.py","line":1},{"repo":"acr","path":"b.go","line":2}]}`))
	if c.ops != 1 || c.opsPython != 1 || c.acr != 1 {
		t.Fatalf("planted .py ops anchor not counted: %+v", c)
	}
}
