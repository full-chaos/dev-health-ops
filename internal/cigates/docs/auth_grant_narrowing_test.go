package docs_test

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
)

const (
	grantPinTest      = "internal/storage/postgres/authschema/grant_pins_test.go"
	grantOrgPinTest   = "internal/storage/postgres/authschema/orgwrite_ack_test.go"
	grantChartValues  = "deploy/helm/dev-health/values.yaml"
	grantRunbook      = "docs/operate/runbooks/auth-platform-roles-flip-and-rollback.md"
	grantHelpers      = "deploy/helm/dev-health/templates/_helpers.tpl"
	grantAcrMigration = "docs/operate/security/acr-service-credential-migration.md"
	grantAcrAuthority = "docs/reference/auth/acr-credential-authority.md"
)

func TestAuthGrantNarrowingDocsMatchThePinAndRetryGuard(t *testing.T) {
	for _, p := range authGrantNarrowingProblems(realTree(t)) {
		t.Error(p)
	}
}

// grantNarrowingPlain returns the section (or, for the chart, the acknowledgement comment) of a page as plain text:
// backticks removed, white space collapsed.
func grantNarrowingPlain(d docTree, path, heading string) (string, error) {
	page, err := d.read(path)
	if err != nil {
		return "", err
	}
	var section string
	if path == grantChartValues {
		_, comment, found := strings.Cut(page, "    # -- Acknowledges ONE deliberate narrowing")
		if !found {
			return "", fmt.Errorf("missing acknowledgement comment in %s", path)
		}
		section, _, found = strings.Cut(comment, "\n    acknowledgeGrantNarrowing:")
		if !found {
			return "", fmt.Errorf("missing acknowledgeGrantNarrowing in %s", path)
		}
		section = strings.ReplaceAll(section, "\n    #", "\n")
	} else {
		var found bool
		section, found = sectionOf(page, heading)
		if !found {
			return "", fmt.Errorf("%s: missing section %q", path, heading)
		}
	}
	return strings.Join(strings.Fields(strings.ReplaceAll(section, "`", "")), " "), nil
}

func authGrantNarrowingProblems(d docTree) []string {
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	const retry = "whole pass loses zero grants"

	source, err := d.read(grantPinTest)
	if err != nil {
		return append(problems, err.Error())
	}
	count := regexp.MustCompile(`(?m)^\s*ssoProvidersOffLostRows\s*=\s*([0-9]+)[ \t]*$`).FindStringSubmatch(source)
	if count == nil {
		return append(problems, grantPinTest+": missing ssoProvidersOffLostRows count")
	}
	netLosses := fmt.Sprintf("%s net losses; UPDATE(updated_at) survives", count[1])

	for _, c := range []struct{ name, path, heading, want string }{
		{"sso_provider_routes", authConfigPage, "### SSO provider routes", netLosses},
		{"users_owned", authConfigPage, "### Users owned", netLosses},
		{"chart_acknowledgement", grantChartValues, "", netLosses},
		{"platform_roles_retry", grantRunbook, "## Before the flip", retry},
		{"workload_reader_retry", authConfigPage, "## auth-migrate", retry},
		{"acr_migration_retry", grantAcrMigration, "## Prerequisites", retry},
		{"acr_authority_retry", grantAcrAuthority, "## Settings", retry},
	} {
		plain, err := grantNarrowingPlain(d, c.path, c.heading)
		if err != nil {
			add("%s: %v", c.name, err)
			continue
		}
		if !strings.Contains(" "+plain, " "+c.want) {
			add("%s: %s: missing %q", c.name, c.path, c.want)
		}
	}

	const criterion = "equals the digest of the whole loss set of the grants pass"
	for _, c := range []struct{ name, path, heading string }{
		{"criterion_sso_provider_routes", authConfigPage, "### SSO provider routes"},
		{"criterion_org_write_routes", authConfigPage, "### Organization write routes"},
		{"criterion_users_owned", authConfigPage, "### Users owned"},
		{"criterion_chart_acknowledgement", grantChartValues, ""},
		{"criterion_platform_roles_rollback", grantRunbook, "## Rollback"},
	} {
		plain, err := grantNarrowingPlain(d, c.path, c.heading)
		if err != nil {
			add("%s: %v", c.name, err)
			continue
		}
		if !strings.Contains(plain, criterion) {
			add("%s: %s: missing the pin criterion %q", c.name, c.path, criterion)
		}
		if c.path == grantRunbook && strings.Contains(plain, "a roll that also changes the workload reader list") {
			add("%s: %s: blanket workload reader list exception: a roll that changes the list can keep the pinned loss set", c.name, c.path)
		}
	}

	helpers, err := d.read(grantHelpers)
	if err != nil {
		return append(problems, err.Error())
	}
	if strings.Contains(strings.Join(strings.Fields(helpers), " "), "the role holds none of them") {
		add("%s: the SSO switch comment says the role holds none of the grants: UPDATE(updated_at) stays through the sign-in write grant", grantHelpers)
	}
	return problems
}

// grantPlantDigest reads a 16-hex digest const from a pin source and returns it.
func grantPlantDigest(t *testing.T, d docTree, path, name string) string {
	t.Helper()
	source, err := d.read(path)
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^\s*(?:const\s+)?` + name + `\s*=\s*"([0-9a-f]{16})"`).FindStringSubmatch(source)
	if m == nil {
		t.Fatalf("%s: missing digest const %s", path, name)
	}
	return m[1]
}

// grantPlantFlip changes the last hex char of a digest.
func grantPlantFlip(digest string) string {
	if strings.HasSuffix(digest, "f") {
		return digest[:len(digest)-1] + "e"
	}
	return digest[:len(digest)-1] + "f"
}

// grantPlantLine replaces the single line of rel that starts with prefix.
func grantPlantLine(t *testing.T, d docTree, rel, prefix, repl string) docTree {
	t.Helper()
	text, err := d.read(rel)
	if err != nil {
		t.Fatal(err)
	}
	var line string
	n := 0
	for _, l := range strings.Split(text, "\n") {
		if strings.HasPrefix(l, prefix) {
			line = l
			n++
		}
	}
	if n != 1 {
		t.Fatalf("plant anchor %q starts %d lines in %s, want exactly 1", prefix, n, rel)
	}
	return d.edit(t, rel, line, repl)
}

func TestAuthGrantNarrowingGuardCatchesEachPlant(t *testing.T) {
	real := realTree(t)
	t.Run("control/unplanted real tree", func(t *testing.T) {
		if got := authGrantNarrowingProblems(real); len(got) > 0 {
			t.Fatalf("the real tree has problems:\n%s", strings.Join(got, "\n"))
		}
	})

	const retryOld = "refuses and rolls back the grant changes"
	const retryNew = "refuses and commits the grant changes"
	retryPlant := func(path string) func(*testing.T, docTree) docTree {
		return func(t *testing.T, d docTree) docTree { return d.edit(t, path, retryOld, retryNew) }
	}
	ssoDigest := grantPlantDigest(t, real, grantPinTest, "ssoProvidersOffAckDigest")
	orgDigest := grantPlantDigest(t, real, grantOrgPinTest, "orgWritesOffAckDigest")

	for _, p := range []struct {
		name string
		tree func(t *testing.T, d docTree) docTree
	}{
		{"G1_sso_digest_changed", func(t *testing.T, d docTree) docTree {
			return d.edit(t, authConfigPage, ssoDigest, grantPlantFlip(ssoDigest))
		}},
		{"G1b_org_writes_digest_changed", func(t *testing.T, d docTree) docTree {
			return d.edit(t, authConfigPage, orgDigest, grantPlantFlip(orgDigest))
		}},
		{"G2_retry_platform_roles_runbook", retryPlant(grantRunbook)},
		{"G2_retry_workload_reader_config", retryPlant(authConfigPage)},
		{"G2_retry_acr_migration", retryPlant(grantAcrMigration)},
		{"G2_retry_acr_authority", retryPlant(grantAcrAuthority)},
		{"G3_heading_and_section_in_html_comment", func(t *testing.T, d docTree) docTree {
			d = d.edit(t, authConfigPage, "### SSO provider routes\n", "<!--\n### SSO provider routes\n")
			return d.edit(t, authConfigPage, "### Organization write routes\n", "-->\n### Organization write routes\n")
		}},
		{"G3_old_text_in_comment_visible_text_loses_count", func(t *testing.T, d docTree) docTree {
			d = d.edit(t, authConfigPage, "the digest of these 30 net losses", "the digest of these net losses")
			return d.edit(t, authConfigPage, "### SSO provider routes\n", "### SSO provider routes\n\n<!-- 30 net losses; `UPDATE(updated_at)` survives -->\n")
		}},
		{"G4_rollback_step_2_reworded", func(t *testing.T, d docTree) docTree {
			return grantPlantLine(t, d, grantRunbook, "2. Set `authService.platformRolesOwned: false`",
				"2. Whenever authService.migrate.workloadReaderRoles changes, leave the acknowledgement empty.")
		}},
		{"G4_helper_comment_reworded", func(t *testing.T, d docTree) docTree {
			return d.edit(t, grantHelpers, "Off (the default) the role holds none of those route grants;\nUPDATE(updated_at) stays through the sign-in write grant.",
				"With the switch off, the role retains no SSO provider grants.")
		}},
	} {
		t.Run("plant/"+p.name, func(t *testing.T) {
			if got := authGrantNarrowingProblems(p.tree(t, real)); len(got) == 0 {
				t.Fatalf("planted defect %q: the guard found nothing", p.name)
			}
		})
	}
}
