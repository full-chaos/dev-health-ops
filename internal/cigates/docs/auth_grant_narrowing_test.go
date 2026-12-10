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

var htmlComment = regexp.MustCompile(`(?s)<!--.*?-->`)

// grantNarrowingPlainText removes backticks and collapses white space.
func grantNarrowingPlainText(s string) string {
	return strings.Join(strings.Fields(strings.ReplaceAll(s, "`", "")), " ")
}

var grantParagraphStart = regexp.MustCompile(`^\s*(?:[-*] |[0-9]+\. |\|)`)

// grantNarrowingParagraphs splits a section into paragraphs: a blank line, a list item or a table row starts a new one.
func grantNarrowingParagraphs(section string) []string {
	var out []string
	var cur []string
	flush := func() {
		if len(cur) > 0 {
			out = append(out, grantNarrowingPlainText(strings.Join(cur, "\n")))
			cur = nil
		}
	}
	for _, l := range strings.Split(section, "\n") {
		if strings.TrimSpace(l) == "" {
			flush()
			continue
		}
		if grantParagraphStart.MatchString(l) {
			flush()
		}
		cur = append(cur, l)
	}
	flush()
	return out
}

// grantNarrowingHas reports whether plain holds want as a whole token: no letter, digit or underscore touches either
// end, so a digest or a pin test name with an extra character does not match.
func grantNarrowingHas(plain, want string) bool {
	return regexp.MustCompile(`(?:^|[^0-9A-Za-z_])` + regexp.QuoteMeta(want) + `(?:$|[^0-9A-Za-z_])`).MatchString(plain)
}

// grantNarrowingRead reads a page with its HTML comments removed.
func grantNarrowingRead(d docTree, path string) (string, error) {
	page, err := d.read(path)
	if err != nil {
		return "", err
	}
	return htmlComment.ReplaceAllString(page, ""), nil
}

// grantNarrowingChartComment returns the acknowledgement comment of the chart values.
func grantNarrowingChartComment(page string) (string, error) {
	_, comment, found := strings.Cut(page, "    # -- Acknowledges ONE deliberate narrowing")
	if !found {
		return "", fmt.Errorf("missing acknowledgement comment in %s", grantChartValues)
	}
	section, _, found := strings.Cut(comment, "\n    acknowledgeGrantNarrowing:")
	if !found {
		return "", fmt.Errorf("missing acknowledgeGrantNarrowing in %s", grantChartValues)
	}
	return strings.ReplaceAll(section, "\n    #", "\n"), nil
}

// grantNarrowingHelperComment returns the {{/* */}} block of _helpers.tpl that holds the anchor.
func grantNarrowingHelperComment(page, anchor string) (string, error) {
	for _, block := range strings.Split(page, "{{/*") {
		body, _, closed := strings.Cut(block, "*/}}")
		if closed && strings.Contains(body, anchor) {
			return body, nil
		}
	}
	return "", fmt.Errorf("%s: missing the comment block that holds %q", grantHelpers, anchor)
}

func authGrantNarrowingProblems(d docTree) []string {
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	digestOf := func(path, name string) string {
		source, err := d.read(path)
		if err != nil {
			add("%v", err)
			return ""
		}
		m := regexp.MustCompile(`(?m)^\s*(?:const\s+)?` + name + `\s*=\s*"([0-9a-f]{16})"`).FindStringSubmatch(source)
		if m == nil {
			add("%s: missing digest const %s", path, name)
			return ""
		}
		return m[1]
	}

	source, err := d.read(grantPinTest)
	if err != nil {
		return append(problems, err.Error())
	}
	count := regexp.MustCompile(`(?m)^\s*ssoProvidersOffLostRows\s*=\s*([0-9]+)[ \t]*$`).FindStringSubmatch(source)
	if count == nil {
		return append(problems, grantPinTest+": missing ssoProvidersOffLostRows count")
	}
	netLosses := fmt.Sprintf("%s net losses; UPDATE(updated_at) survives", count[1])
	ssoDigest := digestOf(grantPinTest, "ssoProvidersOffAckDigest")
	orgDigest := digestOf(grantOrgPinTest, "orgWritesOffAckDigest")
	for _, name := range []string{"TestThePlatformRolesOffAckDigest", "TestThePlatformRolesOffAckHoldsWithoutAWorkloadReader"} {
		if !strings.Contains(source, "func "+name+"(") {
			add("%s: missing pin test %s", grantPinTest, name)
		}
	}

	const (
		criterion = "equals the digest of the whole loss set of the grants pass"
		retryPass = "retry clears the narrowing guard only if the whole pass loses zero grants that the guard counts"
		retryRoll = "the guard refuses and rolls back the grant changes"
		ackAnchor = "acknowledgeGrantNarrowing"
		ssoOrder  = "remove AUTH_SSO_PROVIDERS_OWNED from goApi.extraEnv and roll go-api first"
	)

	// Each case binds its phrases to ONE paragraph of the section: the one that names the anchor.
	for _, c := range []struct {
		name, path, heading, anchor string
		wants                       []string
	}{
		{"sso_provider_routes", authConfigPage, "### SSO provider routes", ackAnchor, []string{netLosses, ssoDigest, criterion, ssoOrder}},
		{"org_write_routes", authConfigPage, "### Organization write routes", ackAnchor, []string{orgDigest, criterion}},
		{"users_owned", authConfigPage, "### Users owned", ackAnchor, []string{netLosses, criterion}},
		{"chart_acknowledgement", grantChartValues, "", "-ack-grant-narrowing", []string{netLosses, criterion}},
		{"platform_roles_retry", grantRunbook, "## Before the flip", ackAnchor, []string{retryPass, retryRoll}},
		{"workload_reader_retry", authConfigPage, "## auth-migrate", "AUTH_WORKLOAD_READER_ROLES | Optional", []string{retryPass, retryRoll}},
		{"acr_migration_retry", grantAcrMigration, "## Prerequisites", "AUTH_WORKLOAD_READER_ROLES", []string{retryPass, retryRoll}},
		{"acr_authority_retry", grantAcrAuthority, "## Settings", "AUTH_WORKLOAD_READER_ROLES", []string{retryPass, retryRoll}},
		{"platform_roles_rollback", grantRunbook, "## Rollback", ackAnchor, []string{
			criterion, "the lost list decides", "TestThePlatformRolesOffAckDigest", "TestThePlatformRolesOffAckHoldsWithoutAWorkloadReader",
		}},
	} {
		page, err := grantNarrowingRead(d, c.path)
		if err != nil {
			add("%s: %v", c.name, err)
			continue
		}
		var paragraphs []string
		if c.path == grantChartValues {
			comment, err := grantNarrowingChartComment(page)
			if err != nil {
				add("%s: %v", c.name, err)
				continue
			}
			paragraphs = []string{grantNarrowingPlainText(comment)}
		} else {
			section, found := sectionOf(page, c.heading)
			if !found {
				add("%s: %s: missing section %q", c.name, c.path, c.heading)
				continue
			}
			paragraphs = grantNarrowingParagraphs(section)
		}
		anchored := false
		for _, p := range paragraphs {
			if !strings.Contains(p, c.anchor) {
				continue
			}
			anchored = true
			for _, want := range c.wants {
				if want != "" && !grantNarrowingHas(p, want) {
					add("%s: %s: the paragraph that names %s misses %q", c.name, c.path, c.anchor, want)
				}
			}
		}
		if !anchored {
			add("%s: %s: no paragraph of %q names %s", c.name, c.path, c.heading, c.anchor)
		}
	}

	helpers, err := grantNarrowingRead(d, grantHelpers)
	if err != nil {
		return append(problems, err.Error())
	}
	block, err := grantNarrowingHelperComment(helpers, "authService.ssoProvidersOwned is on")
	if err != nil {
		return append(problems, err.Error())
	}
	if !strings.Contains(grantNarrowingPlainText(block), "UPDATE(updated_at) stays through the sign-in write grant") {
		add("%s: the SSO switch comment misses %q", grantHelpers, "UPDATE(updated_at) stays through the sign-in write grant")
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
		want []string
		tree func(t *testing.T, d docTree) docTree
	}{
		{"G1_sso_digest_changed", []string{"sso_provider_routes: ", "misses \"" + ssoDigest + "\""}, func(t *testing.T, d docTree) docTree {
			return d.edit(t, authConfigPage, ssoDigest, grantPlantFlip(ssoDigest))
		}},
		{"G1b_org_writes_digest_changed", []string{"org_write_routes: ", "misses \"" + orgDigest + "\""}, func(t *testing.T, d docTree) docTree {
			return d.edit(t, authConfigPage, orgDigest, grantPlantFlip(orgDigest))
		}},
		{"G2_retry_platform_roles_runbook", []string{"platform_roles_retry: ", "misses \"the guard " + retryOld + "\""}, retryPlant(grantRunbook)},
		{"G2_retry_workload_reader_config", []string{"workload_reader_retry: ", "misses \"the guard " + retryOld + "\""}, retryPlant(authConfigPage)},
		{"G2_retry_acr_migration", []string{"acr_migration_retry: ", "misses \"the guard " + retryOld + "\""}, retryPlant(grantAcrMigration)},
		{"G2_retry_acr_authority", []string{"acr_authority_retry: ", "misses \"the guard " + retryOld + "\""}, retryPlant(grantAcrAuthority)},
		{"G6_sso_switch_off_order_reworded", []string{"sso_provider_routes: ", "misses \"remove AUTH_SSO_PROVIDERS_OWNED from goApi.extraEnv and roll go-api first\""}, func(t *testing.T, d docTree) docTree {
			return d.edit(t, authConfigPage, "from `goApi.extraEnv` and roll go-api first (the go-api render", "from `goApi.extraEnv` and roll go-api afterwards (the go-api render")
		}},
		{"G3_heading_and_section_in_html_comment", []string{"sso_provider_routes: ", "missing section \"### SSO provider routes\""}, func(t *testing.T, d docTree) docTree {
			d = d.edit(t, authConfigPage, "### SSO provider routes\n", "<!--\n### SSO provider routes\n")
			return d.edit(t, authConfigPage, "### Organization write routes\n", "-->\n### Organization write routes\n")
		}},
		{"G3_old_text_in_comment_visible_text_loses_count", []string{"sso_provider_routes: ", "net losses; UPDATE(updated_at) survives\""}, func(t *testing.T, d docTree) docTree {
			d = d.edit(t, authConfigPage, "the digest of these 30 net losses", "the digest of these net losses")
			return d.edit(t, authConfigPage, "### SSO provider routes\n", "### SSO provider routes\n\n<!-- 30 net losses; `UPDATE(updated_at)` survives -->\n")
		}},
		{"G4_rollback_rule_reworded", []string{"platform_roles_rollback: ", "misses \"the lost list decides\""}, func(t *testing.T, d docTree) docTree {
			return d.edit(t, grantRunbook, "can give either pin's list or another list; the lost list decides.",
				"can give either pin's list or another list, so leave the acknowledgement empty whenever the workload reader list changes.")
		}},
		{"G4_helper_comment_reworded", []string{"the SSO switch comment misses"}, func(t *testing.T, d docTree) docTree {
			return d.edit(t, grantHelpers, "Off (the default) the role holds none of those route grants;\nUPDATE(updated_at) stays through the sign-in write grant.",
				"With the switch off, the role retains no SSO provider grants.")
		}},
		{"G5_sso_digest_extended", []string{"sso_provider_routes: ", "misses \"" + ssoDigest + "\""}, func(t *testing.T, d docTree) docTree {
			return d.edit(t, authConfigPage, ssoDigest, ssoDigest+"A")
		}},
		{"G5b_org_writes_digest_extended", []string{"org_write_routes: ", "misses \"" + orgDigest + "\""}, func(t *testing.T, d docTree) docTree {
			return d.edit(t, authConfigPage, orgDigest, orgDigest+"A")
		}},
		{"G5c_platform_pin_test_name_extended", []string{"platform_roles_rollback: ", "misses \"TestThePlatformRolesOffAckDigest\""}, func(t *testing.T, d docTree) docTree {
			return d.edit(t, grantRunbook, "`TestThePlatformRolesOffAckDigest` pins", "`TestThePlatformRolesOffAckDigest2` pins")
		}},
	} {
		t.Run("plant/"+p.name, func(t *testing.T) {
			got := authGrantNarrowingProblems(p.tree(t, real))
			if len(got) == 0 {
				t.Fatalf("planted defect %q: the guard found nothing", p.name)
			}
			for _, problem := range got {
				matched := true
				for _, w := range p.want {
					matched = matched && strings.Contains(problem, w)
				}
				if matched {
					return
				}
			}
			t.Fatalf("planted defect %q: no problem names %q; got:\n%s", p.name, p.want, strings.Join(got, "\n"))
		})
	}
}
