package docs_test

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
)

func TestAuthGrantNarrowingDocsMatchThePinAndRetryGuard(t *testing.T) {
	const (
		pinTest     = "internal/storage/postgres/authschema/grant_pins_test.go"
		chartValues = "deploy/helm/dev-health/values.yaml"
		retry       = "whole pass loses zero grants"

		platformRolesRunbook = "docs/operate/runbooks/auth-platform-roles-flip-and-rollback.md"
		helpersTemplate      = "deploy/helm/dev-health/templates/_helpers.tpl"
	)
	d := realTree(t)
	source, err := d.read(pinTest)
	if err != nil {
		t.Fatal(err)
	}
	count := regexp.MustCompile(`(?m)^\s*ssoProvidersOffLostRows\s*=\s*([0-9]+)[ \t]*$`).FindStringSubmatch(source)
	if count == nil {
		t.Fatalf("%s: missing ssoProvidersOffLostRows count", pinTest)
	}
	netLosses := fmt.Sprintf("%s net losses; UPDATE(updated_at) survives", count[1])

	for _, c := range []struct {
		name    string
		path    string
		heading string
		want    string
	}{
		{"sso_provider_routes", authConfigPage, "### SSO provider routes", netLosses},
		{"users_owned", authConfigPage, "### Users owned", netLosses},
		{"chart_acknowledgement", chartValues, "", netLosses},
		{"platform_roles_retry", "docs/operate/runbooks/auth-platform-roles-flip-and-rollback.md", "## Before the flip", retry},
		{"workload_reader_retry", authConfigPage, "## auth-migrate", retry},
		{"acr_migration_retry", "docs/operate/security/acr-service-credential-migration.md", "## Prerequisites", retry},
		{"acr_authority_retry", "docs/reference/auth/acr-credential-authority.md", "## Settings", retry},
	} {
		t.Run(c.name, func(t *testing.T) {
			page, err := d.read(c.path)
			if err != nil {
				t.Fatal(err)
			}
			var section string
			if c.path == chartValues {
				_, comment, found := strings.Cut(page, "    # -- Acknowledges ONE deliberate narrowing")
				if !found {
					t.Fatal("missing acknowledgement comment in " + c.path)
				}
				section, _, found = strings.Cut(comment, "\n    acknowledgeGrantNarrowing:")
				if !found {
					t.Fatal("missing acknowledgeGrantNarrowing in " + c.path)
				}
				section = strings.ReplaceAll(section, "\n    #", "\n")
			} else {
				var found bool
				section, found = sectionOf(page, c.heading)
				if !found {
					t.Fatalf("%s: missing section %q", c.path, c.heading)
				}
			}
			plain := strings.Join(strings.Fields(strings.ReplaceAll(section, "`", "")), " ")
			if !strings.Contains(" "+plain, " "+c.want) {
				t.Errorf("%s: missing %q", c.path, c.want)
			}
		})
	}

	const criterion = "equals the digest of the whole loss set of the grants pass"
	for _, c := range []struct {
		name    string
		path    string
		heading string
	}{
		{"criterion_sso_provider_routes", authConfigPage, "### SSO provider routes"},
		{"criterion_org_write_routes", authConfigPage, "### Organization write routes"},
		{"criterion_users_owned", authConfigPage, "### Users owned"},
		{"criterion_chart_acknowledgement", chartValues, ""},
		{"criterion_platform_roles_rollback", platformRolesRunbook, "## Rollback"},
	} {
		t.Run(c.name, func(t *testing.T) {
			page, err := d.read(c.path)
			if err != nil {
				t.Fatal(err)
			}
			section := page
			if c.path == chartValues {
				_, comment, found := strings.Cut(page, "    # -- Acknowledges ONE deliberate narrowing")
				if !found {
					t.Fatal("missing acknowledgement comment in " + c.path)
				}
				section, _, found = strings.Cut(comment, "\n    acknowledgeGrantNarrowing:")
				if !found {
					t.Fatal("missing acknowledgeGrantNarrowing in " + c.path)
				}
				section = strings.ReplaceAll(section, "\n    #", "\n")
			} else {
				var found bool
				section, found = sectionOf(page, c.heading)
				if !found {
					t.Fatalf("%s: missing section %q", c.path, c.heading)
				}
			}
			plain := strings.Join(strings.Fields(strings.ReplaceAll(section, "`", "")), " ")
			if !strings.Contains(plain, criterion) {
				t.Errorf("%s: missing the pin criterion %q", c.path, criterion)
			}
			if c.path == platformRolesRunbook && strings.Contains(plain, "a roll that also changes the workload reader list") {
				t.Errorf("%s: blanket workload reader list exception: a roll that changes the list can keep the pinned loss set", c.path)
			}
		})
	}

	helpers, err := d.read(helpersTemplate)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.Join(strings.Fields(helpers), " "), "the role holds none of them") {
		t.Errorf("%s: the SSO switch comment says the role holds none of the grants: UPDATE(updated_at) stays through the sign-in write grant", helpersTemplate)
	}
}
