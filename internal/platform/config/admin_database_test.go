package config

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

// The admin users and orgs verbs take the first DSN configured of
// MIGRATION_DATABASE_URI, API_DATABASE_URI and POSTGRES_URI: a worker pod's
// POSTGRES_URI is the domain role, which cannot write users. MIGRATION_* beside
// API_DATABASE_URI is refused (TestResolveAdminDatabaseRefusesMigrationNamesBesideAPIDatabase).
func TestResolveAdminDatabaseOrder(t *testing.T) {
	const (
		migration = "postgresql://mig@migration-host/db"
		api       = "postgresql://api@api-host/db"
		domain    = "postgresql://dom@domain-host/db"
	)
	for _, testCase := range []struct {
		name       string
		env        map[string]string
		wantSource string
		want       string
	}{
		{"migration wins over postgres", map[string]string{"MIGRATION_DATABASE_URI": migration, "POSTGRES_URI": domain}, "MIGRATION_DATABASE_URI", migration},
		{"migration alone", map[string]string{"MIGRATION_DATABASE_URI": migration}, "MIGRATION_DATABASE_URI", migration},
		{"empty migration beside api is not configured", map[string]string{"MIGRATION_DATABASE_URI": "", "API_DATABASE_URI": api}, "API_DATABASE_URI", api},
		{"api wins over postgres", map[string]string{"API_DATABASE_URI": api, "POSTGRES_URI": domain}, "API_DATABASE_URI", api},
		{"api alone", map[string]string{"API_DATABASE_URI": api}, "API_DATABASE_URI", api},
		{"api component form wins over postgres", map[string]string{"DEV_HEALTH_PG_API_HOST": "api-host", "DEV_HEALTH_PG_API_USER": "api", "DEV_HEALTH_PG_DB": "db", "POSTGRES_URI": domain}, "API_DATABASE_URI", "postgresql://api@api-host:5432/db"},
		{"api driver scheme normalized", map[string]string{"API_DATABASE_URI": "postgresql+asyncpg://api@api-host/db", "POSTGRES_URI": domain}, "API_DATABASE_URI", api},
		{"empty api is not configured", map[string]string{"MIGRATION_DATABASE_URI": "", "API_DATABASE_URI": "", "POSTGRES_URI": domain}, "POSTGRES_URI", domain},
		{"postgres alone", map[string]string{"POSTGRES_URI": domain}, "POSTGRES_URI", domain},
		{"blank api is not configured", map[string]string{"API_DATABASE_URI": "   ", "POSTGRES_URI": domain}, "POSTGRES_URI", domain},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			lookup := func(key string) (string, bool) { value, ok := testCase.env[key]; return value, ok }
			var stderr bytes.Buffer
			got, source, ok := ResolveAdminDatabase(lookup, &stderr)
			if !ok || source != testCase.wantSource || got.Reveal() != testCase.want {
				t.Fatalf("resolved %q from %s (ok %v, stderr %q), want %q from %s", got.Reveal(), source, ok, stderr.String(), testCase.want, testCase.wantSource)
			}
		})
	}
}

func TestResolveAdminDatabaseWithNoDSNNamesTheGoAPIPod(t *testing.T) {
	for _, env := range []map[string]string{{}, {"POSTGRES_URI": ""}, {"POSTGRES_URI": "   "}, {"API_DATABASE_URI": "  ", "POSTGRES_URI": " "}} {
		var stderr bytes.Buffer
		lookup := func(key string) (string, bool) { value, ok := env[key]; return value, ok }
		_, source, ok := ResolveAdminDatabase(lookup, &stderr)
		if ok || !strings.Contains(stderr.String(), NoAdminDatabaseMessage) || !strings.Contains(NoAdminDatabaseMessage, "go-api pod") {
			t.Fatalf("env %q: resolved from %q (ok %v), stderr %q", env, source, ok, stderr.String())
		}
	}
}

// In the go-api pod (API_DATABASE_URI configured) the verbs resolve the api role only: any MIGRATION_* name set beside
// it is refused by name, with no DSN returned and no value printed.
func TestResolveAdminDatabaseRefusesMigrationNamesBesideAPIDatabase(t *testing.T) {
	const (
		migration = "postgresql://mig:migpass_q7z4@migration-host/db"
		api       = "postgresql://api@api-host/db"
	)
	apiForms := map[string]map[string]string{
		"api uri":       {"API_DATABASE_URI": api},
		"api component": {"DEV_HEALTH_PG_API_HOST": "api-host", "DEV_HEALTH_PG_API_USER": "api", "DEV_HEALTH_PG_DB": "db"},
	}
	migrationForms := []struct {
		name, key string
		env       map[string]string
	}{
		{"migration uri", "MIGRATION_DATABASE_URI", map[string]string{"MIGRATION_DATABASE_URI": migration}},
		{"migration uri file", "MIGRATION_DATABASE_URI_FILE", map[string]string{"MIGRATION_DATABASE_URI_FILE": "/nonexistent/migration-uri"}},
		{"migration component host", "DEV_HEALTH_MIGRATION_PG_HOST", map[string]string{"DEV_HEALTH_MIGRATION_PG_HOST": "migration-host", "DEV_HEALTH_MIGRATION_PG_USER": "mig"}},
		{"migration component password only", "DEV_HEALTH_MIGRATION_PG_PASSWORD", map[string]string{"DEV_HEALTH_MIGRATION_PG_PASSWORD": "migpass_q7z4"}},
	}
	for apiName, apiEnv := range apiForms {
		for _, form := range migrationForms {
			for _, withPostgres := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/%s/postgres=%v", apiName, form.name, withPostgres), func(t *testing.T) {
					env := map[string]string{}
					for key, value := range apiEnv {
						env[key] = value
					}
					for key, value := range form.env {
						env[key] = value
					}
					if withPostgres {
						env["POSTGRES_URI"] = "postgresql://dom@domain-host/db"
					}
					lookup := func(key string) (string, bool) { value, ok := env[key]; return value, ok }
					var stderr bytes.Buffer
					got, source, ok := ResolveAdminDatabase(lookup, &stderr)
					if ok || source != "" || got.Reveal() != "" {
						t.Fatalf("resolved %q from %q (ok %v), want a refusal", got.Reveal(), source, ok)
					}
					out := stderr.String()
					if !strings.Contains(out, "set beside API_DATABASE_URI") || !strings.Contains(out, form.key) {
						t.Fatalf("refusal does not name the error and %s: %q", form.key, out)
					}
					if strings.Contains(out, "migpass_q7z4") || strings.Contains(out, "migration-host") {
						t.Fatalf("refusal prints a value: %q", out)
					}
				})
			}
		}
	}
}
