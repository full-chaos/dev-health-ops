package logging

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
)

// A credential field below the minimum length cannot be redacted by value; the
// warning must still say WHICH field, through the real log redactor.
func TestShortCredentialFieldWarningNamesTheField(t *testing.T) {
	secrets.ResetRegistered()
	t.Cleanup(secrets.ResetRegistered)
	var out bytes.Buffer
	restore := InstallDefault(NewJSON(&out, slog.LevelDebug))
	t.Cleanup(restore)

	for _, field := range []string{"client_secret", "private_token", "api_key", "password"} {
		secrets.RegisterCredentialJSON([]byte(`{"` + field + `":"abc"}`))
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("want 4 warnings, got %d: %s", len(lines), out.String())
	}
	for index, field := range []string{"client_secret", "private_token", "api_key", "password"} {
		var record map[string]any
		if err := json.Unmarshal([]byte(lines[index]), &record); err != nil {
			t.Fatal(err)
		}
		if record["field"] != field {
			t.Errorf("warning %d: field = %v, want %q (line: %s)", index, record["field"], field, lines[index])
		}
		if strings.Contains(lines[index], "abc") {
			t.Errorf("warning %d leaks the value: %s", index, lines[index])
		}
	}
}

func TestShortEnvSettingWarningKeepsItsNamedDetail(t *testing.T) {
	secrets.ResetRegistered()
	t.Cleanup(secrets.ResetRegistered)
	var out bytes.Buffer
	restore := InstallDefault(NewJSON(&out, slog.LevelDebug))
	t.Cleanup(restore)

	secrets.Register("CLICKHOUSE_PASSWORD", "abc")

	var record map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(out.String())), &record); err != nil {
		t.Fatal(err)
	}
	if record["setting"] != "CLICKHOUSE_PASSWORD" {
		t.Errorf("setting = %v", record["setting"])
	}
	if detail, _ := record["detail"].(string); !strings.Contains(detail, "CLICKHOUSE_PASSWORD") {
		t.Errorf("detail lost the setting name: %v", record["detail"])
	}
	if _, has := record["field"]; has {
		t.Errorf("an environment setting carries no field attribute: %s", out.String())
	}
}

func shortFieldRecord(t *testing.T, field string) (map[string]any, string) {
	t.Helper()
	secrets.ResetRegistered()
	t.Cleanup(secrets.ResetRegistered)
	var out bytes.Buffer
	restore := InstallDefault(NewJSON(&out, slog.LevelDebug))
	t.Cleanup(restore)
	secrets.RegisterCredentialJSON([]byte(`{"` + field + `":"abc"}`))
	var record map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(out.String())), &record); err != nil {
		t.Fatalf("%v: %s", err, out.String())
	}
	return record, out.String()
}

func TestShortCredentialFieldNameIsLoggedOnlyAsItsDeclaredSpelling(t *testing.T) {
	for sent, declared := range map[string]string{
		"client_secret":          "client_secret",
		"clientSecret":           "client_secret",
		"API-KEY":                "api_key",
		"webhook_signing_secret": "webhook_signing_secret",
	} {
		record, line := shortFieldRecord(t, sent)
		if record["field"] != declared {
			t.Errorf("%q: field = %v, want the declared %q (%s)", sent, record["field"], declared, line)
		}
		if sent != declared && strings.Contains(line, sent) {
			t.Errorf("%q: the text sent reached the log: %s", sent, line)
		}
	}
}

func TestShortCredentialFieldNameThatIsNotDeclaredIsReportedByLengthOnly(t *testing.T) {
	for _, sent := range []string{
		"password token-12345678",
		"password-12345678",
		"client_secret_" + strings.Repeat("a", 60),
		"passwordABCDEFGH",
		"my-custom-token",
		"token_a1b2c3d4e5",
	} {
		record, line := shortFieldRecord(t, sent)
		if record["field"] != "undeclared_name" || record["field_length"] != float64(len(sent)) {
			t.Errorf("%q: not reported as undeclared with its length: %s", sent, line)
		}
		if strings.Contains(line, sent) || strings.Contains(line, "12345678") || strings.Contains(line, "ABCDEFGH") {
			t.Errorf("%q: caller-supplied text reached the log: %s", sent, line)
		}
	}
}

func TestTwoSpellingsOfOneDeclaredFieldWarnOnce(t *testing.T) {
	for _, value := range []string{"abc", "password"} {
		secrets.ResetRegistered()
		var out bytes.Buffer
		restore := InstallDefault(NewJSON(&out, slog.LevelDebug))
		secrets.RegisterCredentialJSON([]byte(`{"client_secret":"` + value + `","clientSecret":"` + value + `","Client-Secret":"` + value + `"}`))
		restore()
		lines := strings.Split(strings.TrimSpace(out.String()), "\n")
		if len(lines) != 1 || !strings.Contains(lines[0], `"field":"client_secret"`) {
			t.Errorf("value %q: want one warning for client_secret, got %d: %s", value, len(lines), out.String())
		}
	}
	secrets.ResetRegistered()
}

func TestTwoDistinctUndeclaredFieldsWarnSeparately(t *testing.T) {
	secrets.ResetRegistered()
	t.Cleanup(secrets.ResetRegistered)
	var out bytes.Buffer
	restore := InstallDefault(NewJSON(&out, slog.LevelDebug))
	t.Cleanup(restore)
	secrets.RegisterCredentialJSON([]byte(`{"my-custom-token":"abc","my-other-token":"abc"}`))
	if got := strings.Count(strings.TrimSpace(out.String()), "\n") + 1; got != 2 {
		t.Errorf("want 2 warnings for two undeclared names, got %d: %s", got, out.String())
	}
}

func TestKnownNonSecretCredentialFieldLogsNothingAndRegistersNothing(t *testing.T) {
	secrets.ResetRegistered()
	t.Cleanup(secrets.ResetRegistered)
	var out bytes.Buffer
	restore := InstallDefault(NewJSON(&out, slog.LevelDebug))
	t.Cleanup(restore)
	secrets.RegisterCredentialJSON([]byte(`{"project_key":"abc"}`))
	if out.Len() != 0 {
		t.Errorf("want no log line, got: %s", out.String())
	}
	if got := secrets.RedactRegistered("seen abc password=abc"); got != "seen abc password=abc" {
		t.Errorf("the project_key value was registered: %q", got)
	}
}

func TestLookAlikeOfAKnownNonSecretFieldStillWarnsByLengthOnly(t *testing.T) {
	record, line := shortFieldRecord(t, "my_project_key")
	if record["field"] != "undeclared_name" || record["field_length"] != float64(len("my_project_key")) {
		t.Errorf("not reported as undeclared with its length: %s", line)
	}
	if strings.Contains(line, "project") {
		t.Errorf("a name fragment reached the log: %s", line)
	}
}
