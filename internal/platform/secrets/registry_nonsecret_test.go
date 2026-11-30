package secrets

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
)

type warning struct {
	msg   string
	attrs map[string]any
	args  []any
}

// captureWarnings resets the registry and records every warning until the test ends.
func captureWarnings(t *testing.T) func() []warning {
	t.Helper()
	ResetRegistered()
	var mu sync.Mutex
	var got []warning
	previous := SetWarner(func(msg string, args ...any) {
		attrs := map[string]any{}
		for index := 0; index+1 < len(args); index += 2 {
			key, _ := args[index].(string)
			if _, dup := attrs[key]; dup {
				t.Errorf("%s: attribute %q twice: %v", msg, key, args)
			}
			attrs[key] = args[index+1]
		}
		if len(args)%2 != 0 {
			t.Errorf("%s: odd attribute list: %v", msg, args)
		}
		mu.Lock()
		defer mu.Unlock()
		got = append(got, warning{msg: msg, attrs: attrs, args: append([]any(nil), args...)})
	})
	t.Cleanup(func() { SetWarner(previous); ResetRegistered() })
	return func() []warning {
		mu.Lock()
		defer mu.Unlock()
		return append([]warning(nil), got...)
	}
}

func credentialWithKey(t *testing.T, key, value string) []byte {
	t.Helper()
	plain, err := json.Marshal(map[string]string{key: value})
	if err != nil {
		t.Fatal(err)
	}
	return plain
}

func attrKeys(w warning) string {
	keys := make([]string, 0, len(w.args)/2)
	for index := 0; index+1 < len(w.args); index += 2 {
		keys = append(keys, fmt.Sprint(w.args[index]))
	}
	return strings.Join(keys, ",")
}

func argsContain(w warning, text string) bool {
	for _, arg := range w.args {
		if strings.Contains(fmt.Sprint(arg), text) {
			return true
		}
	}
	return false
}

const (
	shortWarning  = "secret_shorter_than_minimum_not_redactable_by_value"
	commonWarning = "secret_is_a_common_word_redacted_only_in_credential_shapes"
)

func TestKnownNonSecretFieldIsNotRegistered(t *testing.T) {
	for _, value := range []string{"pk7409", "production", "synthetic-project-identifier-001"} {
		for _, plain := range []string{
			`{"project_key":"` + value + `"}`,
			`{"ld":{"project_key":"` + value + `"}}`,
		} {
			warnings := captureWarnings(t)
			RegisterCredentialJSON([]byte(plain))
			if got := warnings(); len(got) != 0 {
				t.Errorf("%s: want no warning, got %+v", plain, got)
			}
			for _, text := range []string{"seen " + value, "password=" + value} {
				if got := RedactRegistered(text); got != text {
					t.Errorf("%s: %q was registered: %q", plain, value, got)
				}
			}
		}
	}
	warnings := captureWarnings(t)
	RegisterCredentialJSON([]byte(`{"api_key":"aaaaaaaaaaaaaaaaaaaa","project_key":"pk7409"}`))
	if got := warnings(); len(got) != 0 {
		t.Errorf("want no warning, got %+v", got)
	}
	if got := RedactRegistered("aaaaaaaaaaaaaaaaaaaa"); got != RedactedMarker {
		t.Errorf("the api_key beside it lost its redaction: %q", got)
	}
}

func TestLookAlikesOfAKnownNonSecretFieldStillRegisterTheirValue(t *testing.T) {
	const value = "synthetic-lookalike-value-0123456789"
	for _, sent := range []string{
		"project_key_secret", "my_project_key", "project_keys", "project_key_token", "a_project_key_b",
		"Project_Key", "PROJECT_KEY", "projectKey", "project-key", "projectkey",
		" project_key", "project_key ", "project_key\n", "project_key\x00",
		"project_Key", "prоject_key", "project​_key", "ｐroject_key",
	} {
		captureWarnings(t)
		RegisterCredentialJSON(credentialWithKey(t, sent, value))
		if got := RedactRegistered("seen " + value); got != "seen "+RedactedMarker {
			t.Errorf("%q: value not registered, got %q", sent, got)
		}
	}
}

func assertHiddenByLength(t *testing.T, sent string, got []warning) {
	t.Helper()
	if len(got) != 1 || got[0].msg != shortWarning {
		t.Errorf("%q: want one short warning, got %+v", sent, got)
		return
	}
	w := got[0]
	if w.attrs["field"] != "undeclared_name" || w.attrs["field_length"] != len(sent) {
		t.Errorf("%q: not reported as undeclared with its length: %v", sent, w.args)
	}
	if argsContain(w, sent) {
		t.Errorf("%q: caller-supplied text reached the warning: %v", sent, w.args)
	}
}

func TestWarnShortKeepsAnOffListNameHidden(t *testing.T) {
	for _, sent := range []string{
		"project_key_secret", "my_project_key", "project_keys", "project_key_token", "token_type", "key_id", "a_project_key_b",
	} {
		warnings := captureWarnings(t)
		RegisterCredentialJSON(credentialWithKey(t, sent, "pk7409"))
		got := warnings()
		assertHiddenByLength(t, sent, got)
		for _, w := range got {
			if argsContain(w, "project") {
				t.Errorf("%q: a name fragment reached the warning: %v", sent, w.args)
			}
		}
	}
}

func TestWarnShortHidesLookAlikesOfAKnownNonSecretField(t *testing.T) {
	for _, sent := range []string{
		"Project_Key", "PROJECT_KEY", "projectKey", "project-key", "projectkey",
		" project_key", "project_key ", "project_key\n", "project_key\x00",
		"project_Key", "prоject_key", "project​_key", "ｐroject_key",
	} {
		warnings := captureWarnings(t)
		RegisterCredentialJSON(credentialWithKey(t, sent, "pk7409"))
		assertHiddenByLength(t, sent, warnings())
	}
	// A JSON escape (u005f is "_") decodes to the exact bytes before the registry sees
	// the key, so it is the same key and the list literal is named.
	escaped := []byte(`{"project` + `\` + `u005fkey":"pk7409"}`)
	if !bytes.Contains(escaped, []byte(`\`)) || bytes.Contains(escaped, []byte("project_key")) {
		t.Fatalf("the control row lost its JSON escape: %s", escaped)
	}
	warnings := captureWarnings(t)
	RegisterCredentialJSON(escaped)
	if got := warnings(); len(got) != 0 {
		t.Errorf("a JSON-escaped spelling of the exact key is the same key and is skipped: got %+v", got)
	}
}

func TestWarnShortStillNamesDeclaredFieldsAsBefore(t *testing.T) {
	for sent, declared := range map[string]string{"client_secret": "client_secret", "clientSecret": "client_secret", "API-KEY": "api_key"} {
		warnings := captureWarnings(t)
		RegisterCredentialJSON(credentialWithKey(t, sent, "abc"))
		got := warnings()
		if len(got) != 1 || got[0].attrs["field"] != declared {
			t.Errorf("%q: want field %q, got %+v", sent, declared, got)
		}
	}
	warnings := captureWarnings(t)
	RegisterCredentialJSON([]byte(`{"client_secret":"abc","project_key":"pk7409"}`))
	fields := map[any]int{}
	for _, w := range warnings() {
		fields[w.attrs["field"]]++
	}
	if len(fields) != 1 || fields["client_secret"] != 1 {
		t.Errorf("want one warning for client_secret and none for project_key, got %v", fields)
	}
}

func TestWarnNeverCarriesTheValue(t *testing.T) {
	for _, tc := range []struct {
		plain, value, msg, keys string
	}{
		{`{"my_project_key":"pk7409"}`, "pk7409", shortWarning, "setting,field,field_length,minimum_length,detail"},
		{`{"my_project_key":"production"}`, "production", commonWarning, "setting,field,field_length"},
		{`{"ld":{"my_project_key":"pk7409"},"my_project_key":"pk7409"}`, "pk7409", shortWarning, "setting,field,field_length,minimum_length,detail"},
	} {
		warnings := captureWarnings(t)
		RegisterCredentialJSON([]byte(tc.plain))
		got := warnings()
		if len(got) != 1 || got[0].msg != tc.msg {
			t.Errorf("%s: want one %s, got %+v", tc.plain, tc.msg, got)
			continue
		}
		if keys := attrKeys(got[0]); keys != tc.keys {
			t.Errorf("%s: attribute keys = %s, want %s", tc.plain, keys, tc.keys)
		}
		if argsContain(got[0], tc.value) {
			t.Errorf("%s: the value reached the warning: %v", tc.plain, got[0].args)
		}
		if got[0].attrs["field"] != "undeclared_name" {
			t.Errorf("%s: want field undeclared_name, got %v", tc.plain, got[0].args)
		}
	}
}
