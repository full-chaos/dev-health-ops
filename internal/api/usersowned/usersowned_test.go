package usersowned

import (
	"bytes"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func lookupOf(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	}
}

func checkLogged(t *testing.T, values map[string]string) (string, error) {
	t.Helper()
	warnOnce = sync.Once{}
	t.Cleanup(func() { warnOnce = sync.Once{} })
	var out bytes.Buffer
	err := Check(lookupOf(values), slog.New(slog.NewTextHandler(&out, nil)))
	return out.String(), err
}

func TestCheckWarnsOnceForEveryValueButTrue(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values map[string]string
		warn   bool
		value  string
	}{
		{"unset", nil, true, ""},
		{"empty", map[string]string{Env: ""}, true, ""},
		{"false", map[string]string{Env: "false"}, true, "false"},
		{"padded false", map[string]string{Env: " False "}, true, " False "},
		{"true", map[string]string{Env: "true"}, false, ""},
		{"padded and upper case true", map[string]string{Env: " TRUE "}, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logged, err := checkLogged(t, tc.values)
			if err != nil {
				t.Fatalf("Check = %v, want nil", err)
			}
			lines := strings.Count(logged, "level=WARN")
			if !tc.warn {
				if logged != "" {
					t.Fatalf("logged %q, want nothing", logged)
				}
				return
			}
			if lines != 1 || !strings.Contains(logged, "ignored: users are owned") || !strings.Contains(logged, "name="+Env) ||
				!strings.Contains(logged, "value="+quoteIfNeeded(tc.value)) {
				t.Fatalf("logged %q, want one WARN naming %s and the value %q", logged, Env, tc.value)
			}
		})
	}
}

func quoteIfNeeded(value string) string {
	if value == "" || strings.ContainsAny(value, " =\"") {
		return `"` + value + `"`
	}
	return value
}

func TestCheckRefusesAValueThatIsNotABool(t *testing.T) {
	for _, value := range []string{"maybe", "1", "0", "yes", "t", "tru"} {
		logged, err := checkLogged(t, map[string]string{Env: value})
		if err == nil || !strings.Contains(err.Error(), Env+" must be true or false") {
			t.Errorf("%q: Check = %v, want the must-be-true-or-false error", value, err)
		}
		if logged != "" {
			t.Errorf("%q: logged %q, want nothing", value, logged)
		}
	}
}

func TestCheckWarnsOncePerProcess(t *testing.T) {
	warnOnce = sync.Once{}
	t.Cleanup(func() { warnOnce = sync.Once{} })
	var out bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&out, nil))
	for _, value := range []string{"", "false", "false", ""} {
		if err := Check(lookupOf(map[string]string{Env: value}), logger); err != nil {
			t.Fatalf("Check(%q) = %v", value, err)
		}
	}
	if got := strings.Count(out.String(), "level=WARN"); got != 1 {
		t.Fatalf("%d WARN lines over four checks, want 1: %q", got, out.String())
	}
}

func TestWriteAnswers409WithTheMovedOperationReason(t *testing.T) {
	recorder := httptest.NewRecorder()
	Write(recorder)
	if recorder.Code != http.StatusConflict {
		t.Fatalf("status %d, want 409", recorder.Code)
	}
	if body := recorder.Body.String(); body != `{"detail":{"message":"`+Message+`","reason":"operation_moved"}}` {
		t.Fatalf("body %q", body)
	}
}
