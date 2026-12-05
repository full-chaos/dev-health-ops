package authconfig

import (
	"bytes"
	"log/slog"
	"strconv"
	"strings"
	"testing"
)

func TestUsersOwnedLookupParse(t *testing.T) {
	for value, want := range map[string]bool{"": false, "false": false, "true": true, "TRUE": true, " true ": true, "False": false} {
		got, err := UsersOwnedFromLookup(lookupFrom(map[string]string{EnvUsersOwned: value}))
		if err != nil || got != want {
			t.Fatalf("value %q: got %v, %v; want %v", value, got, err, want)
		}
	}
	for _, value := range []string{"yes", "1", "on", "enabled", "maybe"} {
		if _, err := UsersOwnedFromLookup(lookupFrom(map[string]string{EnvUsersOwned: value})); err == nil || err.Error() != "AUTH_USERS_OWNED must be true or false" {
			t.Fatalf("value %q: err = %v", value, err)
		}
	}
}

func TestCheckUsersOwnedWarnsOnceForEveryValueButTrue(t *testing.T) {
	for _, tc := range []struct {
		name   string
		values map[string]string
		warn   bool
	}{
		{"unset", nil, true},
		{"empty", map[string]string{EnvUsersOwned: ""}, true},
		{"false", map[string]string{EnvUsersOwned: "false"}, true},
		{"padded false", map[string]string{EnvUsersOwned: " False "}, true},
		{"true", map[string]string{EnvUsersOwned: "true"}, false},
		{"padded and upper case true", map[string]string{EnvUsersOwned: " TRUE "}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			if err := CheckUsersOwned(lookupFrom(tc.values), slog.New(slog.NewJSONHandler(&out, nil))); err != nil {
				t.Fatalf("CheckUsersOwned = %v, want nil", err)
			}
			if !tc.warn {
				if out.Len() != 0 {
					t.Fatalf("logged %q, want nothing", out.String())
				}
				return
			}
			want := `"level":"WARN","msg":"AUTH_USERS_OWNED ignored: users are owned","name":"AUTH_USERS_OWNED","value":` + strconv.Quote(tc.values[EnvUsersOwned]) + "}\n"
			if strings.Count(out.String(), "\n") != 1 || !strings.HasSuffix(out.String(), want) {
				t.Fatalf("logged %q, want one WARN line ending %q", out.String(), want)
			}
		})
	}
}

func TestCheckUsersOwnedRefusesAValueThatIsNotABool(t *testing.T) {
	for _, value := range []string{"maybe", "1", "0", "yes", "t", "tru"} {
		var out bytes.Buffer
		err := CheckUsersOwned(lookupFrom(map[string]string{EnvUsersOwned: value}), slog.New(slog.NewJSONHandler(&out, nil)))
		if err == nil || err.Error() != "AUTH_USERS_OWNED must be true or false" {
			t.Errorf("%q: CheckUsersOwned = %v, want the must-be-true-or-false error", value, err)
		}
		if out.Len() != 0 {
			t.Errorf("%q: logged %q, want nothing", value, out.String())
		}
	}
}
