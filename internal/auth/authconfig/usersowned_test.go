package authconfig

import (
	"bytes"
	"context"
	"log/slog"
	"strconv"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// ignoredCounter installs a test meter provider as the global one and returns the auth_users_owned_ignored_total
// sums by value_class (an empty map while the counter has no point).
func ignoredCounter(t *testing.T) func() map[string]int64 {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(prev) })
	return func() map[string]int64 {
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(context.Background(), &rm); err != nil {
			t.Fatalf("collect: %v", err)
		}
		got := map[string]int64{}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				if m.Name != "auth_users_owned_ignored_total" {
					continue
				}
				for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
					class, _ := dp.Attributes.Value("value_class")
					got[class.AsString()] += dp.Value
				}
			}
		}
		return got
	}
}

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
		class  string
	}{
		{"unset", nil, "unset"},
		{"empty", map[string]string{EnvUsersOwned: ""}, "empty"},
		{"false", map[string]string{EnvUsersOwned: "false"}, "false"},
		{"padded false", map[string]string{EnvUsersOwned: " False "}, "false"},
		{"one", map[string]string{EnvUsersOwned: "1"}, "invalid"},
		{"yes", map[string]string{EnvUsersOwned: "yes"}, "invalid"},
		{"true with trailing word", map[string]string{EnvUsersOwned: " TRUE x"}, "invalid"},
		{"secret shaped", map[string]string{EnvUsersOwned: "sk-test-0000000000000000synthetic"}, "invalid"},
		{"true", map[string]string{EnvUsersOwned: "true"}, ""},
		{"padded and upper case true", map[string]string{EnvUsersOwned: " TRUE "}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ticks := ignoredCounter(t)
			var out bytes.Buffer
			if err := CheckUsersOwned(lookupFrom(tc.values), slog.New(slog.NewJSONHandler(&out, nil))); err != nil {
				t.Fatalf("CheckUsersOwned = %v, want nil", err)
			}
			if tc.class == "" {
				if out.Len() != 0 {
					t.Fatalf("logged %q, want nothing", out.String())
				}
				if got := ticks(); len(got) != 0 {
					t.Fatalf("counter %v, want no tick for true", got)
				}
				return
			}
			want := `"level":"WARN","msg":"AUTH_USERS_OWNED ignored: users are owned","name":"AUTH_USERS_OWNED","value_class":"` + tc.class + `","value_len":` + strconv.Itoa(len(tc.values[EnvUsersOwned])) + `}` + "\n"
			if raw := tc.values[EnvUsersOwned]; strings.Contains(raw, "sk-test") && strings.Contains(out.String(), raw) {
				t.Fatalf("WARN carries the raw value: %q", out.String())
			}
			if strings.Count(out.String(), "\n") != 1 || !strings.HasSuffix(out.String(), want) {
				t.Fatalf("logged %q, want one WARN line ending %q", out.String(), want)
			}
			if got := ticks(); len(got) != 1 || got[tc.class] != 1 {
				t.Fatalf("counter %v, want exactly one tick with value_class %q", got, tc.class)
			}
		})
	}
}

func TestCheckUsersOwnedWarnsOnceForAValueThatIsNotABool(t *testing.T) {
	for _, value := range []string{"maybe", "1", "0", "yes", "t", "tru"} {
		ticks := ignoredCounter(t)
		var out bytes.Buffer
		if err := CheckUsersOwned(lookupFrom(map[string]string{EnvUsersOwned: value}), slog.New(slog.NewJSONHandler(&out, nil))); err != nil {
			t.Errorf("%q: CheckUsersOwned = %v, want nil", value, err)
		}
		if strings.Count(out.String(), "\n") != 1 || !strings.Contains(out.String(), `"level":"WARN"`) || !strings.Contains(out.String(), `"value_class":"invalid"`) {
			t.Errorf("%q: logged %q, want one WARN with value_class invalid", value, out.String())
		}
		if got := ticks(); got["invalid"] != 1 {
			t.Errorf("%q: counter %v, want one invalid tick", value, got)
		}
	}
}
