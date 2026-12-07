package usersownedswitch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

const secretShaped = "sk-test-00000000000000000000synthetic"

func lookupFrom(values map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		value, ok := values[name]
		return value, ok
	}
}

// counterPoints installs a test meter provider as the global one and returns the auth_users_owned_ignored_total data
// points: the sums by value_class and the attribute keys of every point.
func counterPoints(t *testing.T) func() (map[string]int64, []string) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })
	return func() (map[string]int64, []string) {
		var collected metricdata.ResourceMetrics
		if err := reader.Collect(context.Background(), &collected); err != nil {
			t.Fatalf("collect: %v", err)
		}
		sums, keys := map[string]int64{}, []string{}
		for _, scope := range collected.ScopeMetrics {
			for _, m := range scope.Metrics {
				if m.Name != IgnoredMetric {
					continue
				}
				for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
					class, _ := point.Attributes.Value("value_class")
					sums[class.AsString()] += point.Value
					for _, kv := range point.Attributes.ToSlice() {
						keys = append(keys, string(kv.Key)+"="+kv.Value.Emit())
					}
				}
			}
		}
		sort.Strings(keys)
		return sums, keys
	}
}

func TestParseMatchesTheLiteralTrueOnly(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value *string
		want  ValueClass
	}{
		{"true", ptr("true"), ClassOwned},
		{"padded and upper case true", ptr(" TRUE "), ClassOwned},
		{"title case true", ptr("True"), ClassOwned},
		{"true with a trailing space", ptr("true "), ClassOwned},
		{"false", ptr("false"), ClassFalse},
		{"padded false", ptr(" False "), ClassFalse},
		{"empty", ptr(""), ClassEmpty},
		{"blank", ptr("  "), ClassEmpty},
		{"unset", nil, ClassUnset},
		{"one", ptr("1"), ClassInvalid},
		{"zero", ptr("0"), ClassInvalid},
		{"t", ptr("t"), ClassInvalid},
		{"T", ptr("T"), ClassInvalid},
		{"f", ptr("f"), ClassInvalid},
		{"yes", ptr("yes"), ClassInvalid},
		{"on", ptr("on"), ClassInvalid},
		{"enabled", ptr("enabled"), ClassInvalid},
		{"tru", ptr("tru"), ClassInvalid},
		{"true with an inner space", ptr("tr ue"), ClassInvalid},
		{"true with a trailing word", ptr(" TRUE x"), ClassInvalid},
		{"secret shaped", ptr(secretShaped), ClassInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := map[string]string{}
			if tc.value != nil {
				values[Env] = *tc.value
			}
			if got := Parse(lookupFrom(values)); got != tc.want {
				t.Fatalf("Parse(%v) = %q, want %q", values, got, tc.want)
			}
		})
	}
}

func ptr(s string) *string { return &s }

func TestObserveWarnsOncePerCallForEveryValueButTrue(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value *string
		class string
	}{
		{"unset", nil, "unset"},
		{"empty", ptr(""), "empty"},
		{"false", ptr("false"), "false"},
		{"padded false", ptr(" False "), "false"},
		{"one", ptr("1"), "invalid"},
		{"yes", ptr("yes"), "invalid"},
		{"secret shaped", ptr(secretShaped), "invalid"},
		{"true", ptr("true"), ""},
		{"padded and upper case true", ptr(" TRUE "), ""},
		{"true with a trailing space", ptr("true "), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ticks := counterPoints(t)
			values := map[string]string{}
			raw := ""
			if tc.value != nil {
				values[Env], raw = *tc.value, *tc.value
			}
			var out bytes.Buffer
			got := Observe(context.Background(), lookupFrom(values), slog.New(slog.NewJSONHandler(&out, nil)))
			if tc.class == "" {
				if got != ClassOwned || out.Len() != 0 {
					t.Fatalf("class %q, logged %q, want owned and nothing", got, out.String())
				}
				if sums, _ := ticks(); len(sums) != 0 {
					t.Fatalf("counter %v, want no tick for true", sums)
				}
				return
			}
			if string(got) != tc.class {
				t.Fatalf("class %q, want %q", got, tc.class)
			}
			want := `"level":"WARN","msg":"AUTH_USERS_OWNED ignored: users are owned","name":"AUTH_USERS_OWNED","value_class":"` + tc.class + `","value_len":` + strconv.Itoa(len(raw)) + "}\n"
			if strings.Count(out.String(), "\n") != 1 || !strings.HasSuffix(out.String(), want) {
				t.Fatalf("logged %q, want one WARN line ending %q", out.String(), want)
			}
			if sums, _ := ticks(); len(sums) != 1 || sums[tc.class] != 1 {
				t.Fatalf("counter %v, want exactly one tick with value_class %q", sums, tc.class)
			}
		})
	}
}

func TestObserveWarnsOnceForEachCallNotOnceForTheProcess(t *testing.T) {
	ticks := counterPoints(t)
	var out bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&out, nil))
	for range 2 {
		Observe(context.Background(), lookupFrom(nil), logger)
	}
	if strings.Count(out.String(), "\n") != 2 {
		t.Fatalf("two calls logged %q, want one WARN per call", out.String())
	}
	if sums, _ := ticks(); sums["unset"] != 2 {
		t.Fatalf("counter %v, want one tick per call", sums)
	}
}

func TestObserveWarnCarriesOnlyNameClassAndLength(t *testing.T) {
	for _, value := range []*string{nil, ptr(""), ptr("false"), ptr(" False "), ptr("1"), ptr(secretShaped)} {
		var out bytes.Buffer
		values := map[string]string{}
		if value != nil {
			values[Env] = *value
		}
		Observe(context.Background(), lookupFrom(values), slog.New(slog.NewJSONHandler(&out, nil)))
		var line map[string]any
		if err := json.Unmarshal(bytes.TrimSpace(out.Bytes()), &line); err != nil {
			t.Fatalf("%v: %q is not one JSON line: %v", value, out.String(), err)
		}
		keys := make([]string, 0, len(line))
		for key := range line {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		if got := strings.Join(keys, ","); got != "level,msg,name,time,value_class,value_len" {
			t.Errorf("%v: WARN keys %s, want level,msg,name,time,value_class,value_len (no value key)", value, got)
		}
		if value != nil && *value == " False " && strings.Contains(out.String(), "False") {
			t.Errorf("the WARN carries the padded value: %q", out.String())
		}
		if value != nil && *value == secretShaped {
			for start := 0; start+8 <= len(secretShaped); start++ {
				if strings.Contains(out.String(), secretShaped[start:start+8]) {
					t.Errorf("the WARN carries a piece of the secret-shaped value: %q", out.String())
					break
				}
			}
		}
	}
}

func TestObserveNeverLabelsTheRawValue(t *testing.T) {
	ticks := counterPoints(t)
	for _, value := range []string{"", "false", " False ", "1", secretShaped} {
		Observe(context.Background(), lookupFrom(map[string]string{Env: value}), slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)))
	}
	Observe(context.Background(), lookupFrom(nil), slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)))
	allowed := map[string]bool{"value_class=unset": true, "value_class=empty": true, "value_class=false": true, "value_class=invalid": true}
	_, keys := ticks()
	for _, key := range keys {
		if !allowed[key] {
			t.Errorf("counter attribute %q is outside {unset, empty, false, invalid} as the only attribute", key)
		}
	}
	if len(keys) != 4 {
		t.Errorf("counter attributes %v, want one attribute on each of 4 points", keys)
	}
}

func TestObserveNeverRefuses(t *testing.T) {
	for _, value := range []string{"", "false", "1", secretShaped} {
		if got := Observe(context.Background(), lookupFrom(map[string]string{Env: value}), nil); got == ClassOwned {
			t.Errorf("%q read as owned", value)
		}
	}
}

type failingMeter struct{ metric.Meter }

func (failingMeter) Int64Counter(string, ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	return nil, errors.New("counter refused")
}

type failingProvider struct{ metric.MeterProvider }

func (p failingProvider) Meter(name string, options ...metric.MeterOption) metric.Meter {
	return failingMeter{p.MeterProvider.Meter(name, options...)}
}

func TestObserveCounterRegistrationFailureWarnsAndCarriesOn(t *testing.T) {
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(failingProvider{noop.NewMeterProvider()})
	t.Cleanup(func() { otel.SetMeterProvider(previous) })
	var out bytes.Buffer
	if got := Observe(context.Background(), lookupFrom(nil), slog.New(slog.NewJSONHandler(&out, nil))); got != ClassUnset {
		t.Fatalf("class %q, want unset", got)
	}
	if strings.Count(out.String(), "\n") != 2 || !strings.Contains(out.String(), IgnoredMetric+" counter not registered") || !strings.Contains(out.String(), "counter refused") {
		t.Fatalf("logged %q, want the switch WARN and one counter-not-registered WARN with the error text", out.String())
	}
}
