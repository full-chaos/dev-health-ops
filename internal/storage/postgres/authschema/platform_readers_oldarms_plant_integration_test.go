//go:build integration

package authschema

// Plants leg only (never merged): the assertions of TestTurningTheSwitchOffIsANarrowing at 5184a363 (strings.Contains on
// the ack token and on the refusal line). A mutant that the new arms catch passes these, which shows the new arms are
// stronger.

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestTurningTheSwitchOffIsANarrowingOldArms(t *testing.T) {
	for _, c := range []struct {
		name     string
		workload []string
		digest   string
		rows     int
	}{
		{"workloadReaderRoles [devhealth_api]", []string{"devhealth_api"}, platformRolesOffAckDigest, platformRolesOffLostRows},
		{"workloadReaderRoles empty", nil, platformRolesOffNoWorkloadReaderAckDigest, platformRolesOffNoWorkloadReaderLostRows},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
			defer cancel()
			env := newAuthFixtureIsolated(t, ctx)
			newNamedSessionReader(t, ctx, env, "devhealth_api")
			pool := newNamedSessionReader(t, ctx, env, "devhealth_query_api")
			options := func(owned bool, ack string) Options {
				o := readerOptions(env, "devhealth_api", "devhealth_query_api")
				o.WorkloadReaderRoles = c.workload
				o.PlatformRolesOwned = owned
				o.AcknowledgeNarrowing = ack
				return o
			}
			if _, err := Apply(ctx, env.migration, options(true, "")); err != nil {
				t.Fatalf("Apply owned: %v", err)
			}
			var logs bytes.Buffer
			refused := options(false, "")
			refused.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
			_, err := Apply(ctx, env.migration, refused)
			var narrowing *NarrowingError
			if !errors.As(err, &narrowing) || !strings.Contains(err.Error(), "devhealth_query_api") || !strings.Contains(err.Error(), "kind") {
				t.Fatalf("turning the switch off: %v, want a narrowing that names the readers' platform read", err)
			}
			if narrowing.Digest != c.digest || len(narrowing.Lost) != c.rows {
				t.Fatalf("the guard's switch-off digest = %s over %d grants, want the pinned %s over %d", narrowing.Digest, len(narrowing.Lost), c.digest, c.rows)
			}
			// What the operator sees: the printed acknowledgement token and the structured refusal line carry the pin.
			if !strings.Contains(err.Error(), "-ack-grant-narrowing="+c.digest) {
				t.Fatalf("the refusal does not print -ack-grant-narrowing=%s:\n%v", c.digest, err)
			}
			refusalLine := ""
			for _, line := range strings.Split(logs.String(), "\n") {
				if strings.Contains(line, `"msg":"runtime grants would narrow; refusing and rolling back"`) {
					refusalLine = line
				}
			}
			if !strings.Contains(refusalLine, `"digest":"`+c.digest+`"`) {
				t.Fatalf("the structured refusal line does not carry \"digest\":%q: %q", c.digest, refusalLine)
			}
			if err := readerStatement(ctx, pool, platformReadStatement); err != nil {
				t.Fatalf("the refused run changed the reader's grants: %v", err)
			}
			if _, err := Apply(ctx, env.migration, options(false, c.digest)); err != nil {
				t.Fatalf("Apply off with the pinned acknowledgement: %v", err)
			}
			if err := readerStatement(ctx, pool, platformReadStatement); err == nil || !strings.Contains(err.Error(), "permission denied") {
				t.Fatalf("after the acknowledged narrowing: %v, want permission denied", err)
			}
			if found := readerViolationsWith(t, ctx, env, options(false, "")); len(found) != 0 {
				t.Errorf("posture after the narrowing: %s", describe(found))
			}
			if _, err := Apply(ctx, env.migration, options(false, "")); err != nil {
				t.Errorf("a second run off narrows nothing: %v", err)
			}
		})
	}
}
