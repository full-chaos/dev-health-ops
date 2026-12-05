package admin

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// serviceModelFakeRows answers the reads of loadServiceModelState without a
// database: a team org with no license and no saved BYO model, every key
// registered and globally enabled, and an enabled org override for each key in grants.
type serviceModelFakeRows struct{ grants map[string]bool }

type serviceModelFakeRow struct {
	vals []any
	err  error
}

func (r serviceModelFakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	if len(dest) != len(r.vals) {
		return fmt.Errorf("scan: %d destinations for %d values", len(dest), len(r.vals))
	}
	for i, d := range dest {
		switch d := d.(type) {
		case **string:
			*d = nil
			if s, ok := r.vals[i].(string); ok {
				*d = &s
			}
		case **bool:
			*d = nil
			if b, ok := r.vals[i].(bool); ok {
				*d = &b
			}
		case **time.Time:
			*d = nil
		case *[]byte:
			*d = nil
			if b, ok := r.vals[i].([]byte); ok {
				*d = b
			}
		default:
			return fmt.Errorf("scan: destination %d has type %T", i, d)
		}
	}
	return nil
}

func (f serviceModelFakeRows) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	switch {
	case strings.Contains(sql, "FROM feature_flags AS feature"):
		key, _ := args[0].(string)
		var override any
		if f.grants[key] {
			override = true
		}
		return serviceModelFakeRow{vals: []any{"community", true, override, nil, nil, nil, nil, "team"}}
	case strings.Contains(sql, "FROM org_licenses WHERE org_id"):
		return serviceModelFakeRow{err: pgx.ErrNoRows}
	case strings.Contains(sql, "FROM organizations WHERE id"):
		return serviceModelFakeRow{vals: []any{"team"}}
	case strings.Contains(sql, "json_agg"):
		return serviceModelFakeRow{vals: []any{[]byte("[]")}}
	}
	return serviceModelFakeRow{err: fmt.Errorf("unexpected query: %s", sql)}
}

// The acr_service_model toggle's eligibility is agent_context_runtime only
// (CHAOS-14926; owner decision, CHAOS-14922, 2026-12-05): an org with ask_dev alone is refused
// (agent_context_runtime_required, logged as refused_no_acr), and an org with
// agent_context_runtime may turn the toggle on.
func TestServiceModelToggleEligibilityIsAgentContextRuntimeOnly(t *testing.T) {
	h := &handlers{store: pgStore{Now: func() time.Time { return time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC) }}}
	for _, tc := range []struct {
		name   string
		grants map[string]bool
		want   bool
	}{
		{"ask_dev only", map[string]bool{"ask_dev": true}, false},
		{"agent_context_runtime only", map[string]bool{"agent_context_runtime": true}, true},
		{"both", map[string]bool{"ask_dev": true, "agent_context_runtime": true}, true},
		{"neither", map[string]bool{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, err := h.loadServiceModelState(context.Background(), serviceModelFakeRows{grants: tc.grants}, uuid.New(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if !state.registered || !state.tierAllowed {
				t.Fatalf("fixture: registered=%v tierAllowed=%v, want both true", state.registered, state.tierAllowed)
			}
			if state.acrAllowed != tc.want {
				t.Fatalf("acrAllowed = %v, want %v", state.acrAllowed, tc.want)
			}
			wantReason := ""
			if !tc.want {
				wantReason = "agent_context_runtime_required"
			}
			if got := state.ineligibleReason(); got != wantReason {
				t.Fatalf("ineligibleReason = %q, want %q", got, wantReason)
			}
		})
	}
}
