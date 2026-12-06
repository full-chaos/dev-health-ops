//go:build integration

package authschema

// Plants leg only (never merged): the assertions of TestTurningTheSwitchOffIsANarrowing at 9c8825da (unanchored ack token
// pattern, last top-level level wins). A mutant that the new arms catch passes these, which shows the new arms are
// stronger.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestTurningTheSwitchOffIsANarrowingR3Arms(t *testing.T) {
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
			// What the operator sees: the printed acknowledgement token and the structured refusal record carry the pin,
			// each as the complete value.
			tokens := ackTokenPatternR3.FindAllStringSubmatch(err.Error(), -1)
			if len(tokens) != 1 || tokens[0][1] != c.digest {
				t.Fatalf("the refusal prints the acknowledgement tokens %q, want exactly one -ack-grant-narrowing=%s:\n%v", tokens, c.digest, err)
			}
			records := refusalRecordsR3(t, logs.String())
			if len(records) != 1 {
				t.Fatalf("%d structured refusal records, want exactly 1:\n%s", len(records), logs.String())
			}
			if records[0].level != "ERROR" {
				t.Fatalf("the structured refusal record is at level %q, want ERROR", records[0].level)
			}
			if len(records[0].digests) != 1 || records[0].digests[0] != c.digest {
				t.Fatalf("the structured refusal record's top-level digest fields = %q, want exactly one %q", records[0].digests, c.digest)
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

// ackTokenPatternR3 takes the complete value after -ack-grant-narrowing= (up to a space or the ':' the refusal prints next).
var ackTokenPatternR3 = regexp.MustCompile(`-ack-grant-narrowing=([^\s:]*)`)

type refusalRecordR3 struct {
	level   string
	digests []string
}

// refusalRecordsR3 decodes each JSON log line whose top-level msg is the narrowing refusal, keeping its top-level level and
// every top-level digest field (a duplicated key is kept twice; a nested digest is not top-level).
func refusalRecordsR3(t *testing.T, logs string) []refusalRecordR3 {
	t.Helper()
	var records []refusalRecordR3
	for _, line := range strings.Split(logs, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		dec := json.NewDecoder(strings.NewReader(line))
		if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
			t.Fatalf("log line is not a JSON object: %q", line)
		}
		var record refusalRecordR3
		msg := ""
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				t.Fatalf("decode log line %q: %v", line, err)
			}
			key, _ := keyTok.(string)
			var value json.RawMessage
			if err := dec.Decode(&value); err != nil {
				t.Fatalf("decode log line %q: %v", line, err)
			}
			var text string
			_ = json.Unmarshal(value, &text)
			switch key {
			case "msg":
				msg = text
			case "level":
				record.level = text
			case "digest":
				record.digests = append(record.digests, text)
			}
		}
		if msg == "runtime grants would narrow; refusing and rolling back" {
			records = append(records, record)
		}
	}
	return records
}
