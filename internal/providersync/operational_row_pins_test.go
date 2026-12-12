package providersync

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

var updateOperationalRowPins = flag.Bool("update-operational-row-pins", false,
	"rewrite testdata/operational_row_pins.golden from the fifteen operational row producers")

const (
	operationalRowPinsGolden = "testdata/operational_row_pins.golden"
	operationalRowPinsHeader = "# Re-record with: go test -count=1 -run '^(TestOperationalRowPinsAreStable)$' " +
		"./internal/providersync -update-operational-row-pins"
)

// operationalRowPin is one GitLab or PagerDuty operational row built by its
// real producer, with what leaves the process for it: the JSON bytes of the
// row, the content digest of its effect batch and its ClickHouse value list.
// CHAOS-15398 moves the 25 fields these rows share into one embedded type;
// the pins hold that move to no change in any of the three.
type operationalRowPin struct {
	name        string
	destination string
	rowType     reflect.Type
	encoded     []byte
	digest      string
	values      []any
	decode      func(EffectBatch) (any, error)
}

func newOperationalRowPin[T any](
	t *testing.T, name, destination string, row T, values func(T) []any,
) operationalRowPin {
	t.Helper()
	encoded, err := json.Marshal(row)
	if err != nil {
		t.Fatalf("%s: marshal: %v", name, err)
	}
	effect, err := effectBatchFromValues(destination, EffectReadbackRequired, []T{row})
	if err != nil {
		t.Fatalf("%s: effect: %v", name, err)
	}
	return operationalRowPin{
		name:        name,
		destination: destination,
		rowType:     reflect.TypeOf(row),
		encoded:     encoded,
		digest:      effect.ContentDigest,
		values:      values(row),
		decode: func(batch EffectBatch) (any, error) {
			rows, err := decodeEffectRows[T](batch)
			if err != nil {
				return nil, err
			}
			if len(rows) != 1 {
				return nil, fmt.Errorf("decoded %d rows, want 1", len(rows))
			}
			return rows[0], nil
		},
	}
}

// operationalRowPinSink keeps every effect batch the webhook reconcile writes.
type operationalRowPinSink struct {
	effects *[]EffectBatch
}

func (sink operationalRowPinSink) WriteEffect(_ context.Context, _ Claim, effect EffectBatch) error {
	*sink.effects = append(*sink.effects, effect)
	return nil
}

// operationalRowPins builds one row of each of the fifteen row types with the
// producer its route runs: the service rows of the GitLab incidents route,
// normalize* of the PagerDuty pull routes (with the mapping selection of the
// services route), and the PagerDuty webhook reconcile for the responder row.
// Every input and the clock are fixed.
func operationalRowPins(t *testing.T) []operationalRowPin {
	t.Helper()
	at := time.Date(2026, 8, 9, 19, 0, 0, 123456000, time.UTC)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	text := pagerDutyStringPtr

	repoID := uuid.MustParse("7d0c3c1e-5b8a-4f7e-9c1d-2a3b4c5d6e7f")
	gitLabService, gitLabMapping, err := buildGitLabIncidentServiceRows(
		nativeTestClaim("gitlab", "incidents"), "gitlab.example.com", "acme/checkout", repoID,
		time.Date(2026, 8, 1, 10, 0, 0, 0, time.UTC), at,
	)
	must(err)

	service, err := normalizePagerDutyService(nativeTestClaim("pagerduty", "services"), "acme", pagerDutyServicePayload{
		ID: "PS1", Name: "Payments", HTMLURL: "https://acme.pagerduty.com/service-directory/PS1",
		UpdatedAt: "2026-08-01T10:00:00Z", EscalationPolicy: &pagerDutyServiceReference{ID: "PE1"},
	}, at)
	must(err)
	mappings, err := pagerDutyServiceMappings(service, nil, at, pagerDutyServiceMappingInputs{
		Admin: map[string][]pagerDutyServiceRepositoryReference{
			"PS1": {{Provider: "github", FullName: "full-chaos/payments"}},
		},
	})
	must(err)
	mappings = selectPagerDutyPreferredMappings(mappings)
	if len(mappings) != 1 {
		t.Fatalf("service mappings = %d, want 1", len(mappings))
	}

	business, err := normalizePagerDutyBusinessService(nativeTestClaim("pagerduty", "business-services"), "acme",
		pagerDutyBusinessServicePayload{
			ID: "PBS1", Name: "Checkout", Description: text("Checkout flow"),
			HTMLURL: "https://acme.pagerduty.com/business-services/PBS1", UpdatedAt: "2026-08-01T10:00:00Z",
		}, at)
	must(err)
	escalation, err := normalizePagerDutyEscalationPolicy(nativeTestClaim("pagerduty", "escalation-policies"), "acme",
		pagerDutyEscalationPolicyPayload{
			ID: "PE1", Name: "Primary", HTMLURL: "https://acme.pagerduty.com/escalation_policies/PE1",
			UpdatedAt: "2026-08-01T10:00:00Z",
		}, at)
	must(err)
	team, err := normalizePagerDutyTeam(nativeTestClaim("pagerduty", "teams"), "acme", pagerDutyTeamPayload{
		ID: "PT1", Name: "Platform", Description: text("Platform team"),
		HTMLURL: "https://acme.pagerduty.com/teams/PT1", UpdatedAt: "2026-08-01T10:00:00Z",
	}, at)
	must(err)
	user, err := normalizePagerDutyUser(nativeTestClaim("pagerduty", "users"), "acme", pagerDutyUserPayload{
		ID: "PU1", Name: "Alice", Email: text("alice@example.com"),
		HTMLURL: "https://acme.pagerduty.com/users/PU1", UpdatedAt: "2026-08-01T10:00:00Z",
	}, at)
	must(err)
	schedule, err := normalizePagerDutySchedule(nativeTestClaim("pagerduty", "schedules"), "acme", pagerDutySchedulePayload{
		ID: "PSC1", Name: "Primary", TimeZone: text("Europe/Berlin"),
		HTMLURL: "https://acme.pagerduty.com/schedules/PSC1", UpdatedAt: "2026-08-01T10:00:00Z",
	}, at)
	must(err)
	level := int32(1)
	onCall, err := normalizePagerDutyOnCall(nativeTestClaim("pagerduty", "on-calls"), "acme", pagerDutyOnCallPayload{
		ID: "OC1", Start: "2026-08-01T10:00:00Z", End: "2026-08-01T18:00:00Z",
		EscalationLevel: &level, User: &pagerDutyOnCallReference{ID: "PU1"},
		Schedule: &pagerDutyOnCallReference{ID: "PSC1"}, EscalationPolicy: &pagerDutyOnCallReference{ID: "PE1"},
	}, at)
	must(err)

	incident, err := normalizePagerDutyIncident(nativeTestClaim("pagerduty", "incidents"), "acme", pagerDutyIncidentPayload{
		ID: "PI1", Title: text("Database outage"), Status: text("acknowledged"), Urgency: text("high"),
		HTMLURL:   text("https://acme.pagerduty.com/incidents/PI1"),
		CreatedAt: text("2026-07-17T12:00:00Z"), UpdatedAt: text("2026-07-17T12:01:00Z"),
		Service:  &pagerDutyIncidentReferencePayload{ID: "PS1", Summary: text("Payments")},
		Priority: &pagerDutyIncidentReferencePayload{ID: "PPRI1", Summary: text("P1")},
	}, at)
	must(err)
	alert, err := normalizePagerDutyAlert(nativeTestClaim("pagerduty", "incident-alerts"), "acme", pagerDutyAlertPayload{
		ID: "PA1", Summary: text("Disk alert"), Status: text("triggered"), Severity: text("critical"),
		CreatedAt: text("2026-07-17T12:02:00Z"), UpdatedAt: text("2026-07-17T12:03:00Z"),
	}, incident.ID, at)
	must(err)
	entry, err := normalizePagerDutyLogEntry(nativeTestClaim("pagerduty", "incident-log-entries"), "acme", pagerDutyLogEntryPayload{
		ID: "PL1", Type: text("status_change"), Summary: text("Triggered"),
		CreatedAt: text("2026-07-17T12:04:00Z"),
	}, incident.ID, at)
	must(err)
	note, err := normalizePagerDutyNote(nativeTestClaim("pagerduty", "incident-notes"), "acme", pagerDutyNotePayload{
		ID: "PN1", Content: text("Investigating"), CreatedAt: text("2026-07-17T12:05:00Z"),
		User: &pagerDutyIncidentReferencePayload{ID: "PU1", Summary: text("Alice")},
	}, incident.ID, at)
	must(err)

	var written []EffectBatch
	sink := operationalRowPinSink{effects: &written}
	if _, err := ReconcilePagerDutyWebhook(
		context.Background(), pagerDutyWebhookTestClaim("org-acme"), "acme",
		PagerDutyWebhookEvent{
			EventID: "evt-responder-1", EventType: pagerDutyEventResponderReplied,
			OccurredAt: at.Add(-time.Minute), ReceivedAt: at,
			Data: json.RawMessage(`{"id":"PRESP1","name":"Grace","role":"observer",` +
				`"user":{"id":"PU2","name":"Grace","email":"grace@example.com"},` +
				`"incident":{"id":"PI1","title":"t","status":"triggered","created_at":"2026-07-17T11:58:00Z"}}`),
		},
		PagerDutyWebhookSinks{IncidentFamily: sink, Services: sink, Users: sink, Responders: sink}, nil,
	); err != nil {
		t.Fatal(err)
	}
	var responders []pagerDutyResponderRow
	var responderEffect EffectBatch
	for _, effect := range written {
		if effect.Destination != "operational_incident_responders" {
			continue
		}
		responderEffect = effect
		responders, err = decodeEffectRows[pagerDutyResponderRow](effect)
		must(err)
	}
	if len(responders) != 1 || responders[0].UserID == nil {
		t.Fatalf("webhook responder rows = %+v, want one row with a user id", responders)
	}

	pins := []operationalRowPin{
		newOperationalRowPin(t, "gitlab-service", "operational_services", gitLabService,
			gitLabOperationalServiceValues),
		newOperationalRowPin(t, "gitlab-service-mapping", "operational_service_repository_mappings", gitLabMapping,
			gitLabServiceMappingValues),
		newOperationalRowPin(t, "pagerduty-service", "operational_services", service, pagerDutyServiceValues),
		newOperationalRowPin(t, "pagerduty-service-mapping", "operational_service_repository_mappings", mappings[0],
			pagerDutyServiceMappingValues),
		newOperationalRowPin(t, "pagerduty-business-service", "operational_services", business,
			pagerDutyBusinessServiceValues),
		newOperationalRowPin(t, "pagerduty-escalation-policy", "operational_escalation_policies", escalation,
			pagerDutyEscalationPolicyValues),
		newOperationalRowPin(t, "pagerduty-team", "operational_teams", team, pagerDutyTeamValues),
		newOperationalRowPin(t, "pagerduty-user", "operational_users", user, pagerDutyUserValues),
		newOperationalRowPin(t, "pagerduty-schedule", "operational_on_call_schedules", schedule, pagerDutyScheduleValues),
		newOperationalRowPin(t, "pagerduty-on-call", "operational_on_call_assignments", onCall, pagerDutyOnCallValues),
		newOperationalRowPin(t, "pagerduty-incident", "operational_incidents", incident, pagerDutyIncidentValues),
		newOperationalRowPin(t, "pagerduty-alert", "operational_alerts", alert, pagerDutyAlertValues),
		newOperationalRowPin(t, "pagerduty-log-entry", "operational_incident_timeline_events", entry,
			pagerDutyLogEntryValues),
		newOperationalRowPin(t, "pagerduty-note", "operational_incident_notes", note, pagerDutyNoteValues),
		newOperationalRowPin(t, "pagerduty-responder", "operational_incident_responders", responders[0],
			pagerDutyResponderValues),
	}
	responderPin := pins[len(pins)-1]
	if !bytes.Equal(responderPin.encoded, responderEffect.Rows[0]) ||
		responderPin.digest != responderEffect.ContentDigest {
		t.Fatalf("the responder row the webhook wrote does not marshal back to its own bytes and digest")
	}
	return pins
}

// operationalRowPinValue prints one ClickHouse value with %#v. A non-nil
// pointer prints as & and its pointee, because its address changes from run
// to run; a nil pointer prints its type (a nil *time.Time would print as
// <nil> through GoString); a *big.Int prints its number through its own
// Format.
func operationalRowPinValue(value any) string {
	reflected := reflect.ValueOf(value)
	if reflected.Kind() != reflect.Pointer {
		return fmt.Sprintf("%#v", value)
	}
	if reflected.IsNil() {
		return fmt.Sprintf("(%T)(nil)", value)
	}
	if _, formats := value.(fmt.Formatter); formats {
		return fmt.Sprintf("%T(%v)", value, value)
	}
	return fmt.Sprintf("&%#v", reflected.Elem().Interface())
}

func renderOperationalRowPins(pins []operationalRowPin) []byte {
	var out bytes.Buffer
	fmt.Fprintln(&out, operationalRowPinsHeader)
	for _, pin := range pins {
		fmt.Fprintf(&out, "== %s %s ==\n", pin.name, pin.destination)
		fmt.Fprintf(&out, "json %s\n", pin.encoded)
		fmt.Fprintf(&out, "digest %s\n", pin.digest)
		fmt.Fprintf(&out, "values %d\n", len(pin.values))
		for index, value := range pin.values {
			fmt.Fprintf(&out, "  %d %s\n", index, operationalRowPinValue(value))
		}
	}
	return out.Bytes()
}

func firstOperationalRowPinDifference(got, want []byte) string {
	gotLines := strings.Split(string(got), "\n")
	wantLines := strings.Split(string(want), "\n")
	for index := range max(len(gotLines), len(wantLines)) {
		gotLine, wantLine := "<none>", "<none>"
		if index < len(gotLines) {
			gotLine = gotLines[index]
		}
		if index < len(wantLines) {
			wantLine = wantLines[index]
		}
		if gotLine != wantLine {
			return fmt.Sprintf("line %d:\n got: %s\nwant: %s", index+1, gotLine, wantLine)
		}
	}
	return "no differing line"
}

// TestOperationalRowPinsAreStable pins, for one row of each of the fifteen
// operational row types, the JSON bytes, the effect digest and the ClickHouse
// value list to testdata/operational_row_pins.golden. Only
// -update-operational-row-pins writes the golden.
func TestOperationalRowPinsAreStable(t *testing.T) {
	pins := operationalRowPins(t)
	types := map[reflect.Type]bool{}
	for _, pin := range pins {
		types[pin.rowType] = true
	}
	if len(pins) != 15 || len(types) != 15 {
		t.Fatalf("pins = %d of %d row types, want one for each of the 15 operational row types", len(pins), len(types))
	}
	got := renderOperationalRowPins(pins)
	if *updateOperationalRowPins {
		if err := os.WriteFile(operationalRowPinsGolden, got, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(operationalRowPinsGolden)
	if err != nil {
		t.Fatalf("read %s: %v", operationalRowPinsGolden, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("%s differs from the producers, first at %s", operationalRowPinsGolden,
			firstOperationalRowPinDifference(got, want))
	}
}

// TestOperationalRowPinsDecodeBackToTheSameBytes reads each pinned JSON row
// from the golden, decodes it as a stored effect is read back (decodeEffectRows
// refuses an unknown field) into its row type, and marshals it again: the
// bytes must not change.
func TestOperationalRowPinsDecodeBackToTheSameBytes(t *testing.T) {
	data, err := os.ReadFile(operationalRowPinsGolden)
	if err != nil {
		t.Fatal(err)
	}
	pinned := map[string]json.RawMessage{}
	name := ""
	for _, line := range strings.Split(string(data), "\n") {
		switch {
		case strings.HasPrefix(line, "== "):
			name = strings.Fields(line)[1]
		case strings.HasPrefix(line, "json "):
			pinned[name] = json.RawMessage(strings.TrimPrefix(line, "json "))
		}
	}
	pins := operationalRowPins(t)
	if len(pinned) != len(pins) {
		t.Fatalf("golden json rows = %d, want %d", len(pinned), len(pins))
	}
	for _, pin := range pins {
		encoded, ok := pinned[pin.name]
		if !ok {
			t.Fatalf("%s: no json row in %s", pin.name, operationalRowPinsGolden)
		}
		effect, err := BuildEffectBatch(pin.destination, EffectReadbackRequired, []json.RawMessage{encoded})
		if err != nil {
			t.Fatalf("%s: effect: %v", pin.name, err)
		}
		row, err := pin.decode(effect)
		if err != nil {
			t.Fatalf("%s: decode: %v", pin.name, err)
		}
		if reflect.TypeOf(row) != pin.rowType {
			t.Fatalf("%s: decoded %T, want %s", pin.name, row, pin.rowType)
		}
		again, err := json.Marshal(row)
		if err != nil {
			t.Fatalf("%s: marshal: %v", pin.name, err)
		}
		if !bytes.Equal(again, encoded) {
			t.Errorf("%s: decoded row marshals to\n%s\nwant\n%s", pin.name, again, encoded)
		}
	}
}
