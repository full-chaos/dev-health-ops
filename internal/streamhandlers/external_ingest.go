package streamhandlers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/api/recordvalidation"
	"github.com/full-chaos/dev-health-ops/internal/streamrunner"
	"github.com/google/uuid"
)

const externalSchemaVersion = "external-ingest.v1"

// externalRefusal* are the refusal codes this handler emits. They are a CLOSED
// vocabulary: jobruntime.MetricsCollector refuses to record a reason it does
// not know (telemetry_sync.go's externalRefusalReasons), so adding a refusal path
// here without extending that list fails loudly instead of exposing a series
// nobody declared.
const (
	externalRefusalInvalidField        = "invalid_field"
	externalRefusalUnresolvableProject = "unresolvable_project_entity"
	externalRefusalContradictoryEvent  = "contradictory_event_id"
	externalRefusalNamelessMembership  = "membership_event_names_no_project"
)

var externalSystems = map[string]struct{}{
	"github": {}, "gitlab": {}, "jira": {}, "linear": {}, "custom": {}, "pagerduty": {}, "atlassian": {},
}

var operationalExternalKinds = map[string]struct{}{
	"operational_service.v1": {}, "operational_incident.v1": {}, "operational_alert.v1": {},
	"incident_timeline_event.v1": {}, "incident_note.v1": {}, "incident_responder.v1": {},
	"escalation_policy.v1": {}, "on_call_schedule.v1": {}, "on_call_assignment.v1": {},
	"operational_team.v1": {}, "operational_user.v1": {}, "service_repository_mapping.v1": {},
}

// `project_membership_transition.v1` (CHAOS-4194) is registered for github,
// jira and linear ONLY.
//
// GITLAB IS DELIBERATELY ABSENT, and this is the fail-closed half of the
// vocabulary constraint rather than an oversight. GitLab's own "project"
// concept IS this schema's repo_id -- gitLabProjectID() maps it straight onto
// the repository -- so any gitlab producer would necessarily write a
// repo-derived id into from/to_project_id, which resolves to no `projects` row.
// There is no correct gitlab row to admit, so the registry refuses the kind
// outright and the refusal is recorded as unsupported_kind_for_system rather
// than discovered later as rows that join to nothing.
//
// `custom` is excluded for the older reason: the kind keys on a subject id
// derived from a provider-specific rule, and the custom-push derivation
// ("custom:<instance>:<key>") has no `work_items` counterpart to join.
// pagerduty/atlassian have no project entity at all.
var externalAllowedKinds = map[string]map[string]struct{}{
	"github":    kindSet("repository.v1", "identity.v1", "team.v1", "work_item.v1", "work_item_transition.v1", "project_membership_transition.v1", "work_item_dependency.v1", "pull_request.v1", "review.v1", "commit.v1"),
	"gitlab":    kindSet("repository.v1", "identity.v1", "team.v1", "work_item.v1", "work_item_transition.v1", "work_item_dependency.v1", "pull_request.v1", "review.v1", "commit.v1"),
	"jira":      kindSet("identity.v1", "team.v1", "work_item.v1", "work_item_transition.v1", "project_membership_transition.v1", "work_item_dependency.v1"),
	"linear":    kindSet("identity.v1", "team.v1", "work_item.v1", "work_item_transition.v1", "project_membership_transition.v1", "work_item_dependency.v1"),
	"custom":    kindSet("repository.v1", "identity.v1", "team.v1", "pull_request.v1", "review.v1", "commit.v1"),
	"pagerduty": kindSet("identity.v1", "team.v1"),
	"atlassian": kindSet("identity.v1", "team.v1"),
}

func init() {
	for system := range externalAllowedKinds {
		if system == "jira" || system == "linear" {
			continue
		}
		for kind := range operationalExternalKinds {
			externalAllowedKinds[system][kind] = struct{}{}
		}
	}
}

type externalPointer struct {
	IngestionID    uuid.UUID
	OrgID          string
	SourceSystem   string
	SourceInstance string
	SchemaVersion  string
}

type externalBatch struct {
	Pointer         externalPointer
	SourceID        uuid.UUID
	EntityFamily    string
	ItemsReceived   int
	WindowStartedAt *time.Time
	WindowEndedAt   *time.Time
	Payload         []byte
	Skip            bool
}

type externalRejection struct {
	Index                                 int
	Kind, ExternalID, Code, Message, Path string
}

type externalCompletion struct {
	Accepted, Rejected int
	RecordCounts       map[string]int
	Rejections         []externalRejection
	Scope              ExternalRecomputeScope
}

type ExternalRecomputeScope struct {
	OrgID, SourceSystem, SourceInstance string
	IngestionID                         uuid.UUID
	RepoIDs, TeamIDs, RecordKinds       []string
	WindowStart, WindowEnd              *time.Time
}

type externalBatchRepository interface {
	LoadForProcessing(context.Context, externalPointer) (externalBatch, error)
	OperationalAllowed(context.Context, string) (bool, error)
	Complete(context.Context, externalBatch, externalCompletion) error
	Fail(context.Context, externalPointer, string) error
}

type externalSinkRecord struct {
	Index      int
	Kind       string
	ExternalID string
	Payload    map[string]any
}

type externalSinkBatch struct {
	Pointer  externalPointer
	SourceID uuid.UUID
	Records  []externalSinkRecord
}

type externalBatchSink interface {
	Write(context.Context, externalSinkBatch) (ExternalRecomputeScope, error)
}

type externalRecomputeScheduler interface {
	Schedule(context.Context, ExternalRecomputeScope) error
}

// ExternalIngestObserver reports what this handler durably wrote and what it
// refused. It is satisfied by *jobruntime.MetricsCollector; the interface is
// declared here, on the consumer side, so streamhandlers does not depend on
// the telemetry package.
//
// Errors from these calls are deliberately DISCARDED at the call sites. A
// bounded-label rejection means the exposition is wrong, not that the batch
// is: failing an already-durable ingest because a counter refused a label
// would turn a telemetry defect into data loss.
type ExternalIngestObserver interface {
	ObserveExternalProjectMembershipsSunk(provider string, rows int) error
	ObserveExternalKindRefused(sourceSystem, reason string) error
}

type ExternalIngestHandler struct {
	repository externalBatchRepository
	sink       externalBatchSink
	scheduler  externalRecomputeScheduler
	observer   ExternalIngestObserver
	backoff    []time.Duration
}

// NewExternalIngestHandler builds the handler. observer may be nil -- the
// stream-runner profiles that do not expose a Prometheus surface pass nil
// rather than a no-op double, so a missing observer is a visible absence at
// the construction site instead of a silently inert object.
func NewExternalIngestHandler(repository externalBatchRepository, sink externalBatchSink, scheduler externalRecomputeScheduler, observer ExternalIngestObserver) (*ExternalIngestHandler, error) {
	if repository == nil || sink == nil {
		return nil, streamrunner.ErrInvalidConfig
	}
	return &ExternalIngestHandler{
		repository: repository, sink: sink, scheduler: scheduler, observer: observer,
		backoff: []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second},
	}, nil
}

// observeOutcome records the batch's telemetry. It runs AFTER Complete has
// persisted the outcome, not at classification time: normalizeExternalRecords
// runs once per Handle, but writeWithRetries can retry the sink, and the
// handler returns an error on exhaustion so the message is redelivered and the
// whole batch re-normalized. Counting refusals before the outcome is durable
// would multiply every refusal in a batch that also contained a record whose
// write was slow to succeed.
//
// This position UNDERCOUNTS one case, and that is the deliberate half of the
// trade (codex adversarial review, round 1). Write() sends one ClickHouse
// batch per kind, so if the transition kind sends and a LATER kind exhausts
// its retries, transition rows exist on disk while this never runs. The choice
// is undercount-on-failure versus overcount-on-retry, and undercount is the
// safer error: an exhausted batch is already loud -- the handler returns an
// error, the stream retries it, and it eventually quarantines -- whereas an
// inflated sunk counter is silent and would be read as healthy throughput.
func (h *ExternalIngestHandler) observeOutcome(pointer externalPointer, counts map[string]int, rejections []externalRejection) {
	if h.observer == nil {
		return
	}
	//nolint:errcheck // see ExternalIngestObserver: telemetry must not fail an ingest.
	_ = h.observer.ObserveExternalProjectMembershipsSunk(
		pointer.SourceSystem, counts["project_membership_transition.v1"])
	for _, rejection := range rejections {
		//nolint:errcheck // see above.
		_ = h.observer.ObserveExternalKindRefused(pointer.SourceSystem, rejection.Code)
	}
}

func (h *ExternalIngestHandler) Handle(ctx context.Context, message streamrunner.Message) error {
	pointer, err := parseExternalPointer(message)
	if err != nil {
		return err
	}
	batch, err := h.repository.LoadForProcessing(ctx, pointer)
	if err != nil {
		return err
	}
	if batch.Skip {
		return nil
	}
	envelope, err := parseExternalEnvelope(batch.Payload)
	if err != nil {
		return err
	}
	if envelope.SchemaVersion != externalSchemaVersion || envelope.Source.System != pointer.SourceSystem ||
		envelope.Source.Instance != pointer.SourceInstance || envelope.Source.EntityFamily != batch.EntityFamily {
		return &streamrunner.PermanentError{Reason: "external_pointer_payload_mismatch"}
	}
	if envelope.Source.EntityFamily == "operational" {
		allowed, err := h.repository.OperationalAllowed(ctx, pointer.OrgID)
		if err != nil {
			return fmt.Errorf("evaluate external operational entitlement: %w", err)
		}
		if !allowed {
			return &streamrunner.PermanentError{Reason: "feature_disabled"}
		}
	}
	if len(envelope.Records) != batch.ItemsReceived {
		return &streamrunner.PermanentError{Reason: "external_record_count_mismatch"}
	}
	accepted, rejections, counts := normalizeExternalRecords(pointer, envelope)
	scope := ExternalRecomputeScope{
		OrgID: pointer.OrgID, SourceSystem: pointer.SourceSystem,
		SourceInstance: pointer.SourceInstance, IngestionID: pointer.IngestionID,
		WindowStart: batch.WindowStartedAt, WindowEnd: batch.WindowEndedAt,
	}
	if len(accepted) > 0 {
		scope, err = h.writeWithRetries(ctx, externalSinkBatch{
			Pointer: pointer, SourceID: batch.SourceID, Records: accepted,
		})
		if err != nil {
			return err
		}
		if scope.OrgID == "" {
			scope.OrgID = pointer.OrgID
		}
		if scope.SourceSystem == "" {
			scope.SourceSystem = pointer.SourceSystem
		}
		if scope.SourceInstance == "" {
			scope.SourceInstance = pointer.SourceInstance
		}
		if scope.IngestionID == uuid.Nil {
			scope.IngestionID = pointer.IngestionID
		}
		if scope.WindowStart == nil {
			scope.WindowStart = batch.WindowStartedAt
		}
		if scope.WindowEnd == nil {
			scope.WindowEnd = batch.WindowEndedAt
		}
	}
	completion := externalCompletion{
		Accepted: len(accepted), Rejected: len(rejections),
		RecordCounts: counts, Rejections: rejections, Scope: scope,
	}
	if err := h.repository.Complete(ctx, batch, completion); err != nil {
		return err
	}
	h.observeOutcome(pointer, counts, rejections)
	if h.scheduler != nil && len(accepted) > 0 {
		// Completion persisted the pending scope transactionally. Scheduling
		// is best-effort here; a crash or outage is recovered by the scheduler's
		// pending-scope scan rather than replaying already-terminal sink writes.
		_ = h.scheduler.Schedule(ctx, scope)
	}
	return nil
}

func (h *ExternalIngestHandler) writeWithRetries(ctx context.Context, batch externalSinkBatch) (ExternalRecomputeScope, error) {
	scope, err := h.sink.Write(ctx, batch)
	for _, delay := range h.backoff {
		if err == nil {
			return scope, nil
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ExternalRecomputeScope{}, ctx.Err()
		case <-timer.C:
		}
		scope, err = h.sink.Write(ctx, batch)
	}
	if err != nil {
		return ExternalRecomputeScope{}, fmt.Errorf("external ingest durable sink retries exhausted: %w", err)
	}
	return scope, nil
}

func (h *ExternalIngestHandler) FinalizePermanent(ctx context.Context, message streamrunner.Message, reason string) error {
	pointer, err := parseExternalPointer(message)
	if err != nil {
		// A malformed UUID has no addressable status row. Its durable DLQ row
		// is the only possible terminal record.
		return nil
	}
	return h.repository.Fail(ctx, pointer, reason)
}

func parseExternalPointer(message streamrunner.Message) (externalPointer, error) {
	parts := strings.Split(message.Stream, ":")
	if len(parts) != 3 || parts[0] != "external-ingest" || parts[2] != "batches" {
		return externalPointer{}, &streamrunner.PermanentError{Reason: "invalid_external_stream"}
	}
	id, err := uuid.Parse(message.Fields["ingestion_id"])
	if err != nil {
		return externalPointer{}, &streamrunner.PermanentError{Reason: "invalid_external_ingestion_id"}
	}
	pointer := externalPointer{
		IngestionID: id, OrgID: strings.TrimSpace(message.Fields["org_id"]),
		SourceSystem:   strings.TrimSpace(message.Fields["source_system"]),
		SourceInstance: strings.TrimSpace(message.Fields["source_instance"]),
		SchemaVersion:  strings.TrimSpace(message.Fields["schema_version"]),
	}
	if pointer.OrgID == "" || pointer.OrgID != parts[1] || pointer.SourceInstance == "" ||
		pointer.SchemaVersion != externalSchemaVersion {
		return externalPointer{}, &streamrunner.PermanentError{Reason: "invalid_external_pointer"}
	}
	if _, ok := externalSystems[pointer.SourceSystem]; !ok {
		return externalPointer{}, &streamrunner.PermanentError{Reason: "invalid_external_source"}
	}
	return pointer, nil
}

type externalEnvelope struct {
	SchemaVersion  string
	IdempotencyKey string
	Source         struct {
		Type, System, Instance, EntityFamily string
	}
	Records []externalRecord
}

type externalRecord struct {
	Kind, ExternalID string
	Payload          map[string]any
	// OrderedPayload is the payload decoded via pyjson.Decode: input key
	// ORDER preserved, not just numeric type. recordvalidation.ValidateRecords
	// needs this -- envelope_pydantic.go's own doc comment confirms
	// pydantic's extra_forbidden errors are reported in INPUT order, which
	// a map[string]any (Go map iteration order, unrelated to JSON input
	// order) cannot reproduce. Payload is DERIVED from this value (see
	// payloadFromOrdered), not decoded from the raw bytes separately, so
	// the two can never disagree on what a byte sequence means.
	OrderedPayload *pyjson.Object
}

// payloadFromOrdered converts a decoded pyjson value into the
// map[string]any/[]any/json.Number shapes every other consumer of a
// record's payload already expects (sink writers via numberField/
// integerField, the project-membership check, etc.) -- the same shapes a
// plain encoding/json decode with UseNumber() would have produced, EXCEPT
// a string carries pyjson's WTF-8 (a lone UTF-16 surrogate stays one, as in
// a Python str) instead of encoding/json's U+FFFD replacement. Deriving
// Payload this way, from the one pyjson.Decode already done for
// OrderedPayload, is what keeps the two views structurally unable to
// disagree -- a second independent decode is exactly how they could.
//
// pyjson.Int becomes json.Number via its exact decimal string (never
// float64: a big integer like 9223372036854775808 would lose the precision
// the overflow-detecting numeric conversions in external_clickhouse.go
// depend on). pyjson.Float becomes a plain float64 -- numberField/
// integerField already accept float64 directly, and pyjson.Float is
// already the result of the same strconv.ParseFloat that can overflow to
// +/-Inf, which those helpers already reject.
func payloadFromOrdered(value pyjson.Value) any {
	switch typed := value.(type) {
	case *pyjson.Object:
		out := make(map[string]any, typed.Len())
		for _, key := range typed.Keys() {
			item, _ := typed.Get(key)
			out[key] = payloadFromOrdered(item)
		}
		return out
	case []pyjson.Value:
		out := make([]any, len(typed))
		for index, item := range typed {
			out[index] = payloadFromOrdered(item)
		}
		return out
	case pyjson.Int:
		return json.Number(typed.Int.String())
	case pyjson.Float:
		return float64(typed)
	}
	return value
}

func parseExternalEnvelope(raw []byte) (externalEnvelope, error) {
	var wire struct {
		SchemaVersion  string `json:"schemaVersion"`
		IdempotencyKey string `json:"idempotencyKey"`
		Source         struct {
			Type         string  `json:"type"`
			System       string  `json:"system"`
			Instance     string  `json:"instance"`
			EntityFamily string  `json:"entityFamily"`
			Producer     *string `json:"producer"`
			Version      *string `json:"producerVersion"`
		} `json:"source"`
		Window *struct {
			StartedAt string `json:"startedAt"`
			EndedAt   string `json:"endedAt"`
		} `json:"window"`
		Records []struct {
			Kind       string          `json:"kind"`
			ExternalID string          `json:"externalId"`
			Payload    json.RawMessage `json:"payload"`
		} `json:"records"`
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return externalEnvelope{}, &streamrunner.PermanentError{Reason: "invalid_external_payload"}
	}
	if err := ensureJSONEOF(decoder); err != nil || wire.SchemaVersion == "" || wire.IdempotencyKey == "" ||
		wire.Source.System == "" || wire.Source.Instance == "" || len(wire.Records) == 0 || len(wire.Records) > 1000 {
		return externalEnvelope{}, &streamrunner.PermanentError{Reason: "invalid_external_payload"}
	}
	entityFamily := wire.Source.EntityFamily
	if entityFamily == "" {
		entityFamily = "legacy"
	}
	if wire.Source.Type == "" {
		wire.Source.Type = "customer_push"
	}
	if wire.Source.Type != "customer_push" || (entityFamily != "legacy" && entityFamily != "operational") {
		return externalEnvelope{}, &streamrunner.PermanentError{Reason: "invalid_external_payload"}
	}
	if wire.Window != nil {
		started, startErr := time.Parse(time.RFC3339Nano, wire.Window.StartedAt)
		ended, endErr := time.Parse(time.RFC3339Nano, wire.Window.EndedAt)
		if startErr != nil || endErr != nil || ended.Before(started) {
			return externalEnvelope{}, &streamrunner.PermanentError{Reason: "invalid_external_payload"}
		}
	}
	envelope := externalEnvelope{SchemaVersion: wire.SchemaVersion, IdempotencyKey: wire.IdempotencyKey, Records: make([]externalRecord, 0, len(wire.Records))}
	envelope.Source.Type, envelope.Source.System, envelope.Source.Instance, envelope.Source.EntityFamily = wire.Source.Type, wire.Source.System, wire.Source.Instance, entityFamily
	for _, record := range wire.Records {
		if record.Kind == "" || record.ExternalID == "" || len(record.Payload) == 0 || string(record.Payload) == "null" {
			return externalEnvelope{}, &streamrunner.PermanentError{Reason: "invalid_external_payload"}
		}
		// ONE decode of the payload bytes, via pyjson.Decode (input order +
		// exact Int/Float -- what ValidateRecords needs). Payload
		// (map[string]any -- every other consumer: sink writers, the
		// project-membership check) is DERIVED from that same decoded
		// value via payloadFromOrdered, not a second independent decode.
		// A second decode is how the two views used to disagree: pyjson
		// keeps a lone UTF-16 surrogate the way Python's json.loads does,
		// while encoding/json's own decoder replaces it with U+FFFD --
		// deriving one from the other makes that divergence structurally
		// impossible instead of patching one instance of it. A payload
		// that isn't a JSON object (or is otherwise malformed) fails the
		// same way the old single-pass decoder would have failed the
		// whole envelope.
		orderedValue, err := pyjson.Decode(record.Payload)
		if err != nil {
			return externalEnvelope{}, &streamrunner.PermanentError{Reason: "invalid_external_payload"}
		}
		orderedPayload, ok := orderedValue.(*pyjson.Object)
		if !ok {
			return externalEnvelope{}, &streamrunner.PermanentError{Reason: "invalid_external_payload"}
		}
		payload, ok := payloadFromOrdered(orderedPayload).(map[string]any)
		if !ok || payload == nil {
			return externalEnvelope{}, &streamrunner.PermanentError{Reason: "invalid_external_payload"}
		}
		envelope.Records = append(envelope.Records, externalRecord{
			Kind: record.Kind, ExternalID: record.ExternalID, Payload: payload, OrderedPayload: orderedPayload,
		})
	}
	return envelope, nil
}

func ensureJSONEOF(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return fmt.Errorf("extra JSON value")
	}
	return nil
}

// externalShapeErrorsByIndex ports normalize_batch's own precedence
// exactly: validate_records/ValidateRecords runs over EVERY record first,
// and the FIRST error per index wins the batch's one persisted rejection
// slot for that record (validate_records/ValidateRecords itself emits
// errors in field-declaration order, so "first" is well-defined) --
// confirmed from normalize.py's shape_error_by_index.setdefault(...), not
// inferred. A shape error at an index, once found, is checked BEFORE
// unsupported_kind_for_system in the caller: normalize_batch never reaches
// its own kind-for-system check when validate_records already rejected
// that index.
func externalShapeErrorsByIndex(records []externalRecord) map[int]recordvalidation.ValidationErrorItem {
	inputs := make([]recordvalidation.RecordInput, len(records))
	for index, record := range records {
		inputs[index] = recordvalidation.RecordInput{Kind: record.Kind, Payload: record.OrderedPayload}
	}
	byIndex := make(map[int]recordvalidation.ValidationErrorItem)
	for _, item := range recordvalidation.ValidateRecords(inputs) {
		if _, exists := byIndex[item.Index]; !exists {
			byIndex[item.Index] = item
		}
	}
	return byIndex
}

// shapeRejection builds an externalRejection straight from a
// ValidationErrorItem -- NOT through the rejection() helper below, which
// Sprintf's its own "records[%d]." prefix onto whatever path it is given;
// ValidationErrorItem.Path is already fully qualified
// (externalingest/validate.go's errorPath), so routing it through
// rejection() would double-prefix it.
func shapeRejection(record externalRecord, item recordvalidation.ValidationErrorItem) externalRejection {
	return externalRejection{
		Index: item.Index, Kind: record.Kind, ExternalID: record.ExternalID,
		Code: item.Code, Message: item.Message, Path: item.Path,
	}
}

func normalizeExternalRecords(pointer externalPointer, envelope externalEnvelope) ([]externalSinkRecord, []externalRejection, map[string]int) {
	accepted := make([]externalSinkRecord, 0, len(envelope.Records))
	rejections := make([]externalRejection, 0)
	counts := make(map[string]int)
	seenMembershipEvents := map[string]string{}
	shapeErrors := externalShapeErrorsByIndex(envelope.Records)
	for index, record := range envelope.Records {
		if externalKindsWithoutPythonModel[record.Kind] {
			// This kind has no Python-side model at all (see
			// externalKindsWithoutPythonModel's doc comment) -- ValidateRecords
			// would report unknown_kind for every record of it, a real
			// behavior change with no Python reference to prove correct
			// against. Kept on its EXACT pre-CHAOS-6345 order and validator
			// (kind-for-system, then entity-family, then this file's own
			// field table) until that question resolves.
			if _, allowed := externalAllowedKinds[pointer.SourceSystem][record.Kind]; !allowed {
				rejections = append(rejections, rejection(index, record, "unsupported_kind_for_system", "record kind is not accepted for source system", "kind"))
				continue
			}
			_, operational := operationalExternalKinds[record.Kind]
			if (envelope.Source.EntityFamily == "operational") != operational {
				rejections = append(rejections, rejection(index, record, "entity_family_mismatch", "record kind does not match source entity family", "kind"))
				continue
			}
			if err := validateExternalRecordFieldTable(record.Kind, record.Payload); err != nil {
				rejections = append(rejections, rejection(index, record, "invalid_field", err.Error(), "payload"))
				continue
			}
		} else if item, hasShapeError := shapeErrors[index]; hasShapeError {
			rejections = append(rejections, shapeRejection(record, item))
			continue
		} else {
			if _, allowed := externalAllowedKinds[pointer.SourceSystem][record.Kind]; !allowed {
				rejections = append(rejections, rejection(index, record, "unsupported_kind_for_system", "record kind is not accepted for source system", "kind"))
				continue
			}
			_, operational := operationalExternalKinds[record.Kind]
			if (envelope.Source.EntityFamily == "operational") != operational {
				rejections = append(rejections, rejection(index, record, "entity_family_mismatch", "record kind does not match source entity family", "kind"))
				continue
			}
		}
		// Every remaining project-membership contradiction lives here rather
		// than in the schema table, because each one is a conflict BETWEEN two
		// values -- two payload fields, or a payload field and the batch
		// pointer -- and a per-field rule can only see one field at a time.
		//
		// Scoped to this kind deliberately. work_item.v1 and
		// work_item_transition.v1 accept the same provider mismatch today, and
		// widening the check to them is a behaviour change for existing
		// producers that belongs in its own ticket, not smuggled in here.
		if record.Kind == "project_membership_transition.v1" {
			if code, message := refuseProjectMembershipContradiction(pointer, record.Payload, seenMembershipEvents); code != "" {
				rejections = append(rejections, rejection(index, record, code, message, "payload"))
				continue
			}
		}
		if isGitFamilyKind(record.Kind) && (pointer.SourceSystem == "github" || pointer.SourceSystem == "gitlab" || pointer.SourceSystem == "custom") {
			repo := stringField(record.Payload, "repositoryExternalId")
			if record.Kind == "repository.v1" {
				repo = stringField(record.Payload, "externalId")
			}
			if !strings.EqualFold(repo, pointer.SourceInstance) {
				rejections = append(rejections, rejection(index, record, "record_outside_source_instance", "repository identifier does not match source instance", "payload"))
				continue
			}
		}
		// normalize.py's own post-shape check (not part of validate_records'
		// shape rules -- ServiceRepositoryMappingV1.repo_full_name/
		// repo_provider are BOTH Optional at the pydantic model level, so
		// shape validation alone never catches either one's absence; Python
		// enforces "both present, or neither is checked here" as this
		// separate semantic check, immediately after the git-family
		// instance-scoping check and before operational dispatch).
		//
		// This check tests == "" on BOTH fields, not just nil/is-None like
		// Python's own guard (normalize.py:589-591) does -- a deliberate,
		// reviewed divergence, not an oversight. Python's guard alone lets
		// repoFullName: "" through; what actually catches it downstream is
		// ServiceRepositoryMapping.__post_init__ (models/operational.py:283,
		// "not self.repo_full_name"), called UNGUARDED from
		// _normalize_operational_record (normalize.py:610) -- no try/except
		// anywhere between there and normalize_batch's own return, so that
		// raise is an unhandled OperationalContractError that aborts the
		// whole batch, contradicting normalize_batch's own docstring
		// ("Never raises for record content -- every per-record problem
		// becomes a RecordRejection"). That is a Python-side defect, not a
		// stricter reference behavior to port; per the no-Python-fixes rule
		// it stays undisturbed. Go's early, clean == "" rejection is kept
		// as the correct behavior for this one edge.
		if record.Kind == "service_repository_mapping.v1" {
			if stringField(record.Payload, "repoFullName") == "" || stringField(record.Payload, "repoProvider") == "" {
				rejections = append(rejections, rejection(index, record, "repository_identity_required", "service_repository_mapping requires repoFullName and repoProvider", "payload"))
				continue
			}
		}
		accepted = append(accepted, externalSinkRecord{Index: index, Kind: record.Kind, ExternalID: record.ExternalID, Payload: record.Payload})
		counts[record.Kind]++
	}
	return accepted, rejections, counts
}

// refuseProjectMembershipContradiction returns a non-empty refusal code for a
// project_membership_transition.v1 payload that validated field-by-field and is
// still wrong as a whole. Each case below produced a row that looked perfectly
// well-formed and failed somewhere downstream instead of at the boundary.
//
// seenEvents carries the batch's event_id -> content fingerprint map and is
// mutated here. Context Fabric left the same-event_id/different-content refusal
// optional ("the sink MAY refuse ... if cheap on the dedupe path"); within one
// batch it is a map lookup, so it is done. It cannot span batches -- that would
// need a read of the table on the write path -- and it does not need to: the
// event_id formula is content-determined, so a cross-batch collision with
// different content is a producer defect the in-batch check already
// demonstrates loudly the first time both rows ride together.
func refuseProjectMembershipContradiction(pointer externalPointer, payload map[string]any, seenEvents map[string]string) (string, string) {
	// Project ids are PROVIDER-SCOPED, so a record claiming a different
	// provider than the batch it arrived in files one provider's project
	// identity under another's namespace -- a row that looks well-formed and
	// resolves against the wrong catalogue. The schema enum cannot catch it: it
	// validates the field in isolation, and the contradiction exists only
	// relative to the pointer.
	provider := stringField(payload, "provider")
	if provider != pointer.SourceSystem {
		return externalRefusalInvalidField, "provider does not match the batch source system"
	}
	// The subject declaration decides the entire identity derivation, so what
	// the OTHER identity fields must say depends on it.
	switch stringField(payload, "subjectKind") {
	case externalSubjectPullRequest:
		// A PR number identifies nothing without its repository, and the
		// derived repo uuid is a sorting-key member.
		if stringField(payload, "repositoryExternalId") == "" {
			return externalRefusalInvalidField, "a pull_request subject requires repositoryExternalId"
		}
		// subject_id is the PR number as a decimal string. Accepting anything
		// else would put a value in the key that git_pull_requests.number can
		// never equal, so the row would join to no PR while looking like it
		// named one.
		if !isDecimalDigits(stringField(payload, "externalKey")) {
			return externalRefusalInvalidField, "a pull_request subject requires externalKey to be a decimal number"
		}
		if stringField(payload, "workItemType") != "" {
			return externalRefusalInvalidField, "a pull_request subject must not declare workItemType"
		}
	default:
		// The positive declaration, kept from the earlier build: omitting
		// workItemType used to fall through to the issue-shaped derivation.
		if stringField(payload, "workItemType") != "issue" {
			return externalRefusalInvalidField, "a work_item subject must declare workItemType issue"
		}
		// And the repository, for the repo-scoped providers. Leaving it
		// optional left the old fallback reachable by simply not sending it:
		// externalWorkItemInstance drops back to the BATCH POINTER, so an
		// org-scoped github batch naming work item 7 with no repository derives
		// `gh:acme#7` while the work item it means is `gh:acme/api#7`. That row
		// joins nothing AND suppresses the presence view's column arm for the
		// subject, because the anti-join matches on the id nobody else uses --
		// two wrong answers from one omitted field. The earlier build fixed the
		// derivation to consult the record's own repository; this closes the
		// hole where the record declines to have one.
		//
		// github only. jira and linear are repo-less: their subject ids carry
		// no instance at all (`jira:KEY`, `linear:KEY`), so no fallback can
		// change what they derive, and demanding a repository from a provider
		// that has none would refuse every valid row.
		if pointer.SourceSystem == "github" && stringField(payload, "repositoryExternalId") == "" {
			return externalRefusalInvalidField,
				"a github work_item subject requires repositoryExternalId to derive a joinable subject id"
		}
	}
	// A row names the project JOINED in to_project_id and the project LEFT in
	// from_project_id, either of which may be "": add is ("", P), remove is
	// (P, ""), a move is (P, Q) in one row (Context Fabric, 2026-08-24).
	//
	// ("", "") names NEITHER, and is refused. It reads like "removed from every
	// project", and under the earlier one-project-per-subject keying that is
	// what it meant -- but presence is now keyed per (subject, project), so a
	// removal has to say WHICH membership it ends. A bare ("", "") row would be
	// an event about no project at all: it could not retire anything, and it
	// would sit in the history looking like a removal that silently did
	// nothing. Refusing it is what lets the view trust that every row it reads
	// names at least one project.
	fromID := stringField(payload, "fromProjectId")
	toID, toKey := stringField(payload, "toProjectId"), stringField(payload, "toProjectKey")
	// Checked BEFORE the names-no-project rule below, because both fire on a
	// payload carrying only a destination key and this is the more specific
	// diagnosis: the producer did name a destination, it just named one that
	// cannot resolve. A `projects` row's identity is (provider, id), so a key
	// with no id is neither an assignment the graph can follow nor a removal.
	//
	// The MIRROR case is deliberately allowed: an id with no key is normal.
	// GitHub Projects V2 boards have a number and a title and no key concept at
	// all, so requiring one would refuse every github membership row.
	if toID == "" && toKey != "" {
		return externalRefusalInvalidField, "a destination key with no project id resolves to no projects row"
	}

	if fromID == "" && toID == "" {
		return externalRefusalNamelessMembership,
			"a membership event must name the project joined, the project left, or both"
	}
	// The vocabulary constraint. "" is the single value exempt from it, because
	// it is the sentinel rather than a project. Anything else must at least be
	// capable of resolving to a `projects` row for this provider.
	for _, field := range []string{"fromProjectId", "toProjectId"} {
		value := stringField(payload, field)
		if value != "" && !externalProjectEntityID(provider, value) {
			return externalRefusalUnresolvableProject,
				field + " is not a " + provider + " project entity"
		}
	}
	// event_id is the idempotency member of the sorting key. Two records
	// asserting the same event with different content leave FINAL to pick
	// arbitrarily between them, so the pair is refused rather than resolved.
	eventID := stringField(payload, "eventId")
	fingerprint := strings.Join([]string{
		stringField(payload, "subjectKind"), stringField(payload, "externalKey"),
		stringField(payload, "repositoryExternalId"), stringField(payload, "occurredAt"),
		stringField(payload, "fromProjectId"), toID,
		stringField(payload, "fromProjectKey"), toKey,
	}, "\x00")
	if previous, seen := seenEvents[eventID]; seen && previous != fingerprint {
		return externalRefusalContradictoryEvent, "event_id already names different content in this batch"
	}
	seenEvents[eventID] = fingerprint
	return "", ""
}

func isDecimalDigits(value string) bool {
	if value == "" {
		return false
	}
	for _, char := range value {
		if char < '0' || char > '9' {
			return false
		}
	}
	return true
}

func rejection(index int, record externalRecord, code, message, path string) externalRejection {
	return externalRejection{
		Index: index, Kind: record.Kind, ExternalID: record.ExternalID,
		Code: code, Message: message, Path: fmt.Sprintf("records[%d].%s", index, path),
	}
}

func isGitFamilyKind(kind string) bool {
	return slices.Contains([]string{"repository.v1", "pull_request.v1", "review.v1", "commit.v1"}, kind)
}

func kindSet(values ...string) map[string]struct{} {
	result := make(map[string]struct{}, len(values))
	for _, value := range values {
		result[value] = struct{}{}
	}
	return result
}
