// Package hashform holds the frozen JSON byte forms that feed stored or
// compared hashes, keys and signatures: external_ingest_batches.payload_hash,
// the schema ETag, webhook_deliveries.delivery_key and payload_sha256,
// billing_notifications.idempotency_key, ClickHouse team_drift_changes
// change_id, the signed license body and the PagerDuty stream payload whose
// sha256 is a receipt id.
//
// A changed byte here changes a stored key, so a retry, dedupe or decision
// made before a deploy stops matching after it. The v1 forms never change:
// hashform_test.go pins their bytes. Response bodies do not use this package.
// A slice that removes a pyjson writer moves that writer's code here first.
package hashform

import "github.com/full-chaos/dev-health-ops/internal/api/pyjson"

// CanonicalV1 is json.dumps(value, sort_keys=True, separators=(",", ":"))
// with ensure_ascii=True and Python float repr.
func CanonicalV1(value any) ([]byte, error) { return pyjson.MarshalCanonical(value) }

// CompactV1 is json.dumps(value, ensure_ascii=False, separators=(",", ":"),
// allow_nan=False): insertion key order, raw UTF-8, Python float repr.
func CompactV1(value pyjson.Value) ([]byte, error) { return pyjson.Marshal(value) }

// ModelV1 is pydantic-core dump_json: CompactV1 except for float spelling
// (positional down to 1e-5, unpadded exponent, NaN and infinities as null).
func ModelV1(value pyjson.Value) ([]byte, error) { return pyjson.MarshalModel(value) }
