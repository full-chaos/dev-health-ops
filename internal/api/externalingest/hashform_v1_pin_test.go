package externalingest

import (
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
)

// external_ingest_batches.payload_hash is compared on every client retry: a
// moved byte turns a retry of a batch accepted before a deploy into a 409.
func TestPayloadHashV1Pinned(t *testing.T) {
	envelope, err := parseEnvelope([]byte(`{
		"schemaVersion": "external-ingest.v1",
		"idempotencyKey": "pin-key-1",
		"source": {"system": "github", "instance": "example-org/example-repo"},
		"records": [{"kind": "repository.v1", "externalId": "example-org/example-repo", "payload": {"name": "caf\u00e9", "weight": 1.0}}]
	}`))
	if err != nil {
		t.Fatal(err)
	}
	got, err := computePayloadHash(envelope)
	if err != nil {
		t.Fatal(err)
	}
	const want = "6d5c1b385e28ba6cf906953fb5d60c99a3062ad5dbe8f2746036af865cc1649d"
	if got != want {
		t.Fatalf("payload_hash moved: got %s, want %s", got, want)
	}
}

func TestSchemaETagV1Pinned(t *testing.T) {
	limits := pyjson.NewObject()
	limits.Set("maxRecordsPerBatch", 1000)
	document := pyjson.NewObject()
	document.Set("title", "Synthetic \u2014 schema")
	document.Set("limits", limits)
	got, err := computeETag(document)
	if err != nil {
		t.Fatal(err)
	}
	const want = `"f75fca92118ca5471b94410598af7b3ee7289a84b72705cfb14ebb1a9e7eb2a9"`
	if got != want {
		t.Fatalf("schema ETag moved: got %s, want %s", got, want)
	}
}
