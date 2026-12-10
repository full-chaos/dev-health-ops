package webhookintake

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
)

// webhook_deliveries.payload_sha256 (every delivery) and delivery_key (no
// delivery header) are both payloadDigest of the hashform.CanonicalV1 bytes.
func TestDeliveryKeyV1Pinned(t *testing.T) {
	parsed, err := pyjson.DecodeString(`{"zen":"caf\u00e9","hook_id":7,"ratio":1.0,"repository":{"name":"example-repo"}}`)
	if err != nil {
		t.Fatal(err)
	}
	got, err := deliveryKey(webhookEvent{Provider: "github", PayloadParsed: parsed})
	if err != nil {
		t.Fatal(err)
	}
	const want = "sha256:7cd98c93840b1a3a1765cfe6c241740b04f97fbaf4d144162d0d90d705115206"
	if got != want {
		t.Fatalf("delivery_key moved: got %s, want %s", got, want)
	}
	digest, err := payloadDigest(parsed)
	if err != nil {
		t.Fatal(err)
	}
	if digest != "7cd98c93840b1a3a1765cfe6c241740b04f97fbaf4d144162d0d90d705115206" {
		t.Fatalf("payload_sha256 moved: got %s", digest)
	}
	headered, err := deliveryKey(webhookEvent{Provider: "github", DeliveryID: "delivery-synthetic", PayloadParsed: parsed})
	if err != nil || headered != "delivery-synthetic" {
		t.Fatalf("delivery_key with a header = %q, %v; want the header", headered, err)
	}
}

// The PagerDuty stream payload is hashed into the receipt id when the event
// id is empty.
func TestPagerDutyStreamPayloadV1Pinned(t *testing.T) {
	data, err := pyjson.DecodeString(`{"incident":{"title":"caf\u00e9","urgency":0.5}}`)
	if err != nil {
		t.Fatal(err)
	}
	webhook := pagerDutyV3Webhook{
		Event: pagerDutyEvent{
			EventType:  "incident.triggered",
			OccurredAt: time.Date(2026, 1, 2, 3, 4, 5, 600000000, time.UTC),
		},
		data: data,
	}
	got, err := webhook.marshalCanonical()
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"event":{"id":"","event_type":"incident.triggered","occurred_at":"2026-01-02T03:04:05.600000Z","data":{"incident":{"title":"caf` + "\u00e9" + `","urgency":0.5}}}}`
	if string(got) != want {
		t.Fatalf("stream payload moved:\n got %s\nwant %s", got, want)
	}
	sum := sha256.Sum256(got)
	const wantDigest = "b072b1fa5c8b30bb165caf0f23f4742a0c88225e218be94188efb0efde6cc370"
	if hex.EncodeToString(sum[:]) != wantDigest {
		t.Fatalf("receipt digest moved: got %s", hex.EncodeToString(sum[:]))
	}
}
