package billing

import (
	"testing"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
)

// billing_notifications.idempotency_key, when no provider event id: a moved
// byte sends the same notification twice across a deploy.
func TestBillingIntentKeyV1Pinned(t *testing.T) {
	attributes := pyjson.NewObject()
	attributes.Set("tier", "team")
	attributes.Set("amount", pyjson.Float(12.5))
	attributes.Set("note", "caf\u00e9")
	intent, err := newBillingIntent("subscription_updated", "00000000-0000-4000-8000-000000000001", "", attributes)
	if err != nil {
		t.Fatal(err)
	}
	const want = "billing:subscription_updated:00000000-0000-4000-8000-000000000001:354282108fed32fcb267d1c67483b03d1979e1b4f168ad23ef15661140774008"
	if intent.key != want {
		t.Fatalf("idempotency_key moved: got %s, want %s", intent.key, want)
	}
}
