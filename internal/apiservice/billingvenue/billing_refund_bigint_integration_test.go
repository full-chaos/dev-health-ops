//go:build integration

package billingvenue

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/venueoracle"
)

// TestRefundAmountsBeyondInt32 covers refunds on an invoice whose amount is
// past the int32 range (CHAOS-14852, the follow-up of CHAOS-6613):
//   - POST /billing/refunds for an amount past int32 answers 200 and stores
//     the amount as sent; the remaining balance is refundable; the next
//     request is refused as fully refunded (the balance sum is int64);
//   - GET /billing/refunds/{id} serves the stored amount;
//   - a refund webhook event past int32 is stored, and a later event for the
//     same refund updates the amount (the stored amount is read as int64);
//   - an amount at the int32 bound is stored as sent, and an amount past
//     int64 is still refused: 200, nothing stored.
//
// The proof is Go-only: the Python plane's refund route cannot run (see
// TestRefundCreate).
func TestRefundAmountsBeyondInt32(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	fake := newFakeStripe()
	goStripe := httptest.NewServer(fake.plane("go"))
	t.Cleanup(goStripe.Close)
	env := webhookEnv()
	var pythonEnv []string
	for key, value := range env {
		pythonEnv = append(pythonEnv, key+"="+value)
	}
	var seed billingFixture
	venue := venueoracle.Start(t, ctx, venueoracle.Options{
		GoOnly: true,
		Root:   venueRoot(), Logger: quietLogger(), PythonEnv: pythonEnv, OrglessSuperusers: billingOrglessSuperusers,
		Seed: func(t *testing.T, ctx context.Context, admin *pgxpool.Pool, _ *venueoracle.Venue) map[string]map[string]any {
			seed = billingSeed(t, ctx, admin)
			return seed.tokenSpecs()
		},
	})
	loaded, err := config.Load(config.Spec{Service: config.APIServiceName, LookupEnv: func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		APIAddress: "127.0.0.1:0", RiverDatabaseSchema: "river", APIDatabaseRole: venue.Roles["api"],
		APIDatabaseURI: secrets.NewValue(venue.GoAPIDatabaseURI(t)),
		APIJWTIssuer:   "dev-health-ops", APIJWTAudience: "dev-health-api",
		CORSAllowedOrigins: []string{"http://localhost:3000"},
		StripeSecretKey:    loaded.StripeSecretKey, APIBilling: loaded.APIBilling,
		StripeWebhookSecret: loaded.StripeWebhookSecret, LicensePrivateKey: loaded.LicensePrivateKey,
	}
	base := startBillingVenueAPI(t, ctx, cfg, venue, goStripe.URL)
	goURI := venue.AdminURI(t, venue.GoDB)
	admin, err := pgxpool.New(ctx, goURI)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	row := func(query string) string { return venueoracle.TableRows(t, ctx, goURI, query) }
	orgA := seed.orgA.String()

	const invWide, invHook = "88888888-0000-4000-8000-000000000001", "88888888-0000-4000-8000-000000000002"
	if _, err := admin.Exec(ctx, `INSERT INTO invoices (id, org_id, stripe_invoice_id, stripe_customer_id, status, amount_due, amount_paid,
		currency, payment_intent_id, metadata, created_at, updated_at) VALUES
		($1, $3, 'in_wide', 'cus_A', 'paid', 5000000000, 5000000000, 'usd', 'pi_wide', '{}', now(), now()),
		($2, $3, 'in_wide_hook', 'cus_A', 'paid', 5000000000, 5000000000, 'usd', 'pi_wide_hook', '{}', now(), now())`,
		invWide, invHook, seed.orgA); err != nil {
		t.Fatal(err)
	}

	receipt := ""
	expect := func(label, got, want string) {
		receipt += fmt.Sprintf("%-70s %s\n", label, venueoracle.Mark(got == want))
		if got != want {
			t.Errorf("%s:\n got  %s\n want %s", label, got, want)
		}
	}
	refund := func(name, body string) (venueoracle.Response, string) {
		response := venueoracle.Do(t, base, venueoracle.Request{Name: name, Method: "POST", Path: "/api/v1/billing/refunds",
			Headers: map[string]string{"Authorization": "Bearer " + venue.Tokens["super"], "Content-Type": "application/json"},
			Body:    venueoracle.B64(body)})
		decoder := json.NewDecoder(strings.NewReader(response.Body))
		decoder.UseNumber()
		var answer struct {
			ID     string      `json:"id"`
			Amount json.Number `json:"amount"`
			Status string      `json:"status"`
			Detail string      `json:"detail"`
		}
		_ = decoder.Decode(&answer)
		return response, fmt.Sprintf("%d %s %s %s", response.Status, answer.Amount, answer.Status, answer.Detail)
	}
	servedAmount := func(stripeRefundID string) string {
		id := row(`SELECT id::text FROM refunds WHERE stripe_refund_id = '` + stripeRefundID + `'`)
		if id == "" {
			return "no refund row"
		}
		response := venueoracle.Do(t, base, venueoracle.Request{Name: "get " + stripeRefundID, Method: "GET",
			Path:    "/api/v1/billing/refunds/" + id,
			Headers: map[string]string{"Authorization": "Bearer " + venue.Tokens["super"]}})
		if response.Status != 200 {
			return fmt.Sprintf("status %d: %s", response.Status, response.Body)
		}
		decoder := json.NewDecoder(strings.NewReader(response.Body))
		decoder.UseNumber()
		var body struct {
			Amount json.Number `json:"amount"`
		}
		if err := decoder.Decode(&body); err != nil {
			return "undecodable body: " + response.Body
		}
		return body.Amount.String()
	}

	// 1. The refund route: past int32, then the rest of the balance.
	_, answer := refund("refund past int32", `{"invoice_id":"`+invWide+`","amount":3000000001}`)
	expect("refund past int32: answered, amount, status", answer, "200 3000000001 succeeded ")
	expect("refund past int32: stored", row(`SELECT amount::text || ' ' || status FROM refunds WHERE invoice_id = '`+invWide+`'`), "3000000001 succeeded")
	expect("refund past int32: served by GET /billing/refunds/{id}", servedAmount("re_1"), "3000000001")
	_, answer = refund("the rest of the balance", `{"invoice_id":"`+invWide+`"}`)
	expect("the rest of the balance: answered, amount, status", answer, "200 1999999999 succeeded ")
	_, answer = refund("fully refunded", `{"invoice_id":"`+invWide+`","amount":1}`)
	expect("fully refunded: answered", answer, "400   Invoice has already been fully refunded")
	expect("refund rows, in amount order", row(`SELECT string_agg(amount::text, ',' ORDER BY amount) FROM refunds WHERE invoice_id = '`+invWide+`'`), "1999999999,3000000001")

	// 2. The refund webhook.
	stamp := time.Now().Unix() + 200
	deliver := func(name, refundID string, amount json.Number) venueoracle.Response {
		value := loadWebhookFixture(t, "charge.refund.updated.json")
		value["type"], value["id"] = "charge.refund.updated", "evt_"+strings.NewReplacer(" ", "_", ":", "").Replace(name)
		object := value["data"].(map[string]any)["object"].(map[string]any)
		object["id"], object["status"], object["amount"] = refundID, "succeeded", amount
		object["metadata"] = map[string]any{"org_id": orgA, "invoice_id": invHook}
		body, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return venueoracle.Do(t, base, venueoracle.Request{Name: name, Method: "POST", Path: webhookPath,
			Headers: map[string]string{"Stripe-Signature": webhookSignature(webhookVenueSecret, stamp, body), "Content-Type": "application/json"},
			Body:    venueoracle.B64(string(body))})
	}
	stored := func(refundID string) string {
		return row(`SELECT coalesce(amount::text, '<none>') FROM refunds WHERE stripe_refund_id = '` + refundID + `'`)
	}
	response := deliver("webhook past int32", "re_hook_wide", "4294967296")
	expect("webhook past int32: answered", fmt.Sprint(response.Status), "200")
	expect("webhook past int32: stored", stored("re_hook_wide"), "4294967296")
	expect("webhook past int32: served by GET /billing/refunds/{id}", servedAmount("re_hook_wide"), "4294967296")
	response = deliver("webhook update past int32", "re_hook_wide", "3000000005")
	expect("webhook update past int32: answered", fmt.Sprint(response.Status), "200")
	expect("webhook update past int32: the amount is updated", stored("re_hook_wide"), "3000000005")
	response = deliver("webhook at the int32 bound", "re_hook_bound", "2147483647")
	expect("webhook at the int32 bound: answered", fmt.Sprint(response.Status), "200")
	expect("webhook at the int32 bound: stored", stored("re_hook_bound"), "2147483647")
	response = deliver("webhook past int64", "re_hook_over", "9223372036854775808")
	expect("webhook past int64: answered", fmt.Sprint(response.Status), "200")
	expect("webhook past int64: nothing stored", row(`SELECT count(*)::text FROM refunds WHERE stripe_refund_id = 're_hook_over'`), "0")

	t.Log("\n" + receipt)
	venueoracle.WriteGoOnlyProof(t, "Go stores and serves refund amounts past int32 from the refund route and the refund webhook, and still refuses a webhook amount past int64 (CHAOS-14852)")
}
