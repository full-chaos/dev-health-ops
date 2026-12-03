//go:build integration

package billingvenue

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/venueoracle"
)

// TestInvoiceWebhookAmountsBeyondInt32 sends invoice events through the
// Stripe webhook route and reads each invoice back through
// GET /billing/invoices/{id} (CHAOS-6613):
//   - amounts, quantities and attempt counts past the int32 range (both
//     signs) are stored and served as sent, and the email intent carries
//     them;
//   - values at the int32 bounds are served byte-equal to the stored
//     column text (the same answer as before the columns were widened);
//   - a value past the int64 range is still refused: 200, nothing stored.
//
// The proof is Go-only: the Python plane's invoice handler cannot run (see
// TestInvoiceWebhookAppliesTestModeEvents).
func TestInvoiceWebhookAmountsBeyondInt32(t *testing.T) {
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
		Root:   venueRoot(), Logger: quietLogger(), PythonEnv: pythonEnv,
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
	row := func(query string) string { return venueoracle.TableRows(t, ctx, goURI, query) }
	orgA := seed.orgA.String()
	stamp := time.Now().Unix() + 200

	type line struct{ amount, quantity string }
	type invoice struct {
		eventType, eventID, invoiceID, status string
		due, paid, remaining, attempts        string
		lines                                 []line
	}
	send := func(name string, inv invoice) venueoracle.Response {
		value := loadWebhookFixture(t, "invoice.paid.json")
		value["type"], value["id"] = inv.eventType, inv.eventID
		object := value["data"].(map[string]any)["object"].(map[string]any)
		object["id"], object["status"], object["customer"] = inv.invoiceID, inv.status, "cus_other"
		object["metadata"] = map[string]any{"org_id": orgA}
		object["parent"] = nil
		object["amount_due"], object["amount_paid"] = json.Number(inv.due), json.Number(inv.paid)
		object["amount_remaining"], object["attempt_count"] = json.Number(inv.remaining), json.Number(inv.attempts)
		lines := object["lines"].(map[string]any)
		template := lines["data"].([]any)[0].(map[string]any)
		var data []any
		for index, l := range inv.lines {
			copied := map[string]any{}
			for key, value := range template {
				copied[key] = value
			}
			copied["id"] = fmt.Sprintf("il_%s_%d", inv.invoiceID, index)
			copied["amount"], copied["quantity"] = json.Number(l.amount), json.Number(l.quantity)
			data = append(data, copied)
		}
		lines["data"], lines["has_more"] = data, false
		body, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return venueoracle.Do(t, base, venueoracle.Request{Name: name, Method: "POST", Path: webhookPath,
			Headers: map[string]string{"Stripe-Signature": webhookSignature(webhookVenueSecret, stamp, body), "Content-Type": "application/json"},
			Body:    venueoracle.B64(string(body))})
	}
	receipt := ""
	expect := func(label, got, want string) {
		receipt += fmt.Sprintf("%-70s %s\n", label, venueoracle.Mark(got == want))
		if got != want {
			t.Errorf("%s:\n got  %s\n want %s", label, got, want)
		}
	}
	// served is the invoice as GET /billing/invoices/{id} answers it, its
	// integers as the JSON text the body carries: "due paid remaining
	// attempts | amount quantity, ..." (lines in amount order).
	served := func(stripeInvoiceID string) string {
		id := row(`SELECT id::text FROM invoices WHERE stripe_invoice_id = '` + stripeInvoiceID + `'`)
		if id == "" {
			return "no invoice row"
		}
		response := venueoracle.Do(t, base, venueoracle.Request{Name: "get " + stripeInvoiceID, Method: "GET",
			Path:    "/api/v1/billing/invoices/" + id,
			Headers: map[string]string{"Authorization": "Bearer " + venue.Tokens["ownerA"]}})
		if response.Status != 200 {
			return fmt.Sprintf("status %d: %s", response.Status, response.Body)
		}
		decoder := json.NewDecoder(strings.NewReader(response.Body))
		decoder.UseNumber()
		var body struct {
			AmountDue       json.Number `json:"amount_due"`
			AmountPaid      json.Number `json:"amount_paid"`
			AmountRemaining json.Number `json:"amount_remaining"`
			AttemptCount    json.Number `json:"attempt_count"`
			LineItems       []struct {
				Amount   json.Number `json:"amount"`
				Quantity json.Number `json:"quantity"`
			} `json:"line_items"`
		}
		if err := decoder.Decode(&body); err != nil {
			return "undecodable body: " + response.Body
		}
		var lines []string
		for _, l := range body.LineItems {
			lines = append(lines, string(l.Amount)+" "+string(l.Quantity))
		}
		sortByAmount(lines)
		return fmt.Sprintf("%s %s %s %s | %s", body.AmountDue, body.AmountPaid, body.AmountRemaining, body.AttemptCount, strings.Join(lines, ", "))
	}
	// stored is the same shape read from the columns as text.
	stored := func(stripeInvoiceID string) string {
		head := row(`SELECT amount_due::text || ' ' || amount_paid::text || ' ' || amount_remaining::text || ' ' || attempt_count::text
			FROM invoices WHERE stripe_invoice_id = '` + stripeInvoiceID + `'`)
		if head == "" {
			return "no invoice row"
		}
		lines := strings.Split(row(`SELECT l.amount::text || ' ' || l.quantity::text FROM invoice_line_items l
			JOIN invoices i ON i.id = l.invoice_id WHERE i.stripe_invoice_id = '`+stripeInvoiceID+`'`), " | ")
		sortByAmount(lines)
		return head + " | " + strings.Join(lines, ", ")
	}

	// 1. Past int32, both signs, through invoice.paid (paid: nothing
	// remains) and invoice.payment_failed (open: the remainder and the
	// attempt count stand).
	paid := send("paid past int32", invoice{eventType: "invoice.paid", eventID: "evt_wide_paid", invoiceID: "in_wide_paid", status: "paid",
		due: "3000000001", paid: "3000000001", remaining: "0", attempts: "1",
		lines: []line{{"3000000001", "4294967296"}, {"-3000000001", "1"}}})
	expect("paid past int32: answered", fmt.Sprint(paid.Status), "200")
	want := "3000000001 3000000001 0 1 | -3000000001 1, 3000000001 4294967296"
	expect("paid past int32: stored", stored("in_wide_paid"), want)
	expect("paid past int32: served by GET /billing/invoices/{id}", served("in_wide_paid"), want)
	expect("paid past int32: the receipt intent's amount", row(`SELECT attributes::jsonb->>'amount_cents' FROM billing_notifications
		WHERE idempotency_key = 'billing:invoice_receipt:`+orgA+`:evt_wide_paid'`), "3000000001")

	failed := send("payment_failed past int32", invoice{eventType: "invoice.payment_failed", eventID: "evt_wide_failed", invoiceID: "in_wide_failed", status: "open",
		due: "5000000000", paid: "0", remaining: "5000000000", attempts: "2147483648",
		lines: []line{{"5000000000", "1"}}})
	expect("payment_failed past int32: answered", fmt.Sprint(failed.Status), "200")
	want = "5000000000 0 5000000000 2147483648 | 5000000000 1"
	expect("payment_failed past int32: stored", stored("in_wide_failed"), want)
	expect("payment_failed past int32: served by GET /billing/invoices/{id}", served("in_wide_failed"), want)
	expect("payment_failed past int32: the intent's amount and attempts", row(`SELECT (attributes::jsonb->>'amount_cents') || ' ' || (attributes::jsonb->>'attempt_count')
		FROM billing_notifications WHERE idempotency_key = 'billing:payment_failed:`+orgA+`:evt_wide_failed'`), "5000000000 2147483648")

	// 2. At the int32 bounds: stored and served byte-equal, the answer
	// the int4 columns gave.
	bounds := send("at the int32 bounds", invoice{eventType: "invoice.finalized", eventID: "evt_bounds", invoiceID: "in_bounds", status: "open",
		due: "2147483647", paid: "0", remaining: "2147483647", attempts: "0",
		lines: []line{{"2147483647", "2147483647"}, {"-2147483648", "1"}, {"0", "1"}}})
	expect("int32 bounds: answered", fmt.Sprint(bounds.Status), "200")
	want = "2147483647 0 2147483647 0 | -2147483648 1, 0 1, 2147483647 2147483647"
	expect("int32 bounds: stored", stored("in_bounds"), want)
	expect("int32 bounds: served byte-equal to the stored text", served("in_bounds"), want)

	// 3. Past int64: refused, nothing stored, 200 (no retry can fix it).
	for _, c := range []struct {
		name, invoiceID, due string
		lines                []line
	}{
		{"amount_due past int64", "in_over_due", "9223372036854775808", []line{{"1", "1"}}},
		{"line amount below int64", "in_over_line", "1", []line{{"-9223372036854775809", "1"}}},
	} {
		response := send(c.name, invoice{eventType: "invoice.finalized", eventID: "evt_" + c.invoiceID, invoiceID: c.invoiceID, status: "open",
			due: c.due, paid: "0", remaining: "0", attempts: "0", lines: c.lines})
		expect(c.name+": answered", fmt.Sprint(response.Status), "200")
		expect(c.name+": nothing stored", row(`SELECT count(*)::text FROM invoices WHERE stripe_invoice_id = '`+c.invoiceID+`'`), "0")
	}

	t.Log("\n" + receipt)
	venueoracle.WriteGoOnlyProof(t, "Go stores and serves invoice amounts, quantities and attempt counts past int32 as sent, serves values at the int32 bounds as stored, and still refuses a value past int64 (CHAOS-6613)")
}

// sortByAmount orders "amount quantity" texts by their integer amount.
func sortByAmount(lines []string) {
	amount := func(text string) int64 {
		head, _, _ := strings.Cut(text, " ")
		value, _ := strconv.ParseInt(head, 10, 64)
		return value
	}
	sort.Slice(lines, func(i, j int) bool { return amount(lines[i]) < amount(lines[j]) })
}
