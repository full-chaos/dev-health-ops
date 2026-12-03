//go:build integration

package billingvenue

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/full-chaos/dev-health-ops/internal/platform/config"
	"github.com/full-chaos/dev-health-ops/internal/platform/secrets"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/venueoracle"
)

// sortedJoin is the rows' text in idempotency-key order (the keys hold
// per-run org ids).
func sortedJoin(rows ...string) string {
	sort.Slice(rows, func(i, j int) bool { return strings.Fields(rows[i])[1] < strings.Fields(rows[j])[1] })
	return strings.Join(rows, " | ")
}

// invoiceWebhookSubscription is the Stripe subscription id of the real
// test-mode invoice fixture; the test seeds a local subscription with it.
const invoiceWebhookSubscription = "sub_1UJ8n0EIXptJX86ewrDPuKoH"

// TestInvoiceWebhookAppliesTestModeEvents is the invoice branch of the
// Stripe webhook against real test-mode invoice event bodies (CHAOS-6526):
// the Go plane records each invoice once, moves its status forward only,
// resolves the org the way the event allows, and queues one notification
// per paid or failed event. The Python plane's invoice handler cannot run
// (its duplicate-event check raises): the test records its answers and that
// it wrote no invoice, the named divergence, so the proof is Go-only.
func TestInvoiceWebhookAppliesTestModeEvents(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	golden := venueoracle.OpenGolden(t, webhookGoldenSpec(t.Name(), goldenDigest(t.Name())))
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
		Golden: golden,
		Root:   venueRoot(), Logger: quietLogger(), PythonEnv: pythonEnv,
		Seed: func(t *testing.T, ctx context.Context, admin *pgxpool.Pool, _ *venueoracle.Venue) map[string]map[string]any {
			seed = billingSeed(t, ctx, admin)
			if _, err := admin.Exec(ctx, `INSERT INTO subscriptions (id, org_id, billing_plan_id, billing_price_id, stripe_subscription_id,
				stripe_customer_id, status, current_period_start, current_period_end, created_at, updated_at)
				VALUES ('11111111-0000-4000-8000-0000000000aa', $1, $2, $3, $4, 'cus_VJmL8AsRlG1mDG', 'active', now(), now(), now(), now())`,
				seed.orgB, seed.planTeam, seed.priceTeamM, invoiceWebhookSubscription); err != nil {
				t.Fatal(err)
			}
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
	// Prime the golden's lifecycle (recordedAt needs at least one Python call
	// first) so the webhook signatures below are stamped from the recorded
	// clock, not the instant a later frozen replay happens to run at.
	golden.Python(t, venue, []venueoracle.Request{})
	goNow := recordedAt(t, golden, time.Now().UTC())
	base := startBillingVenueAPI(t, ctx, cfg, venue, goStripe.URL, func() time.Time { return goNow })

	stamp := goNow.Unix() + 200
	orgA, orgB, orgD := seed.orgA.String(), seed.orgB.String(), seed.orgD.String()
	var requests []venueoracle.Request
	send := func(name, eventID, eventType string, edit func(object map[string]any)) {
		value := loadWebhookFixture(t, "invoice.paid.json")
		value["type"], value["id"] = eventType, eventID
		object := value["data"].(map[string]any)["object"].(map[string]any)
		edit(object)
		body, _ := json.Marshal(value)
		requests = append(requests, venueoracle.Request{Name: name, Method: "POST", Path: webhookPath,
			Headers: map[string]string{"Stripe-Signature": webhookSignature(webhookVenueSecret, stamp, body), "Content-Type": "application/json"},
			Body:    venueoracle.B64(string(body))})
	}
	invoice := func(id, status string, paidAt any, parentSub any, metadata any, customer string) func(map[string]any) {
		return func(object map[string]any) {
			object["id"], object["status"], object["customer"] = id, status, customer
			object["metadata"] = metadata
			object["status_transitions"].(map[string]any)["paid_at"] = paidAt
			object["parent"] = parentSub
		}
	}
	subParent := func(metadata map[string]any) map[string]any {
		return map[string]any{"type": "subscription_details", "quote_details": nil,
			"subscription_details": map[string]any{"subscription": invoiceWebhookSubscription, "metadata": metadata}}
	}
	unknownParent := map[string]any{"type": "subscription_details", "quote_details": nil,
		"subscription_details": map[string]any{"subscription": "sub_unknown", "metadata": map[string]any{}}}
	customer := "cus_VJmL8AsRlG1mDG"

	// A subscription invoice whose org comes from the local subscription:
	// created, finalized, paid, the paid event redelivered, then an older
	// update that must not move it back.
	send("sub: created", "evt_in_sub_created", "invoice.created", invoice("in_sub", "draft", nil, subParent(map[string]any{}), map[string]any{}, customer))
	send("sub: finalized", "evt_in_sub_finalized", "invoice.finalized", invoice("in_sub", "open", nil, subParent(map[string]any{}), map[string]any{}, customer))
	send("sub: paid", "evt_in_sub_paid", "invoice.paid", invoice("in_sub", "paid", 1790241482, subParent(map[string]any{}), map[string]any{}, customer))
	send("sub: paid redelivered", "evt_in_sub_paid", "invoice.paid", invoice("in_sub", "paid", 1790241482, subParent(map[string]any{}), map[string]any{}, customer))
	send("sub: older update after paid", "evt_in_sub_updated", "invoice.updated", invoice("in_sub", "open", nil, subParent(map[string]any{}), map[string]any{}, customer))
	// The org from each other source.
	send("metadata org: payment failed", "evt_in_meta_failed", "invoice.payment_failed", invoice("in_meta", "open", nil, unknownParent, map[string]any{"org_id": orgD}, "cus_other"))
	send("subscription metadata org: voided", "evt_in_submeta_void", "invoice.voided", invoice("in_submeta", "void", nil,
		map[string]any{"type": "subscription_details", "subscription_details": map[string]any{"subscription": "sub_unknown", "metadata": map[string]any{"org_id": orgA}}},
		map[string]any{}, "cus_other"))
	send("customer license org: finalized", "evt_in_cust_final", "invoice.finalized", invoice("in_cust", "open", nil, unknownParent, map[string]any{}, "cus_A"))
	send("unknown metadata org falls through to the customer", "evt_in_fall", "invoice.finalized", invoice("in_fall", "open", nil, unknownParent,
		map[string]any{"org_id": "99999999-0000-4000-8000-000000000001"}, "cus_A"))
	// Uncollectible, then paid later (allowed); void is final.
	send("uncollectible", "evt_in_unc", "invoice.marked_uncollectible", invoice("in_unc", "uncollectible", nil, unknownParent, map[string]any{"org_id": orgB}, "cus_other"))
	send("uncollectible then paid", "evt_in_unc_paid", "invoice.paid", invoice("in_unc", "paid", 1790241600, unknownParent, map[string]any{"org_id": orgB}, "cus_other"))
	send("paid after void", "evt_in_submeta_paid", "invoice.paid", invoice("in_submeta", "paid", 1790241700,
		map[string]any{"type": "subscription_details", "subscription_details": map[string]any{"subscription": "sub_unknown", "metadata": map[string]any{"org_id": orgA}}},
		map[string]any{}, "cus_other"))
	// A draft event arriving after payment_failed does not move it back.
	send("metadata org: older open update after failure", "evt_in_meta_open", "invoice.updated", invoice("in_meta", "open", nil, unknownParent, map[string]any{"org_id": orgD}, "cus_other"))
	send("metadata org: older draft after failure", "evt_in_meta_created", "invoice.created", invoice("in_meta", "draft", nil, unknownParent, map[string]any{"org_id": orgD}, "cus_other"))
	// payment_failed never replaces a terminal status in the payload.
	send("payment failed on an uncollectible payload", "evt_in_pfu", "invoice.payment_failed", invoice("in_pfu", "uncollectible", nil, unknownParent, map[string]any{"org_id": orgD}, "cus_other"))
	// The pre-2025 API shape: the subscription at the top level.
	send("legacy top-level subscription", "evt_in_legacy", "invoice.finalized", func(object map[string]any) {
		invoice("in_legacy", "open", nil, nil, map[string]any{}, "cus_other")(object)
		object["subscription"] = invoiceWebhookSubscription
	})
	// Paid clears what remains; voided is void whatever the payload says.
	send("paid clears amount_remaining", "evt_in_rem", "invoice.paid", func(object map[string]any) {
		invoice("in_rem", "paid", 1790241482, unknownParent, map[string]any{"org_id": orgD}, "cus_other")(object)
		object["amount_remaining"] = 400
	})
	send("voided with an open payload", "evt_in_vopen", "invoice.voided", invoice("in_vopen", "open", nil, unknownParent, map[string]any{"org_id": orgD}, "cus_other"))
	// Amounts beyond int32 (a large JPY invoice, a large line) are stored as
	// sent in the bigint columns (CHAOS-6613), like the one at the limit.
	for _, field := range []string{"amount_due", "amount_paid", "amount_remaining", "attempt_count"} {
		send(field+" beyond int4", "evt_in_large_"+field, "invoice.finalized", func(object map[string]any) {
			invoice("in_large_"+field, "open", nil, unknownParent, map[string]any{"org_id": orgD}, "cus_other")(object)
			object["currency"], object[field] = "jpy", 2147483648
		})
	}
	// A slice, not a map: under the golden pattern (CHAOS-7032) the recorded
	// and replayed requests are matched by POSITION across two separate
	// processes, and Go's map iteration order is randomized per process --
	// range over a map here sent this case's three sub-cases in a different
	// order on record vs. replay, so the golden's request 22 stopped lining
	// up with what a later run actually sent (found: attempt 7 replay).
	for _, item := range []struct {
		field string
		value any
	}{{"amount", 2147483648}, {"quantity", 2147483648}, {"negative amount", -2147483649}} {
		field, value := item.field, item.value
		send("line "+field+" beyond int4", "evt_in_line_"+strings.ReplaceAll(field, " ", "_"), "invoice.finalized", func(object map[string]any) {
			invoice("in_line_"+strings.ReplaceAll(field, " ", "_"), "open", nil, unknownParent, map[string]any{"org_id": orgD}, "cus_other")(object)
			object["lines"].(map[string]any)["data"].([]any)[0].(map[string]any)[strings.TrimPrefix(field, "negative ")] = value
		})
	}
	send("amount at the int4 limit", "evt_in_int4", "invoice.finalized", func(object map[string]any) {
		invoice("in_int4", "open", nil, unknownParent, map[string]any{"org_id": orgD}, "cus_other")(object)
		object["amount_due"], object["amount_remaining"] = 2147483647, 2147483647
		object["lines"].(map[string]any)["data"].([]any)[0].(map[string]any)["amount"] = -2147483648
	})
	// A payment that failed and then succeeded is paid.
	send("failed, then paid", "evt_in_fp_failed", "invoice.payment_failed", invoice("in_fp", "open", nil, unknownParent, map[string]any{"org_id": orgD}, "cus_other"))
	send("failed, then paid: paid", "evt_in_fp_paid", "invoice.paid", invoice("in_fp", "paid", 1790241800, unknownParent, map[string]any{"org_id": orgD}, "cus_other"))
	// An event that carries only the first of five lines: all five are read
	// from Stripe.
	send("lines beyond the event (has_more)", "evt_in_more", "invoice.finalized", func(object map[string]any) {
		invoice("in_more", "open", nil, unknownParent, map[string]any{"org_id": orgD}, "cus_other")(object)
		object["lines"].(map[string]any)["has_more"] = true
		object["lines"].(map[string]any)["total_count"] = 5
	})
	// No org anywhere: nothing written.
	send("no org", "evt_in_none", "invoice.paid", invoice("in_none", "paid", 1790241482, unknownParent, map[string]any{}, "cus_other"))
	send("org not a uuid", "evt_in_bad", "invoice.finalized", invoice("in_bad", "open", nil, unknownParent, map[string]any{"org_id": "org-abc"}, "cus_other"))

	receipt := ""
	for _, request := range requests {
		response := venueoracle.Do(t, base, request)
		receipt += fmt.Sprintf("%-55s go=%d\n", request.Name, response.Status)
		if response.Status != 200 || strings.TrimSpace(response.Body) != `{"status":"ok"}` {
			t.Errorf("%s: go answered %d %s", request.Name, response.Status, response.Body)
		}
	}
	// A line list Stripe refuses to read: 500, so Stripe retries, and no
	// partial row.
	send("lines Stripe refuses to read", "evt_in_more_fail", "invoice.finalized", func(object map[string]any) {
		invoice("in_more_fail", "open", nil, unknownParent, map[string]any{"org_id": orgD}, "cus_other")(object)
		object["lines"].(map[string]any)["has_more"] = true
	})
	refused := requests[len(requests)-1]
	requests = requests[:len(requests)-1]
	if response := venueoracle.Do(t, base, refused); response.Status != 500 {
		t.Errorf("%s: go answered %d %s, want 500", refused.Name, response.Status, response.Body)
	}
	receipt += fmt.Sprintf("%-55s go=500 expected\n", refused.Name)
	goURI := venue.AdminURI(t, venue.GoDB)
	row := func(query string, args ...any) string {
		pool, err := pgxpool.New(ctx, goURI)
		if err != nil {
			t.Fatal(err)
		}
		defer pool.Close()
		rows, err := pool.Query(ctx, query, args...)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			values, err := rows.Values()
			if err != nil {
				t.Fatal(err)
			}
			fields := make([]string, len(values))
			for index, value := range values {
				fields[index] = fmt.Sprint(value)
			}
			out = append(out, strings.Join(fields, " "))
		}
		return strings.Join(out, " | ")
	}
	expect := func(label, got, want string) {
		receipt += fmt.Sprintf("%-55s %s\n", label, venueoracle.Mark(got == want))
		if got != want {
			t.Errorf("%s:\n got  %s\n want %s", label, got, want)
		}
	}
	paidAt := time.Unix(1790241482, 0).UTC()
	expect("in_sub: one row, paid, org from the local subscription", row(`SELECT org_id::text, subscription_id::text, status, amount_due,
		amount_remaining, currency, paid_at = $2, finalized_at IS NOT NULL FROM invoices WHERE stripe_invoice_id = $1`, "in_sub", paidAt),
		fmt.Sprintf("%s 11111111-0000-4000-8000-0000000000aa paid 1000 0 usd true true", orgB))
	expect("in_sub: line items replaced, price from pricing.price_details", row(`SELECT count(*), min(stripe_price_id), min(amount)
		FROM invoice_line_items l JOIN invoices i ON i.id = l.invoice_id WHERE i.stripe_invoice_id = 'in_sub'`),
		"1 price_1UJ8muEIXptJX86eoKRExtq0 1000")
	expect("in_meta: payment_failed, org from metadata, older draft ignored", row(`SELECT org_id::text, status FROM invoices WHERE stripe_invoice_id = 'in_meta'`),
		orgD+" payment_failed")
	expect("in_submeta: void, org from subscription metadata, paid after void ignored", row(`SELECT org_id::text, status, voided_at IS NOT NULL,
		paid_at IS NULL FROM invoices WHERE stripe_invoice_id = 'in_submeta'`), orgA+" void true true")
	expect("in_cust: org from the license customer", row(`SELECT org_id::text, status FROM invoices WHERE stripe_invoice_id = 'in_cust'`), orgA+" open")
	expect("in_fall: unknown metadata org falls through", row(`SELECT org_id::text FROM invoices WHERE stripe_invoice_id = 'in_fall'`), orgA)
	expect("in_unc: uncollectible then paid", row(`SELECT status, amount_remaining FROM invoices WHERE stripe_invoice_id = 'in_unc'`), "paid 0")
	expect("in_pfu: payment_failed keeps an uncollectible payload", row(`SELECT status FROM invoices WHERE stripe_invoice_id = 'in_pfu'`), "uncollectible")
	expect("in_legacy: org and link from a top-level subscription", row(`SELECT org_id::text, subscription_id::text FROM invoices WHERE stripe_invoice_id = 'in_legacy'`),
		orgB+" 11111111-0000-4000-8000-0000000000aa")
	expect("in_rem: paid clears amount_remaining", row(`SELECT status, amount_remaining FROM invoices WHERE stripe_invoice_id = 'in_rem'`), "paid 0")
	expect("in_vopen: voided is void", row(`SELECT status, voided_at IS NOT NULL FROM invoices WHERE stripe_invoice_id = 'in_vopen'`), "void true")
	expect("amounts beyond int32 stored as sent, the limits kept", row(`SELECT string_agg(i.stripe_invoice_id || '=' || concat_ws('/', i.amount_due, i.amount_paid,
		i.amount_remaining, i.attempt_count, l.amount, l.quantity), ',' ORDER BY i.stripe_invoice_id) FROM invoices i LEFT JOIN invoice_line_items l ON l.invoice_id = i.id
		WHERE i.stripe_invoice_id LIKE 'in\_large\_%' OR i.stripe_invoice_id LIKE 'in\_line\_%' OR i.stripe_invoice_id = 'in_int4'`),
		strings.Join([]string{
			"in_int4=2147483647/1000/2147483647/1/-2147483648/1",
			"in_large_amount_due=2147483648/1000/0/1/1000/1",
			"in_large_amount_paid=1000/2147483648/0/1/1000/1",
			"in_large_amount_remaining=1000/1000/2147483648/1/1000/1",
			"in_large_attempt_count=1000/1000/0/2147483648/1000/1",
			"in_line_amount=1000/1000/0/1/2147483648/1",
			"in_line_negative_amount=1000/1000/0/1/-2147483649/1",
			"in_line_quantity=1000/1000/0/1/1000/2147483648",
		}, ","))
	expect("in_fp: failed, then paid", row(`SELECT status FROM invoices WHERE stripe_invoice_id = 'in_fp'`), "paid")
	expect("in_more: every line read from Stripe", row(`SELECT count(*), sum(l.amount)::bigint, sum(l.quantity)::bigint, min(l.stripe_price_id), count(l.period_start)
		FROM invoice_line_items l JOIN invoices i ON i.id = l.invoice_id WHERE i.stripe_invoice_id = 'in_more'`), "5 1500 15 price_more 5")
	expect("in_more_fail: nothing written", row(`SELECT count(*) FROM invoices WHERE stripe_invoice_id = 'in_more_fail'`), "0")
	expect("no org, org not a uuid: nothing written", row(`SELECT count(*) FROM invoices WHERE stripe_invoice_id IN ('in_none', 'in_bad')`), "0")
	expect("notifications: one receipt per paid event, one failure", row(`SELECT notification_type, idempotency_key FROM billing_notifications
		WHERE notification_type IN ('invoice_receipt', 'payment_failed') ORDER BY idempotency_key`),
		sortedJoin(
			"invoice_receipt billing:invoice_receipt:"+orgB+":evt_in_sub_paid",
			"invoice_receipt billing:invoice_receipt:"+orgB+":evt_in_unc_paid",
			"invoice_receipt billing:invoice_receipt:"+orgD+":evt_in_rem",
			"invoice_receipt billing:invoice_receipt:"+orgD+":evt_in_fp_paid",
			"payment_failed billing:payment_failed:"+orgD+":evt_in_fp_failed",
			"payment_failed billing:payment_failed:"+orgD+":evt_in_meta_failed",
			"payment_failed billing:payment_failed:"+orgD+":evt_in_pfu",
		))
	expect("outbox: one handoff per notification", row(`SELECT count(*) FROM worker_job_outbox o JOIN billing_notifications n
		ON n.idempotency_key = o.dedupe_key WHERE n.notification_type IN ('invoice_receipt', 'payment_failed')`), "7")
	expect("receipt attributes", row(`SELECT attributes::text FROM billing_notifications WHERE idempotency_key = $1`,
		"billing:invoice_receipt:"+orgB+":evt_in_sub_paid"), `{"amount_cents": 1000, "currency": "usd", "invoice_url": "https://invoice.stripe.test/venue"}`)

	// The Python plane: the named divergence (its handler 500s and writes no
	// invoice). No response here is compared with a Go answer (nothing above
	// re-sent these requests to Go), so each is declared inspected instead.
	python := golden.Python(t, venue, requests)
	golden.Consumed(t, python...)
	statuses := map[int]int{}
	for _, response := range python {
		statuses[response.Status]++
	}
	pythonRows := golden.InspectRows(t, "invoice_count")
	receipt += fmt.Sprintf("python plane (named divergence): answers %v, invoice rows %s\n", statuses, pythonRows)
	if pythonRows != "0" {
		t.Errorf("the Python plane wrote invoices (%s): the named divergence no longer holds; compare the planes instead", pythonRows)
	}
	t.Log("\n" + receipt)
	// No Go answer is compared against a Python one here (see the comment
	// above): nothing in this test calls venueoracle.Diff.
	golden.SkipDiff(t)
	venueoracle.WriteGoOnlyProof(t, "Go applies test-mode invoice events (rows, status order, org resolution, notifications); the Python handler 500s and writes nothing (CHAOS-6526)")
	golden.Finish(t)
}
