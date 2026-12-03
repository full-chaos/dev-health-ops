package billing

import (
	"context"
	"errors"
	"math/big"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stripe/stripe-go/v86"

	"github.com/full-chaos/dev-health-ops/internal/api/pyjson"
	"github.com/full-chaos/dev-health-ops/internal/pythonparity"
)

// The invoice.* branch of the Stripe webhook. The Python handler cannot run
// (CHAOS-6526: its duplicate-event check raises, its dedupe row would break
// subscription_events' NOT NULL columns, it reads the org only from the
// invoice's own metadata, which Stripe leaves empty on subscription
// invoices, and it parses the Stripe subscription id as a UUID). This port
// processes the event as Stripe sends it today, a named divergence:
//
//   - The invoice row is upserted on its unique Stripe id and its line items
//     are replaced, in one transaction, so a redelivered event writes the
//     same state again instead of a second one. Events for one invoice are
//     applied one at a time (a transaction advisory lock on its Stripe id),
//     so two first deliveries cannot both write. Notification intents are
//     keyed by the Stripe event id, so a redelivery reuses its intent; an
//     intent that cannot be written answers 500 so Stripe retries.
//   - Status moves forward only (draft, open, payment_failed, then paid,
//     void or uncollectible; paid and void are final, uncollectible may
//     still be paid): an event that would move it back changes nothing, so
//     an older or retried "open" never hides a failed payment.
//   - An invoice with more lines than the event carries (lines.has_more)
//     has its full line list read from Stripe; a failed read answers 500 so
//     Stripe retries, never a partial list.
//   - An amount the bigint columns cannot hold (past int64) is refused
//     with an error log, never stored as another number.
//   - The org is the first of: the invoice's metadata.org_id, the
//     subscription's metadata.org_id (parent.subscription_details), the local
//     subscription row for the Stripe subscription id, the license whose
//     customer_id is the Stripe customer. None found: logged, nothing
//     written, 200.

// invoiceStatusRank orders invoice statuses: a later rank is never replaced
// by an earlier one.
func invoiceStatusRank(status string) int {
	switch status {
	case "paid", "void", "uncollectible":
		return 3
	case "payment_failed":
		return 2
	case "open":
		return 1
	}
	return 0
}

// invoiceStatusFollows reports whether status may replace stored: never a
// lower rank; among the terminal ones only uncollectible may still become
// paid (Stripe lets an uncollectible invoice be paid later), and paid and
// void are final.
func invoiceStatusFollows(stored, status string) bool {
	switch {
	case invoiceStatusRank(status) < invoiceStatusRank(stored):
		return false
	case invoiceStatusRank(stored) < 3 || stored == status:
		return true
	}
	return stored == "uncollectible" && status == "paid"
}

// invoiceLineEvents are the event types that carry the invoice's current
// lines.
var invoiceLineEvents = map[string]bool{
	"invoice.created": true, "invoice.updated": true, "invoice.finalized": true,
	"invoice.paid": true, "invoice.payment_failed": true, "invoice.voided": true,
	"invoice.marked_uncollectible": true,
}

// invoiceString is a string-valued field of an object ("" when absent or not
// a string).
func invoiceString(value pyjson.Value, name string) string {
	text, _ := attr(value, name, nil).(string)
	return text
}

// stripeRef is an expandable Stripe reference: the string itself, or an
// expanded object's id.
func stripeRef(value pyjson.Value) string {
	if text, isText := value.(string); isText {
		return text
	}
	return invoiceString(value, "id")
}

// intField is an integer field (fallback when absent, null or not an
// integer). invoiceAmountsFit has refused any amount outside int64, the
// bigint column type, before a value reaches here.
func intField(value pyjson.Value, name string, fallback int64) int64 {
	number, isInt := attr(value, name, nil).(pyjson.Int)
	if !isInt || !number.IsInt64() {
		return fallback
	}
	return number.Int64()
}

func fitsInt4(number pyjson.Int) bool {
	return number.IsInt64() && number.Int64() <= 1<<31-1 && number.Int64() >= -1<<31
}

// invoiceAmountsFit reports the first invoice or line amount a bigint
// column cannot hold ("" when all fit).
func invoiceAmountsFit(invoice pyjson.Value, lines []pyjson.Value) string {
	for _, name := range []string{"amount_due", "amount_paid", "amount_remaining", "attempt_count"} {
		if number, isInt := attr(invoice, name, nil).(pyjson.Int); isInt && !number.IsInt64() {
			return name
		}
	}
	for _, line := range lines {
		for _, name := range []string{"amount", "quantity"} {
			if number, isInt := attr(line, name, nil).(pyjson.Int); isInt && !number.IsInt64() {
				return "lines." + name
			}
		}
	}
	return ""
}

// invoiceLines is the invoice's line list: the event's own, or, when the
// event says there are more (has_more), every line read from Stripe.
// isList is false when the event carries no line list.
func (h handlers) invoiceLines(ctx context.Context, invoice pyjson.Value, stripeInvoiceID string) (lines []pyjson.Value, isList bool, err error) {
	list := attr(invoice, "lines", nil)
	lines, isList = attr(list, "data", nil).([]pyjson.Value)
	if more, _ := attr(list, "has_more", nil).(bool); !isList || !more {
		return lines, isList, nil
	}
	client, err := h.stripe.Client()
	if err != nil {
		return nil, false, err
	}
	lines = nil
	for item, err := range client.V1Invoices.ListLines(ctx, &stripe.InvoiceListLinesParams{Invoice: stripe.String(stripeInvoiceID)}).All(ctx) {
		if err != nil {
			return nil, false, err
		}
		line := pyjson.NewObject()
		line.Set("id", item.ID)
		if item.Description != "" {
			line.Set("description", item.Description)
		}
		line.Set("amount", pyjson.Int{Int: big.NewInt(item.Amount)})
		// The SDK reads a null quantity as 0; the event's null reads as 1.
		if item.Quantity != 0 {
			line.Set("quantity", pyjson.Int{Int: big.NewInt(item.Quantity)})
		}
		if item.Pricing != nil && item.Pricing.PriceDetails != nil && item.Pricing.PriceDetails.Price != nil {
			details := pyjson.NewObject()
			details.Set("price", item.Pricing.PriceDetails.Price.ID)
			pricing := pyjson.NewObject()
			pricing.Set("price_details", details)
			line.Set("pricing", pricing)
		}
		if item.Period != nil {
			period := pyjson.NewObject()
			period.Set("start", pyjson.Int{Int: big.NewInt(item.Period.Start)})
			period.Set("end", pyjson.Int{Int: big.NewInt(item.Period.End)})
			line.Set("period", period)
		}
		lines = append(lines, line)
	}
	return lines, true, nil
}

// unixField is a Unix-seconds field as a UTC time (nil when absent or not a
// valid timestamp).
func unixField(value pyjson.Value, name string) *time.Time {
	number, isInt := attr(value, name, nil).(pyjson.Int)
	if !isInt || !number.IsInt64() {
		return nil
	}
	at, err := unixUTC(number.Int64(), 0)
	if err != nil {
		return nil
	}
	return &at
}

// invoiceEvent is the invoice branch. An error is infrastructure (the
// database): the route answers 500 so Stripe retries. Everything the
// payload decides is logged and answered 200.
func (h handlers) invoiceEvent(ctx context.Context, eventType string, eventID pyjson.Value, created int64, invoice pyjson.Value) error {
	stripeInvoiceID := invoiceString(invoice, "id")
	if stripeInvoiceID == "" {
		h.logger.WarnContext(ctx, "Skipping invoice webhook event without an invoice id", "type", eventType)
		return nil
	}
	subscriptionDetails := attr(attr(invoice, "parent", nil), "subscription_details", nil)
	stripeSubscriptionID := stripeRef(attr(subscriptionDetails, "subscription", nil))
	if stripeSubscriptionID == "" {
		stripeSubscriptionID = stripeRef(attr(invoice, "subscription", nil))
	}
	customer := stripeRef(attr(invoice, "customer", nil))
	metadata := ensureDict(attr(invoice, "metadata", nil))
	var lines []pyjson.Value
	hasLines := false
	if invoiceLineEvents[eventType] {
		var err error
		if lines, hasLines, err = h.invoiceLines(ctx, invoice, stripeInvoiceID); err != nil {
			h.logger.ErrorContext(ctx, "Invoice webhook event: reading the invoice lines from Stripe failed", "type", eventType,
				"invoice", stripeInvoiceID, "error", pyStripeError(err))
			return err
		}
	}
	if field := invoiceAmountsFit(invoice, lines); field != "" {
		h.logger.ErrorContext(ctx, "Refusing invoice webhook event: an amount exceeds the stored integer range", "type", eventType,
			"invoice", stripeInvoiceID, "field", field)
		return nil
	}
	now := h.nowUTC()
	var org uuid.UUID
	resolved, applied := false, false
	// The email intent this event asks for: written with the invoice state,
	// handed to the outbox after the commit.
	var handoff *billingIntent
	err := h.inTxFunc(ctx, func(tx pgx.Tx) error {
		// The stored subscription is the link whatever names the org.
		var localSubscription *uuid.UUID
		if stripeSubscriptionID != "" {
			var id uuid.UUID
			switch err := tx.QueryRow(ctx, `SELECT id FROM subscriptions WHERE stripe_subscription_id = $1`, stripeSubscriptionID).Scan(&id); {
			case err == nil:
				localSubscription = &id
			case !errors.Is(err, pgx.ErrNoRows):
				return err
			}
		}
		candidates := []pyjson.Value{}
		if value, present := metadata.Get("org_id"); present {
			candidates = append(candidates, value)
		}
		if value, present := ensureDict(attr(subscriptionDetails, "metadata", nil)).Get("org_id"); present {
			candidates = append(candidates, value)
		}
		for _, candidate := range candidates {
			text, isText := candidate.(string)
			if !isText {
				continue
			}
			parsed, err := pythonparity.ParseUUID(text)
			if err != nil {
				continue
			}
			var exists bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM organizations WHERE id = $1)`, parsed).Scan(&exists); err != nil {
				return err
			}
			if exists {
				org, resolved = parsed, true
				break
			}
		}
		if !resolved {
			owner, _, err := stripeOwnerOrg(ctx, tx, stripeSubscriptionID, customer)
			if err != nil {
				return err
			}
			if owner != nil {
				org, resolved = *owner, true
			}
		}
		if !resolved {
			return nil
		}
		var err error
		applied, err = h.upsertInvoice(ctx, tx, eventType, created, invoice, lines, hasLines, stripeInvoiceID, org, localSubscription, customer, metadata, now)
		if err != nil {
			return err
		}
		intent, wanted, err := invoiceIntent(eventType, eventID, invoice, org)
		if err != nil || !wanted {
			return err
		}
		if applied {
			if err := h.insertBillingIntent(ctx, tx, &intent); err != nil {
				return err
			}
			handoff = &intent
			return nil
		}
		// Not applied (older than the stored state): an intent this event
		// already wrote on an earlier delivery is handed off again, so a
		// failed handoff is never lost; an event never applied writes none.
		switch err := tx.QueryRow(ctx, `SELECT id FROM billing_notifications WHERE idempotency_key = $1`, intent.key).Scan(&intent.id); {
		case err == nil:
			handoff = &intent
		case !errors.Is(err, pgx.ErrNoRows):
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}
	if !resolved {
		h.logger.WarnContext(ctx, "Skipping invoice webhook event: no org for the invoice", "type", eventType,
			"invoice", stripeInvoiceID, "customer", customer)
		return nil
	}
	if applied {
		h.logger.InfoContext(ctx, "Invoice webhook event applied", "type", eventType, "invoice", stripeInvoiceID, "org_id", org.String())
	}
	if handoff == nil {
		return nil
	}
	if err := h.publishBillingIntent(ctx, *handoff); err != nil {
		h.logger.ErrorContext(ctx, "Failed to hand off invoice email; answering 500 so Stripe retries", "type", handoff.kind,
			"org_id", org.String(), "error", err.Error())
		return err
	}
	return nil
}

// upsertInvoice writes the invoice row (status forward only) and, for the
// events that carry them, its line items; applied is false for an event
// older than the stored status, which writes nothing.
func (h handlers) upsertInvoice(ctx context.Context, tx pgx.Tx, eventType string, created int64, invoice pyjson.Value, lines []pyjson.Value, hasLines bool, stripeInvoiceID string,
	org uuid.UUID, subscription *uuid.UUID, customer string, metadata *pyjson.Object, now time.Time) (applied bool, err error) {
	var invoiceID uuid.UUID
	var storedStatus string
	var storedPaidAt, storedVoidedAt *time.Time
	var storedCreated *int64
	found := true
	// One event per invoice at a time: FOR UPDATE cannot lock a row that
	// is not there yet, so two first deliveries would both see none and the
	// older could overwrite the newer.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('stripe_invoice:' || $1, 0))`, stripeInvoiceID); err != nil {
		return false, err
	}
	switch err := tx.QueryRow(ctx, `SELECT id, status, paid_at, voided_at, last_event_created FROM invoices WHERE stripe_invoice_id = $1 FOR UPDATE`,
		stripeInvoiceID).Scan(&invoiceID, &storedStatus, &storedPaidAt, &storedVoidedAt, &storedCreated); {
	case errors.Is(err, pgx.ErrNoRows):
		found = false
	case err != nil:
		return false, err
	}
	status := invoiceString(invoice, "status")
	if status == "" {
		status = "draft"
	}
	switch eventType {
	case "invoice.paid":
		status = "paid"
	case "invoice.voided":
		status = "void"
	case "invoice.marked_uncollectible":
		status = "uncollectible"
	case "invoice.payment_failed":
		if invoiceStatusRank(status) < 2 {
			status = "payment_failed"
		}
	}
	// Event time first: an event created before the newest one applied
	// changes nothing (one second apart or less: delivery order).
	if found && created != 0 && storedCreated != nil && created < *storedCreated {
		h.logger.InfoContext(ctx, "Invoice webhook event older than the newest applied event; not applied",
			"type", eventType, "invoice", stripeInvoiceID, "event_created", created, "applied_created", *storedCreated)
		return false, nil
	}
	if found && !invoiceStatusFollows(storedStatus, status) {
		h.logger.InfoContext(ctx, "Invoice webhook event older than the stored status; not applied",
			"type", eventType, "invoice", stripeInvoiceID, "stored", storedStatus, "event_status", status)
		return false, nil
	}
	transitions := attr(invoice, "status_transitions", nil)
	paidAt, voidedAt := unixField(transitions, "paid_at"), unixField(transitions, "voided_at")
	amountRemaining := intField(invoice, "amount_remaining", 0)
	switch status {
	case "paid":
		amountRemaining = 0
		if paidAt == nil {
			paidAt = storedPaidAt
		}
		if paidAt == nil {
			paidAt = &now
		}
	case "void":
		if voidedAt == nil {
			voidedAt = storedVoidedAt
		}
		if voidedAt == nil {
			voidedAt = &now
		}
	}
	currency := pythonparity.Lower(invoiceString(invoice, "currency"))
	if currency == "" {
		currency = "usd"
	}
	metadataText, err := pyjson.Dumps(metadata)
	if err != nil {
		return false, err
	}
	var hosted, pdf, paymentIntent *string
	if text := invoiceString(invoice, "hosted_invoice_url"); text != "" {
		hosted = &text
	}
	if text := invoiceString(invoice, "invoice_pdf"); text != "" {
		pdf = &text
	}
	if text := stripeRef(attr(invoice, "payment_intent", nil)); text != "" {
		paymentIntent = &text
	}
	if !found {
		invoiceID = uuid.New()
	}
	if _, err := tx.Exec(ctx, `INSERT INTO invoices (id, org_id, subscription_id, stripe_invoice_id, stripe_customer_id, status,
		amount_due, amount_paid, amount_remaining, currency, period_start, period_end, hosted_invoice_url, pdf_url,
		payment_intent_id, finalized_at, paid_at, voided_at, attempt_count, metadata, created_at, updated_at, last_event_created)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20::json, $21, $21, $22)
		ON CONFLICT (stripe_invoice_id) DO UPDATE SET org_id = EXCLUDED.org_id, subscription_id = EXCLUDED.subscription_id,
		stripe_customer_id = EXCLUDED.stripe_customer_id, status = EXCLUDED.status, amount_due = EXCLUDED.amount_due,
		amount_paid = EXCLUDED.amount_paid, amount_remaining = EXCLUDED.amount_remaining, currency = EXCLUDED.currency,
		period_start = EXCLUDED.period_start, period_end = EXCLUDED.period_end,
		hosted_invoice_url = EXCLUDED.hosted_invoice_url, pdf_url = EXCLUDED.pdf_url,
		payment_intent_id = COALESCE(EXCLUDED.payment_intent_id, invoices.payment_intent_id),
		finalized_at = EXCLUDED.finalized_at, paid_at = EXCLUDED.paid_at, voided_at = EXCLUDED.voided_at,
		attempt_count = EXCLUDED.attempt_count, metadata = EXCLUDED.metadata, updated_at = EXCLUDED.updated_at,
		last_event_created = GREATEST(invoices.last_event_created, EXCLUDED.last_event_created)`,
		invoiceID, org, subscription, stripeInvoiceID, customer, status,
		intField(invoice, "amount_due", 0), intField(invoice, "amount_paid", 0), amountRemaining, currency,
		unixField(invoice, "period_start"), unixField(invoice, "period_end"), hosted, pdf, paymentIntent,
		unixField(transitions, "finalized_at"), paidAt, voidedAt, intField(invoice, "attempt_count", 0), metadataText, now, eventCreated(created)); err != nil {
		return false, err
	}
	if !hasLines {
		return true, nil
	}
	if _, err := tx.Exec(ctx, `DELETE FROM invoice_line_items WHERE invoice_id = $1`, invoiceID); err != nil {
		return false, err
	}
	for _, line := range lines {
		var lineID, description, priceID *string
		if text := invoiceString(line, "id"); text != "" {
			lineID = &text
		}
		if text := invoiceString(line, "description"); text != "" {
			description = &text
		}
		price := stripeRef(attr(attr(attr(line, "pricing", nil), "price_details", nil), "price", nil))
		if price == "" {
			price = stripeRef(attr(line, "price", nil))
		}
		if price != "" {
			priceID = &price
		}
		period := attr(line, "period", nil)
		if _, err := tx.Exec(ctx, `INSERT INTO invoice_line_items (id, invoice_id, stripe_line_item_id, description, amount,
			quantity, period_start, period_end, stripe_price_id) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
			uuid.New(), invoiceID, lineID, description, intField(line, "amount", 0), intField(line, "quantity", 1),
			unixField(period, "start"), unixField(period, "end"), priceID); err != nil {
			return false, err
		}
	}
	return true, nil
}

// invoiceIntent is the email intent an invoice event asks for:
// invoice_receipt for invoice.paid and payment_failed for
// invoice.payment_failed, keyed by the event id (wanted is false for any
// other type).
func invoiceIntent(eventType string, eventID pyjson.Value, invoice pyjson.Value, org uuid.UUID) (billingIntent, bool, error) {
	attributes := pyjson.NewObject()
	var notificationType string
	currency := invoiceString(invoice, "currency")
	if currency == "" {
		currency = "usd"
	}
	switch eventType {
	case "invoice.paid":
		notificationType = "invoice_receipt"
		attributes.Set("amount_cents", pyjson.IntOf(intField(invoice, "amount_due", 0)))
		attributes.Set("currency", currency)
		attributes.Set("invoice_url", invoiceString(invoice, "hosted_invoice_url"))
	case "invoice.payment_failed":
		notificationType = "payment_failed"
		attempts := intField(invoice, "attempt_count", 1)
		if attempts == 0 {
			attempts = 1
		}
		attributes.Set("amount_cents", pyjson.IntOf(intField(invoice, "amount_due", 0)))
		attributes.Set("currency", currency)
		attributes.Set("attempt_count", pyjson.IntOf(attempts))
	default:
		return billingIntent{}, false, nil
	}
	eventText, _ := eventID.(string)
	intent, err := newBillingIntent(notificationType, org.String(), eventText, attributes)
	return intent, err == nil, err
}

// eventCreated is the event's created time for last_event_created (NULL
// when the event carries none).
func eventCreated(created int64) *int64 {
	if created == 0 {
		return nil
	}
	return &created
}

// rowQuerier is what the org lookups read through: a pool or a transaction.
type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// stripeOwnerOrg is the org a Stripe object belongs to when its own
// metadata names none: the local subscription row for the Stripe
// subscription id, else the license whose customer_id is the Stripe
// customer (written by the checkout webhook). The subscription row's id
// comes back too, for a link. Nothing found: nil, nil.
func stripeOwnerOrg(ctx context.Context, q rowQuerier, stripeSubscriptionID, customer string) (org, subscription *uuid.UUID, err error) {
	if stripeSubscriptionID != "" {
		var id, owner uuid.UUID
		switch err := q.QueryRow(ctx, `SELECT id, org_id FROM subscriptions WHERE stripe_subscription_id = $1`, stripeSubscriptionID).Scan(&id, &owner); {
		case err == nil:
			return &owner, &id, nil
		case !errors.Is(err, pgx.ErrNoRows):
			return nil, nil, err
		}
	}
	if customer != "" {
		var owner uuid.UUID
		switch err := q.QueryRow(ctx, `SELECT org_id FROM org_licenses WHERE customer_id = $1 ORDER BY org_id LIMIT 1`, customer).Scan(&owner); {
		case err == nil:
			return &owner, nil, nil
		case !errors.Is(err, pgx.ErrNoRows):
			return nil, nil, err
		}
	}
	return nil, nil, nil
}
