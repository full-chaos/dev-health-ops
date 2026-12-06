package remaining

import (
	"context"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobcontract"
	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
)

func TestBudgetEnforcesFamilyClickHouseCeiling(t *testing.T) {
	inventory, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	budget, err := NewBudget(inventory)
	if err != nil {
		t.Fatal(err)
	}
	organizationID := "00000000-0000-4000-8000-000000000109"
	request := jobruntime.BudgetRequest{
		Kind:             jobcontract.KindRemainingComplexity,
		OrganizationID:   &organizationID,
		ConcurrencyScope: "organization",
		ConcurrencyLimit: 2,
	}
	first, err := budget.Acquire(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Release()
	second, err := budget.Acquire(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Release()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if lease, err := budget.Acquire(ctx, request); err == nil || lease != nil {
		t.Fatalf("third complexity lease bypassed ClickHouse budget: %#v %v", lease, err)
	}
}

func TestBudgetRejectsDescriptorInventoryDrift(t *testing.T) {
	inventory, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	budget, err := NewBudget(inventory)
	if err != nil {
		t.Fatal(err)
	}
	organizationID := "00000000-0000-4000-8000-000000000109"
	request := jobruntime.BudgetRequest{
		Kind:             jobcontract.KindRemainingDORA,
		OrganizationID:   &organizationID,
		ConcurrencyScope: "organization",
		ConcurrencyLimit: 3,
	}
	if lease, err := budget.Acquire(t.Context(), request); err == nil || lease != nil {
		t.Fatalf("drifted descriptor accepted: %#v %v", lease, err)
	}
}

func workItemAttributionRequest(organizationID string, onContended func()) jobruntime.BudgetRequest {
	return jobruntime.BudgetRequest{
		Kind:             jobcontract.KindRemainingWorkItemAttribution,
		OrganizationID:   &organizationID,
		ConcurrencyScope: "organization",
		ConcurrencyLimit: 1,
		OnContended:      onContended,
	}
}

// A slot blocked on a full semaphore is waiting on a live holder, not stuck:
// the budget must say so before it blocks, or execution liveness reads the
// wait as a slot stuck before its handler.
func TestBudgetReportsContentionOnceBeforeBlocking(t *testing.T) {
	cases := []struct {
		name          string
		holderOrg     string
		waiterOrg     string
		wantContended int
	}{
		{name: "organization semaphore full", holderOrg: "00000000-0000-4000-8000-000000000201", waiterOrg: "00000000-0000-4000-8000-000000000201", wantContended: 1},
		{name: "family write semaphore full", holderOrg: "00000000-0000-4000-8000-000000000202", waiterOrg: "00000000-0000-4000-8000-000000000203", wantContended: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inventory, err := Load()
			if err != nil {
				t.Fatal(err)
			}
			budget, err := NewBudget(inventory)
			if err != nil {
				t.Fatal(err)
			}
			holder, err := budget.Acquire(t.Context(), workItemAttributionRequest(tc.holderOrg, nil))
			if err != nil {
				t.Fatal(err)
			}
			defer holder.Release()

			var contended int
			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			lease, err := budget.Acquire(ctx, workItemAttributionRequest(tc.waiterOrg, func() { contended++ }))
			if err == nil || lease != nil {
				t.Fatalf("waiter acquired past a full semaphore: %#v %v", lease, err)
			}
			if contended != tc.wantContended {
				t.Fatalf("OnContended calls = %d, want %d", contended, tc.wantContended)
			}
		})
	}
}

func TestBudgetUncontendedAcquireReportsNoContention(t *testing.T) {
	inventory, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	budget, err := NewBudget(inventory)
	if err != nil {
		t.Fatal(err)
	}
	var contended int
	lease, err := budget.Acquire(t.Context(), workItemAttributionRequest("00000000-0000-4000-8000-000000000204", func() { contended++ }))
	if err != nil {
		t.Fatal(err)
	}
	lease.Release()
	if contended != 0 {
		t.Fatalf("OnContended calls = %d on free semaphores, want 0", contended)
	}
}
