//go:build integration

package joboutbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobcontract"
	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	riverstore "github.com/full-chaos/dev-health-ops/internal/storage/river"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgschema"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river/rivertype"
)

// This file stands up its own container and its own schema rather than
// extending the relay integration harness. That harness has no daily-metrics
// or work-graph tables and carries a role/grant setup that would have to be
// widened for every test in it, not just these; widening a shared fixture to
// admit one new reader is how a least-privilege posture quietly stops meaning
// anything.
const (
	strandQueuePassword  = "strand_queue_password"
	strandDomainPassword = "strand_domain_password"
)

type strandFixture struct {
	admin    *pgxpool.Pool
	relay    *Relay
	registry *jobruntime.Registry
	orgID    string
	// nextOutbox hands out distinct outbox ids. Deriving one from the domain
	// id or the dedupe key looks tidy and is wrong: the bounded-pass case
	// seeds five partitions whose keys are all the same length and whose ids
	// differ only in the last digits, so any such scheme collides on the
	// primary key and the test fails for a reason that has nothing to do with
	// the repair.
	nextOutbox int
}

func TestStrandRepairAgainstLivePostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer closeCancel()
		if err := instance.Close(closeCtx); err != nil {
			t.Errorf("terminate PostgreSQL: %v", err)
		}
	}()

	admin := openIntegrationPool(t, ctx, instance.URI)
	defer admin.Close()
	createStrandSchema(t, ctx, admin)
	// CREATE ROLE is cluster-scoped, not database-scoped -- a scratch
	// database does not isolate it (CHAOS-4661). Deriving both role names
	// from this call's own database identity is what makes two successive
	// runs, and two concurrent lanes, collision-free.
	strandDomainRole, err := containers.RoleName("strand_domain_runtime", instance)
	if err != nil {
		t.Fatal(err)
	}
	defer containers.DropRole(admin, strandDomainRole, t.Logf)
	strandQueueRole, err := containers.RoleName("strand_queue_runtime", instance)
	if err != nil {
		t.Fatal(err)
	}
	defer containers.DropRole(admin, strandQueueRole, t.Logf)
	createStrandRoles(t, ctx, admin, strandDomainRole, strandQueueRole)
	if _, err := riverstore.ApplyPinnedMigrations(ctx, admin, riverstore.MigrationOptions{
		Schema:     "river",
		DomainRole: strandDomainRole,
		QueueRole:  strandQueueRole,
	}); err != nil {
		t.Fatal(err)
	}
	// NOTHING is granted by hand. Every privilege the repair needs comes from
	// ApplyPinnedMigrations, which is the authoritative path -- it REVOKEs ALL
	// on the queue role and re-grants an explicit list. Hand-granting here
	// would mask exactly the defect that shipped in the first draft: grants
	// that existed only in the provisioning script and were erased by this
	// migration before the reconciler ever started.

	queue := openIntegrationPool(t, ctx,
		integrationRoleURI(t, instance.URI, strandQueueRole, strandQueuePassword))
	defer queue.Close()
	domain := openIntegrationPool(t, ctx,
		integrationRoleURI(t, instance.URI, strandDomainRole, strandDomainPassword))
	defer domain.Close()

	// The pool split is a security boundary, not an implementation detail, so
	// it is asserted rather than assumed: the queue role must be unable to read
	// execution state even though the repair it powers depends on that state.
	if _, err := queue.Exec(ctx, "SELECT id FROM public.worker_job_runs"); err == nil {
		t.Fatal("the queue-control role can read worker_job_runs; the pool split is not real")
	}
	if _, err := domain.Exec(ctx, "SELECT id FROM public.worker_job_runs"); err != nil {
		t.Fatalf("the domain role cannot read worker_job_runs: %v", err)
	}

	registry, err := jobruntime.Load(filepath.Join("..", "..", "contracts", "jobs", "v1"))
	if err != nil {
		t.Fatal(err)
	}
	repository, err := NewRepository(queue)
	if err != nil {
		t.Fatal(err)
	}
	inserter, err := NewRiverInserter(queue, "river", registry)
	if err != nil {
		t.Fatal(err)
	}
	relay, err := NewRelay(repository, inserter, DefaultRelayConfig())
	if err != nil {
		t.Fatal(err)
	}
	repair, err := NewStrandRepair(queue, domain, "river")
	if err != nil {
		t.Fatal(err)
	}
	// The SIBLING provider-unit repair, constructed here so the disjointness
	// matrix below can drive the real thing rather than a model of its
	// predicate. It runs on the queue-control pool only: unlike StrandRepair
	// it reads no execution state.
	terminalRepair, err := NewTerminalDeliveryRepair(queue, "river")
	if err != nil {
		t.Fatal(err)
	}
	fixture := &strandFixture{
		admin: admin, relay: relay, registry: registry, orgID: integrationUUID(7001),
	}

	t.Run("a stranded partition is rearmed and its dead delivery deleted", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		partitionID := integrationUUID(1)
		runID := integrationUUID(2)
		seedDailyRun(t, ctx, admin, fixture.orgID, runID, "running", "pending", nil)
		seedDailyPartition(t, ctx, admin, partitionID, runID, "running", ptr(now.Add(-time.Hour)))
		outboxID := deliverDailyPartition(t, ctx, fixture, partitionID, now)
		jobID := riverJobFor(t, ctx, admin, outboxID)
		makeJobTerminal(t, ctx, admin, jobID, "completed", now.Add(-2*time.Hour))

		result, err := repair.Step(ctx, now, 10)
		if err != nil {
			t.Fatal(err)
		}
		if result.Rearmed != 1 || result.SkippedJobLive != 0 {
			t.Fatalf("Step() = %+v, want 1 rearmed and 0 skipped", result)
		}
		assertOutboxRearmed(t, ctx, admin, outboxID)
		if riverJobExists(t, ctx, admin, jobID) {
			t.Fatal("the dead River delivery was not deleted; an old job and a new attempt " +
				"can now be runnable together")
		}
	})

	// Adversarial constraint 1: a naive re-enqueue is a silent no-op, because
	// the producer publishes ON CONFLICT (dedupe_key) DO NOTHING and reports an
	// existing delivered row as success. The rearm must therefore reset the
	// ROW, so the ordinary relay mints a genuinely new delivery under the
	// unchanged key.
	t.Run("the rearmed row yields a fresh delivery under the same dedupe key", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		partitionID := integrationUUID(3)
		runID := integrationUUID(4)
		seedDailyRun(t, ctx, admin, fixture.orgID, runID, "running", "pending", nil)
		seedDailyPartition(t, ctx, admin, partitionID, runID, "running", ptr(now.Add(-time.Hour)))
		outboxID := deliverDailyPartition(t, ctx, fixture, partitionID, now)
		firstJob := riverJobFor(t, ctx, admin, outboxID)
		makeJobTerminal(t, ctx, admin, firstJob, "completed", now.Add(-2*time.Hour))

		if _, err := repair.Step(ctx, now, 10); err != nil {
			t.Fatal(err)
		}
		if _, err := relay.Step(ctx, now.Add(time.Second), 10); err != nil {
			t.Fatal(err)
		}
		secondJob := riverJobFor(t, ctx, admin, outboxID)
		if secondJob == firstJob {
			t.Fatalf("the relay reused River job %d; the dedupe key defeated the rearm", firstJob)
		}
		var dedupeCount int
		if err := admin.QueryRow(ctx,
			"SELECT count(*) FROM public.worker_job_outbox WHERE dedupe_key = $1",
			"metrics.daily_partition:"+partitionID).Scan(&dedupeCount); err != nil {
			t.Fatal(err)
		}
		if dedupeCount != 1 {
			t.Fatalf("dedupe key rows = %d, want 1: the rearm must reset the row, not add one",
				dedupeCount)
		}
	})

	// The structural Stale exclusion (CHAOS-4025). A job River may still
	// rescue is non-terminal by definition, so it is refused -- and the
	// refusal is COUNTED, because a skip count climbing while nothing is
	// rearmed is the signature of a rescuer that has stopped running.
	t.Run("a delivery River may still run is skipped and counted", func(t *testing.T) {
		for _, state := range []string{"running", "available", "retryable", "scheduled"} {
			t.Run(state, func(t *testing.T) {
				resetStrandTables(t, ctx, admin)
				now := time.Now().UTC().Truncate(time.Microsecond)
				partitionID := integrationUUID(5)
				runID := integrationUUID(6)
				seedDailyRun(t, ctx, admin, fixture.orgID, runID, "running", "pending", nil)
				seedDailyPartition(t, ctx, admin, partitionID, runID, "running", ptr(now.Add(-time.Hour)))
				outboxID := deliverDailyPartition(t, ctx, fixture, partitionID, now)
				jobID := riverJobFor(t, ctx, admin, outboxID)
				setJobState(t, ctx, admin, jobID, state)

				result, err := repair.Step(ctx, now, 10)
				if err != nil {
					t.Fatal(err)
				}
				if result.Rearmed != 0 || result.SkippedJobLive != 1 ||
					result.SkippedClaimLive != 0 {
					t.Fatalf("Step() = %+v, want 0 rearmed and exactly 1 live-job skip", result)
				}
				assertOutboxStillDelivered(t, ctx, admin, outboxID, jobID)
				if !riverJobExists(t, ctx, admin, jobID) {
					t.Fatalf("a %s job was deleted; River was still going to run it", state)
				}
			})
		}
	})

	// The lease-proxy refusal. A live domain lease stands in for a live
	// idempotency lease, so a row whose owner has just renewed must not be
	// touched.
	t.Run("a live domain lease is refused", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		partitionID := integrationUUID(7)
		runID := integrationUUID(8)
		seedDailyRun(t, ctx, admin, fixture.orgID, runID, "running", "pending", nil)
		seedDailyPartition(t, ctx, admin, partitionID, runID, "running", ptr(now.Add(5*time.Minute)))
		outboxID := deliverDailyPartition(t, ctx, fixture, partitionID, now)
		makeJobTerminal(t, ctx, admin, riverJobFor(t, ctx, admin, outboxID), "completed", now.Add(-2*time.Hour))

		result, err := repair.Step(ctx, now, 10)
		if err != nil {
			t.Fatal(err)
		}
		if result.Rearmed != 0 || result.SkippedJobLive != 0 {
			t.Fatalf("Step() = %+v, want an untouched row", result)
		}
	})

	// The execution-state check, which replaced the lease proxy. These three
	// cases are the whole reason the repair reads worker_job_runs on a second
	// pool: the proxy could not distinguish them, and two of the three end in a
	// manufactured strand if rearmed.
	t.Run("idempotency claim state decides eligibility", func(t *testing.T) {
		for _, testCase := range []struct {
			name        string
			status      string
			leaseOffset time.Duration
			hasLease    bool
			wantRearmed int
			wantLive    int
			wantSettled int
		}{
			{
				// A live claim is the dangerous one. Begin returns
				// ClaimAlreadyComplete, so a rearmed job is ACKed without ever
				// running and the domain row stays unfinished (CHAOS-3998).
				name: "a live claim is refused", status: "running",
				leaseOffset: 5 * time.Minute, hasLease: true, wantLive: 1,
			},
			{
				// A settled claim is equally futile to rearm, and the lease
				// proxy could not see this case at all -- a settled row has no
				// lease to reason about.
				name: "a succeeded claim is refused", status: "succeeded", wantSettled: 1,
			},
			{
				name: "a terminal claim is refused", status: "terminal", wantSettled: 1,
			},
			{
				// An expired claim lease is what the stranded production rows
				// actually look like: Begin takes the row over and the handler
				// runs.
				name: "an expired claim is reclaimed", status: "running",
				leaseOffset: -time.Hour, hasLease: true, wantRearmed: 1,
			},
			{
				name: "a retryable claim is reclaimed", status: "retryable", wantRearmed: 1,
			},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				resetStrandTables(t, ctx, admin)
				now := time.Now().UTC().Truncate(time.Microsecond)
				partitionID := integrationUUID(70)
				runID := integrationUUID(71)
				seedDailyRun(t, ctx, admin, fixture.orgID, runID, "running", "pending", nil)
				seedDailyPartition(t, ctx, admin, partitionID, runID, "running", ptr(now.Add(-time.Hour)))
				outboxID := deliverDailyPartition(t, ctx, fixture, partitionID, now)
				makeJobTerminal(t, ctx, admin, riverJobFor(t, ctx, admin, outboxID), "completed", now.Add(-2*time.Hour))

				var lease *time.Time
				if testCase.hasLease {
					lease = ptr(now.Add(testCase.leaseOffset))
				}
				seedJobRun(t, ctx, admin, "metrics.daily_partition",
					"metrics.daily_partition:"+partitionID, fixture.orgID, partitionID,
					testCase.status, lease)

				result, err := repair.Step(ctx, now, 10)
				if err != nil {
					t.Fatal(err)
				}
				if result.Rearmed != testCase.wantRearmed ||
					result.SkippedClaimLive != testCase.wantLive ||
					result.SkippedClaimSettled != testCase.wantSettled {
					t.Fatalf("Step() = %+v, want %d rearmed / %d live / %d settled", result,
						testCase.wantRearmed, testCase.wantLive, testCase.wantSettled)
				}
			})
		}
	})

	// A candidate with NO claim row at all is safe: the first delivery creates
	// it. This is the control proving the cases above turn on the claim row and
	// not on some other difference in the fixture.
	t.Run("a candidate with no claim row is rearmed", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		partitionID := integrationUUID(72)
		runID := integrationUUID(73)
		seedDailyRun(t, ctx, admin, fixture.orgID, runID, "running", "pending", nil)
		seedDailyPartition(t, ctx, admin, partitionID, runID, "running", ptr(now.Add(-time.Hour)))
		outboxID := deliverDailyPartition(t, ctx, fixture, partitionID, now)
		makeJobTerminal(t, ctx, admin, riverJobFor(t, ctx, admin, outboxID), "completed", now.Add(-2*time.Hour))

		result, err := repair.Step(ctx, now, 10)
		if err != nil {
			t.Fatal(err)
		}
		if result.Rearmed != 1 || result.SkippedClaimLive != 0 || result.SkippedClaimSettled != 0 {
			t.Fatalf("Step() = %+v, want 1 rearmed with no claim refusals", result)
		}
	})

	// Adversarial constraint 4: never re-drive a finalizer while the partition
	// layer still owns the run. ClaimFinalize would refuse it, so the job
	// could only no-op.
	t.Run("a finalizer is refused while a sibling partition is unfinished", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		runID := integrationUUID(10)
		seedDailyRun(t, ctx, admin, fixture.orgID, runID, "running", "running", ptr(now.Add(-time.Hour)))
		seedDailyPartition(t, ctx, admin, integrationUUID(11), runID, "succeeded", nil)
		seedDailyPartition(t, ctx, admin, integrationUUID(12), runID, "running", ptr(now.Add(-time.Hour)))
		outboxID := deliverDailyFinalize(t, ctx, fixture, runID, now)
		makeJobTerminal(t, ctx, admin, riverJobFor(t, ctx, admin, outboxID), "completed", now.Add(-2*time.Hour))

		result, err := repair.Step(ctx, now, 10)
		if err != nil {
			t.Fatal(err)
		}
		if result.Rearmed != 0 {
			t.Fatalf("Step() = %+v, want the finalizer left to the partition layer", result)
		}

		// Once every sibling has succeeded the same row becomes eligible.
		if _, err := admin.Exec(ctx,
			"UPDATE public.daily_metrics_partitions SET status='succeeded', claim_token=NULL, lease_expires_at=NULL WHERE run_id=$1",
			runID); err != nil {
			t.Fatal(err)
		}
		result, err = repair.Step(ctx, now, 10)
		if err != nil {
			t.Fatal(err)
		}
		if result.Rearmed != 1 {
			t.Fatalf("Step() = %+v, want 1 rearmed once all partitions succeeded", result)
		}
	})

	// The finalize branches that production can actually reach. Migration 0057
	// constrains daily_metrics_runs so that a 'running' finalization ALWAYS
	// carries a token and lease, and 'pending'/'failed' never carry either --
	// so the reachable cases are exactly these three. The predicate still
	// mirrors classifyLease's non-NULL requirement defensively, but this suite
	// no longer claims to test a row the schema forbids.
	t.Run("finalize eligibility follows ClaimFinalize", func(t *testing.T) {
		for _, testCase := range []struct {
			name         string
			finalization string
			hasLease     bool
			leaseOffset  time.Duration
			wantRearmed  int
		}{
			{
				name: "running with an expired lease is reclaimed", finalization: "running",
				hasLease: true, leaseOffset: -time.Hour, wantRearmed: 1,
			},
			{
				name: "running with a live lease is refused", finalization: "running",
				hasLease: true, leaseOffset: 10 * time.Minute, wantRearmed: 0,
			},
			{
				// Reachable and previously UNTESTED: deleting the
				// pending/failed branch would have passed the old suite.
				name: "pending is reclaimed", finalization: "pending", wantRearmed: 1,
			},
			{
				name: "failed is reclaimed", finalization: "failed", wantRearmed: 1,
			},
			{
				name: "succeeded is refused", finalization: "succeeded", wantRearmed: 0,
			},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				resetStrandTables(t, ctx, admin)
				now := time.Now().UTC().Truncate(time.Microsecond)
				runID := integrationUUID(80)
				var lease *time.Time
				if testCase.hasLease {
					lease = ptr(now.Add(testCase.leaseOffset))
				}
				seedDailyRun(t, ctx, admin, fixture.orgID, runID, "running", testCase.finalization, lease)
				outboxID := deliverDailyFinalize(t, ctx, fixture, runID, now)
				makeJobTerminal(t, ctx, admin, riverJobFor(t, ctx, admin, outboxID), "completed", now.Add(-2*time.Hour))

				result, err := repair.Step(ctx, now, 10)
				if err != nil {
					t.Fatal(err)
				}
				if result.Rearmed != testCase.wantRearmed {
					t.Fatalf("Step() = %+v, want %d rearmed", result, testCase.wantRearmed)
				}
			})
		}
	})

	// codex review 2026-08-20: the domain joins carried no organization
	// predicate, so a contract-valid envelope naming another tenant's UUID
	// could be rearmed across the tenant boundary.
	t.Run("a domain row belonging to another organization does not match", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		partitionID := integrationUUID(60)
		runID := integrationUUID(61)
		otherOrg := integrationUUID(7002)
		// The domain rows belong to a DIFFERENT organization than the envelope
		// the outbox row carries.
		seedDailyRun(t, ctx, admin, otherOrg, runID, "running", "pending", nil)
		seedDailyPartition(t, ctx, admin, partitionID, runID, "running", ptr(now.Add(-time.Hour)))
		outboxID := deliverDailyPartition(t, ctx, fixture, partitionID, now)
		makeJobTerminal(t, ctx, admin, riverJobFor(t, ctx, admin, outboxID), "completed", now.Add(-2*time.Hour))

		result, err := repair.Step(ctx, now, 10)
		if err != nil {
			t.Fatal(err)
		}
		if result.Rearmed != 0 {
			t.Fatalf("Step() = %+v, want no cross-tenant rearm", result)
		}
		assertOutboxStillDelivered(t, ctx, admin, outboxID, riverJobFor(t, ctx, admin, outboxID))
	})

	t.Run("work graph requests", func(t *testing.T) {
		for _, testCase := range []struct {
			name         string
			state        string
			leaseExpires *time.Time
			wantRearmed  int
		}{
			{"running with an expired lease is rearmed", "running", ptr(time.Now().UTC().Add(-time.Hour)), 1},
			{"pending and never claimed is rearmed", "pending", nil, 1},
			{"a live lease is refused", "running", ptr(time.Now().UTC().Add(10 * time.Minute)), 0},
			// CHAOS-3999 owns the abandonment contract for ambiguous heads,
			// and Claim refuses them anyway, so a rearm could only mint a
			// no-op job.
			{"ambiguous is left to the abandonment contract", "ambiguous", nil, 0},
			{"succeeded is refused", "succeeded", nil, 0},
			{"failed is refused", "failed", nil, 0},
			{"canceled is refused", "canceled", nil, 0},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				resetStrandTables(t, ctx, admin)
				now := time.Now().UTC().Truncate(time.Microsecond)
				requestID := integrationUUID(20)
				seedWorkGraphRequest(t, ctx, admin, fixture.orgID, requestID,
					jobcontract.KindWorkGraphBuild, testCase.state, testCase.leaseExpires)
				outboxID := deliverWorkGraphBuild(t, ctx, fixture, requestID, now)
				makeJobTerminal(t, ctx, admin, riverJobFor(t, ctx, admin, outboxID), "completed", now.Add(-2*time.Hour))

				result, err := repair.Step(ctx, now, 10)
				if err != nil {
					t.Fatal(err)
				}
				if result.Rearmed != testCase.wantRearmed {
					t.Fatalf("Step() = %+v, want %d rearmed", result, testCase.wantRearmed)
				}
			})
		}
	})

	// CHAOS-8782. The last-attempt path of investment.materialize: the handler
	// requeues a request it could not finish (state 'pending', no claim token,
	// no lease -- asserted from the real handler in internal/jobs/workgraph's
	// TestMaterializeCancelledRunIsRetriedNotStranded) and River then DISCARDS
	// the job once its attempts are spent. The sweep must re-arm that request,
	// whichever way the delivery died, or the request is stranded for good.
	t.Run("a requeued materialize request whose job was discarded is rearmed", func(t *testing.T) {
		for _, jobState := range []string{"discarded", "completed", "cancelled"} {
			resetStrandTables(t, ctx, admin)
			now := time.Now().UTC().Truncate(time.Microsecond)
			requestID := integrationUUID(22)
			seedWorkGraphRequest(t, ctx, admin, fixture.orgID, requestID,
				jobcontract.KindInvestmentMaterialize, "pending", nil)
			outboxID := deliverStrandSeed(t, ctx, fixture, now, jobcontract.KindInvestmentMaterialize,
				"investment.materialize:"+requestID, "investment_request", requestID,
				jobcontract.InvestmentMaterializePayload{RequestID: requestID})
			makeJobTerminal(t, ctx, admin, riverJobFor(t, ctx, admin, outboxID), jobState, now.Add(-2*time.Hour))

			result, err := repair.Step(ctx, now, 10)
			if err != nil {
				t.Fatal(err)
			}
			if result.Rearmed != 1 {
				t.Fatalf("job %s: Step() = %+v, want the requeued request rearmed", jobState, result)
			}
		}
		// The terminal state of a spent retry budget (D4926) is 'failed'. It must
		// stay a state NOTHING re-arms, or the budget would bound nothing.
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		requestID := integrationUUID(23)
		seedWorkGraphRequest(t, ctx, admin, fixture.orgID, requestID,
			jobcontract.KindInvestmentMaterialize, "failed", nil)
		outboxID := deliverStrandSeed(t, ctx, fixture, now, jobcontract.KindInvestmentMaterialize,
			"investment.materialize:"+requestID, "investment_request", requestID,
			jobcontract.InvestmentMaterializePayload{RequestID: requestID})
		makeJobTerminal(t, ctx, admin, riverJobFor(t, ctx, admin, outboxID), "discarded", now.Add(-2*time.Hour))
		result, err := repair.Step(ctx, now, 10)
		if err != nil {
			t.Fatal(err)
		}
		if result.Rearmed != 0 {
			t.Fatalf("Step() = %+v, want a failed materialize request left alone", result)
		}
	})

	// A request row is bound by kind as well as id, exactly as
	// PostgresStore.Claim keys it. Matching on id alone would let a strand in
	// one kind rearm the delivery of another.
	t.Run("a request of a different kind does not match", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		requestID := integrationUUID(21)
		seedWorkGraphRequest(t, ctx, admin, fixture.orgID, requestID,
			jobcontract.KindInvestmentMaterialize, "pending", nil)
		outboxID := deliverWorkGraphBuild(t, ctx, fixture, requestID, now)
		makeJobTerminal(t, ctx, admin, riverJobFor(t, ctx, admin, outboxID), "completed", now.Add(-2*time.Hour))

		result, err := repair.Step(ctx, now, 10)
		if err != nil {
			t.Fatal(err)
		}
		if result.Rearmed != 0 {
			t.Fatalf("Step() = %+v, want no match across kinds", result)
		}
	})

	// CHAOS-8421. The three daily/work-graph shapes bind the River job to the
	// domain row as well as the outbox row, so the planner can reach the outbox
	// through River's GIN index on river_job.args and the outbox's unique
	// river_job_id index instead of scanning the outbox once per candidate.
	// These cases pin what that binding must NOT change -- which rows are
	// candidates -- and the one thing it does change.
	t.Run("the survey reaches the outbox through the River job", func(t *testing.T) {
		type strandShapeCase struct {
			name string
			// seed writes an UNFINISHED domain row of this shape and returns
			// its id: the row every case below hangs a delivery on.
			seed       func(t *testing.T, now time.Time) string
			kind       string
			domainType string
			payload    func(id string) any
			// canonicalKey is the key the ordinary publisher writes; otherKey
			// is a key a real producer also writes for the SAME domain row.
			canonicalKey func(id string) string
			otherKey     func(id string) string
			otherKeyName string
		}
		shapes := []strandShapeCase{
			{
				name: "partition",
				seed: func(t *testing.T, now time.Time) string {
					runID, partitionID := integrationUUID(8101), integrationUUID(8102)
					seedDailyRun(t, ctx, admin, fixture.orgID, runID, "running", "pending", nil)
					seedDailyPartition(t, ctx, admin, partitionID, runID, "running", ptr(now.Add(-time.Hour)))
					return partitionID
				},
				kind:       jobcontract.KindDailyMetricsPartition,
				domainType: "daily_metrics_partition",
				payload: func(id string) any {
					return jobcontract.DailyMetricsPartitionPayload{PartitionID: id}
				},
				canonicalKey: func(id string) string { return "metrics.daily_partition:" + id },
				// PublishRedrivePartitionTx (internal/jobs/metrics/daily/publisher.go).
				otherKey:     func(id string) string { return "metrics.daily_partition:redrive:" + id + ":" + integrationUUID(8190) },
				otherKeyName: "a redrive key",
			},
			{
				name: "finalize",
				seed: func(t *testing.T, now time.Time) string {
					runID := integrationUUID(8111)
					seedDailyRun(t, ctx, admin, fixture.orgID, runID, "running", "pending", nil)
					seedDailyPartition(t, ctx, admin, integrationUUID(8112), runID, "succeeded", nil)
					return runID
				},
				kind:       jobcontract.KindDailyMetricsFinalize,
				domainType: "daily_metrics_run",
				payload: func(id string) any {
					return jobcontract.DailyMetricsFinalizePayload{RunID: id}
				},
				canonicalKey: func(id string) string { return "metrics.daily_finalize:" + id },
				// PublishRedriveFinalizeTx.
				otherKey:     func(id string) string { return "metrics.daily_finalize:redrive:" + id + ":" + integrationUUID(8191) },
				otherKeyName: "a redrive key",
			},
			{
				name: "workgraph",
				seed: func(t *testing.T, now time.Time) string {
					requestID := integrationUUID(8121)
					seedWorkGraphRequest(t, ctx, admin, fixture.orgID, requestID,
						jobcontract.KindWorkGraphBuild, "pending", nil)
					return requestID
				},
				kind:       jobcontract.KindWorkGraphBuild,
				domainType: "work_graph_request",
				payload: func(id string) any {
					return jobcontract.WorkGraphBuildPayload{RequestID: id}
				},
				canonicalKey: func(id string) string { return "workgraph.build:" + id },
				// The work-graph key is caller-supplied (publisher.go passes
				// request.IdempotencyKey through) and in production is not
				// derived from the request id at all.
				otherKey:     func(id string) string { return "post-sync:" + integrationUUID(8192) + ":workgraph.build" },
				otherKeyName: "a caller-supplied key",
			},
		}
		deliver := func(t *testing.T, shape strandShapeCase, key, id string, now time.Time) (string, int64) {
			t.Helper()
			outboxID := deliverStrandSeed(t, ctx, fixture, now, shape.kind, key, shape.domainType, id, shape.payload(id))
			jobID := riverJobFor(t, ctx, admin, outboxID)
			makeJobTerminal(t, ctx, admin, jobID, "completed", now.Add(-2*time.Hour))
			return outboxID, jobID
		}
		for _, shape := range shapes {
			t.Run(shape.name, func(t *testing.T) {
				// The domain row alone is not a strand: there is no delivery to
				// rearm. A pass over it reports NOTHING, which is also what lets
				// the idle backoff engage on a stack whose runs are stuck for a
				// reason this repair cannot fix.
				t.Run("a domain row with no outbox row is not a candidate", func(t *testing.T) {
					resetStrandTables(t, ctx, admin)
					now := time.Now().UTC().Truncate(time.Microsecond)
					shape.seed(t, now)
					result, err := repair.Step(ctx, now, 10)
					if err != nil {
						t.Fatal(err)
					}
					if !reflect.DeepEqual(result, StrandRepairResult{}) {
						t.Fatalf("Step() = %+v, want a zero result for a domain row with no delivery", result)
					}
				})

				for _, keyed := range []struct {
					name string
					key  func(string) string
				}{
					{"a delivered row under the canonical key is rearmed", shape.canonicalKey},
					// The case a dedupe-key lookup would lose. Both keys name
					// the same domain row; only the args binding sees both.
					{"a delivered row under " + shape.otherKeyName + " is rearmed", shape.otherKey},
				} {
					t.Run(keyed.name, func(t *testing.T) {
						resetStrandTables(t, ctx, admin)
						now := time.Now().UTC().Truncate(time.Microsecond)
						id := shape.seed(t, now)
						outboxID, jobID := deliver(t, shape, keyed.key(id), id, now)
						result, err := repair.Step(ctx, now, 10)
						if err != nil {
							t.Fatal(err)
						}
						if result.Rearmed != 1 || result.SkippedJobLive != 0 {
							t.Fatalf("Step() = %+v, want exactly 1 rearmed", result)
						}
						assertOutboxRearmed(t, ctx, admin, outboxID)
						if riverJobExists(t, ctx, admin, jobID) {
							t.Fatal("the dead River delivery was not deleted")
						}
					})
				}

				// A row of another kind that names the SAME domain id. For the
				// finalize shape this is a real production neighbour:
				// metrics.daily_dispatch links the same daily_metrics_run, so
				// only the job_kind predicate keeps a dispatch delivery out of
				// the finalize repair.
				t.Run("a delivered row of another job kind is not a candidate", func(t *testing.T) {
					resetStrandTables(t, ctx, admin)
					now := time.Now().UTC().Truncate(time.Microsecond)
					id := shape.seed(t, now)
					outboxID := deliverStrandSeed(t, ctx, fixture, now, jobcontract.KindDailyMetricsDispatch,
						"metrics.daily_dispatch:"+id, "daily_metrics_run", id,
						jobcontract.DailyMetricsDispatchPayload{RunID: id})
					jobID := riverJobFor(t, ctx, admin, outboxID)
					makeJobTerminal(t, ctx, admin, jobID, "completed", now.Add(-2*time.Hour))
					result, err := repair.Step(ctx, now, 10)
					if err != nil {
						t.Fatal(err)
					}
					if result.Rearmed != 0 || result.SkippedJobLive != 0 {
						t.Fatalf("Step() = %+v, want a %s delivery left alone by the %s repair",
							result, jobcontract.KindDailyMetricsDispatch, shape.name)
					}
					assertOutboxStillDelivered(t, ctx, admin, outboxID, jobID)
				})

				// The control for the River binding itself. The relay cannot
				// produce this state -- it builds a job's args from the outbox
				// envelope and refuses the insert unless they agree -- so the
				// row is rewritten by hand, and that is the point: with the
				// binding deleted this delivery is rearmed, and with it the
				// delivery is refused. It is the only case here that tells the
				// two queries apart by what they return.
				t.Run("a River job that names another domain row is refused", func(t *testing.T) {
					resetStrandTables(t, ctx, admin)
					now := time.Now().UTC().Truncate(time.Microsecond)
					id := shape.seed(t, now)
					outboxID, jobID := deliver(t, shape, shape.canonicalKey(id), id, now)
					command, err := admin.Exec(ctx, `
						UPDATE river.river_job
						SET args = jsonb_set(args, '{domain,id}', to_jsonb($2::text))
						WHERE id = $1`, jobID, integrationUUID(8199))
					if err != nil || command.RowsAffected() != 1 {
						t.Fatalf("could not rewrite the River job's domain link: %v", err)
					}
					identityRepair, err := NewStrandRepair(queue, domain, "river")
					if err != nil {
						t.Fatal(err)
					}
					result, err := identityRepair.Step(ctx, now, 10)
					if err != nil {
						t.Fatal(err)
					}
					if result.Rearmed != 0 || result.SkippedJobLive != 0 {
						t.Fatalf("Step() = %+v, want the delivery refused: its River job does not name "+
							"this domain row, so the %s survey is not binding job.args", result, shape.name)
					}
					if result.SkippedJobIdentity != 1 || len(result.JobIdentityMismatches) != 1 ||
						result.JobIdentityMismatches[0] != (JobIdentityMismatch{
							OutboxID: outboxID, RiverJobID: jobID, JobKind: shape.kind}) {
						t.Fatalf("Step() = %+v, want the refused delivery counted once as a job identity "+
							"mismatch naming outbox %s and job %d", result, outboxID, jobID)
					}
					assertOutboxStillDelivered(t, ctx, admin, outboxID, jobID)
				})
			})
		}

		// The two indexes the path depends on. The GIN index is created by
		// River's own migrations, not ours, so a River upgrade that drops it
		// would silently put every survey back on a scan of river_job. This
		// fails on that upgrade instead.
		t.Run("the two indexes the path walks exist after the pinned migrations", func(t *testing.T) {
			for name, pattern := range map[string]string{
				"a GIN index on river.river_job (args)":                     `^CREATE INDEX \S+ ON river\.river_job USING gin \(args\)$`,
				"a unique index on public.worker_job_outbox (river_job_id)": `^CREATE UNIQUE INDEX \S+ ON public\.worker_job_outbox USING btree \(river_job_id\)$`,
			} {
				var count int
				if err := admin.QueryRow(ctx,
					"SELECT count(*) FROM pg_indexes WHERE indexdef ~ $1", pattern).Scan(&count); err != nil {
					t.Fatal(err)
				}
				if count != 1 {
					t.Fatalf("found %d of %s, want exactly 1: the strand surveys reach the outbox through it",
						count, name)
				}
			}
		})

		// The plan itself, on an outbox large enough for the choice to matter.
		// Each survey is planned twice: as shipped, and with the River binding
		// removed. The second plan is the control -- it MUST scan the outbox,
		// or this fixture could not tell the two apart and the first assertion
		// would pass on anything.
		t.Run("no survey scans the outbox once it is large", func(t *testing.T) {
			resetStrandTables(t, ctx, admin)
			// Live River jobs get ids far above the ids of the jobs the cleaner
			// has already removed, as in production. With the two ranges the
			// other way round a merge join over the outbox's river_job_id index
			// ends at once and looks cheap, which it never is on a real outbox.
			if _, err := admin.Exec(ctx,
				"SELECT setval(pg_get_serial_sequence('river.river_job', 'id'), 1000000)"); err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC().Truncate(time.Microsecond)
			var templateOutbox, finalizeOutbox string
			var templateJob int64
			for index, shape := range shapes {
				id := shape.seed(t, now)
				outboxID, jobID := deliver(t, shape, shape.canonicalKey(id), id, now)
				if index == 0 {
					templateOutbox, templateJob = outboxID, jobID
				}
				if shape.kind == jobcontract.KindDailyMetricsFinalize {
					finalizeOutbox = outboxID
				}
			}
			if templateOutbox == finalizeOutbox || finalizeOutbox == "" {
				t.Fatal("the fixture needs a finalize delivery apart from the template delivery")
			}
			// The fixture has the shape production has: far more delivered outbox
			// rows than River jobs, because River's cleaner removes a finished job
			// long before retention removes the outbox row that pointed at it, and
			// rows wide enough that reading either table end to end costs far more
			// than a few index probes. Fillers are copies of one real delivery and
			// one real job, each with its own domain id and key, so every
			// constraint the two tables carry still holds. Copying through the row
			// type keeps this independent of either table's column list.
			// One filler in finalizeEvery is a finalize delivery, about production's share (49,014 of 473,084 rows,
			// SIZING-14090-2): with no finalize rows besides the seeded one, the finalize partial index holds one entry
			// and a walk of it looks cheaper than any probe.
			const (
				cleanedOutboxRows = 16000
				liveRiverJobs     = 5000
				finalizeEvery     = 10
				finishedRuns      = 20000
			)
			if _, err := admin.Exec(ctx, `
				INSERT INTO river.river_job
				SELECT (jsonb_populate_record(NULL::river.river_job,
					to_jsonb(template) || jsonb_build_object(
						'id', nextval(pg_get_serial_sequence('river.river_job', 'id')),
						'unique_key', NULL, 'unique_states', NULL,
						'metadata', template.metadata || jsonb_build_object('pad', pad.text),
						'args', template.args || jsonb_build_object(
							'idempotency_key', 'filler-job:' || filler,
							'domain', jsonb_build_object(
								'type', template.args #>> '{domain,type}',
								'id', gen_random_uuid()::text))))).*
				FROM river.river_job AS template,
					generate_series(1, $2::int) AS filler,
					LATERAL (
						SELECT string_agg(md5(filler::text || ':' || part::text), '') AS text
						FROM generate_series(1, 32) AS part
					) AS pad
				WHERE template.id = $1`, templateJob, liveRiverJobs); err != nil {
				t.Fatal(err)
			}
			// river_job_id values below every live job: deliveries whose River
			// job the cleaner has already removed.
			if _, err := admin.Exec(ctx, `
				INSERT INTO public.worker_job_outbox
				SELECT (jsonb_populate_record(NULL::public.worker_job_outbox,
					to_jsonb(template) || jsonb_build_object(
						'id', gen_random_uuid(),
						'dedupe_key', 'filler-row:' || filler,
						'river_job_id', filler,
						'args', jsonb_set(jsonb_set(template.args::jsonb, '{domain,id}',
							to_jsonb(gen_random_uuid()::text)), '{pad}', to_jsonb(pad.text))))).*
				FROM public.worker_job_outbox AS template,
					generate_series(1, $2::int) AS filler,
					LATERAL (
						SELECT string_agg(md5(filler::text || ':' || part::text), '') AS text
						FROM generate_series(1, 28) AS part
					) AS pad
				WHERE template.id = CASE WHEN filler % $4::int = 0 THEN $3 ELSE $1 END::uuid`,
				templateOutbox, cleanedOutboxRows, finalizeOutbox, finalizeEvery); err != nil {
				t.Fatal(err)
			}
			// Finished daily runs, two succeeded partitions each, about production's ratio (49,009 runs, 95,410
			// partitions, SIZING-14090-2). With only the seeded runs the planner drives the finalize survey from a
			// two-row runs table, probes the finalize index by run id and walks river_job end to end.
			if _, err := admin.Exec(ctx, `
				WITH filler AS (
					INSERT INTO public.daily_metrics_runs
						(id, org_id, target_day, generation, status, finalization_status, finalized_at, created_at, updated_at)
					SELECT gen_random_uuid(), $1::uuid, DATE '2000-01-01' + n, 'filler-run:' || n, 'succeeded', 'succeeded',
						$2, $2, $2
					FROM generate_series(1, $3::int) AS n
					RETURNING id)
				INSERT INTO public.daily_metrics_partitions
					(id, run_id, ordinal, repo_ids, status, attempt_count, completed_at, created_at, updated_at)
				SELECT gen_random_uuid(), filler.id, ordinal, '[]'::json, 'succeeded', 1, $2, $2, $2
				FROM filler, generate_series(0, 1) AS ordinal`, fixture.orgID, now.Add(-48*time.Hour), finishedRuns); err != nil {
				t.Fatal(err)
			}
			var outboxRows int
			if err := admin.QueryRow(ctx,
				"SELECT count(*) FROM public.worker_job_outbox WHERE status = 'delivered'").Scan(&outboxRows); err != nil {
				t.Fatal(err)
			}
			if outboxRows != cleanedOutboxRows+len(shapes) {
				t.Fatalf("the outbox holds %d delivered rows, want %d: the plan below would be "+
					"taken on a table too small to mean anything", outboxRows, cleanedOutboxRows+len(shapes))
			}
			var riverJobs int
			if err := admin.QueryRow(ctx, "SELECT count(*) FROM river.river_job").Scan(&riverJobs); err != nil {
				t.Fatal(err)
			}
			if riverJobs != liveRiverJobs+len(shapes) {
				t.Fatalf("river_job holds %d rows, want %d", riverJobs, liveRiverJobs+len(shapes))
			}
			// The fixture's own shape, so a later edit cannot quietly put the finalize plan back on a one-entry index
			// or the River ids back below the cleaned ones.
			var finalizeRows, runs int
			var lowestJob, highestCleaned int64
			if err := admin.QueryRow(ctx, `
				SELECT (SELECT count(*) FROM public.worker_job_outbox
				        WHERE status = 'delivered' AND job_kind = 'metrics.daily_finalize'),
				       (SELECT count(*) FROM public.daily_metrics_runs),
				       (SELECT min(id) FROM river.river_job),
				       (SELECT max(river_job_id) FROM public.worker_job_outbox WHERE dedupe_key LIKE 'filler-row:%')`,
			).Scan(&finalizeRows, &runs, &lowestJob, &highestCleaned); err != nil {
				t.Fatal(err)
			}
			if runs <= finishedRuns {
				t.Fatalf("daily_metrics_runs holds %d rows, want more than the %d finished fillers", runs, finishedRuns)
			}
			if want := cleanedOutboxRows/finalizeEvery + 1; finalizeRows != want {
				t.Fatalf("the outbox holds %d delivered finalize rows, want %d", finalizeRows, want)
			}
			if lowestJob <= highestCleaned {
				t.Fatalf("the lowest River id %d is not above every cleaned delivery's River id (%d)", lowestJob, highestCleaned)
			}
			// VACUUM, not only ANALYZE, on the two bulk-loaded tables. A GIN index
			// keeps new entries in a pending list that every search must read in
			// full, and only VACUUM (autovacuum, in production) folds it into the
			// index and refreshes the index's own statistics. Straight after a
			// bulk load the planner prices one probe of river_job_args_index
			// above a scan of the whole table -- the state of a fixture, not of
			// a running stack. Each statement goes alone: VACUUM refuses to run
			// inside a transaction block.
			for _, statement := range []string{
				"VACUUM (ANALYZE) river.river_job",
				"VACUUM (ANALYZE) public.worker_job_outbox",
				`ANALYZE public.daily_metrics_runs, public.daily_metrics_partitions,
					public.work_graph_execution_requests, public.sync_run_units, public.sync_runs`,
			} {
				if _, err := admin.Exec(ctx, statement); err != nil {
					t.Fatal(err)
				}
			}
			explain := func(t *testing.T, query string) string {
				t.Helper()
				// GENERIC_PLAN plans the statement with its $n placeholders left
				// unbound, which is the plan a prepared statement settles on.
				// It has to go out through the connection's own simple-query
				// call: every pgx query mode binds or substitutes placeholders
				// first, and refuses a statement that names $1 with no value.
				connection, err := admin.Acquire(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer connection.Release()
				results, err := connection.Conn().PgConn().Exec(ctx, "EXPLAIN (GENERIC_PLAN) "+query).ReadAll()
				if err != nil {
					t.Fatal(err)
				}
				var plan strings.Builder
				for _, result := range results {
					if result.Err != nil {
						t.Fatal(result.Err)
					}
					for _, row := range result.Rows {
						if len(row) != 1 {
							t.Fatalf("EXPLAIN returned a row of %d columns, want 1", len(row))
						}
						plan.Write(row[0])
						plan.WriteString("\n")
					}
				}
				if plan.Len() == 0 {
					t.Fatal("EXPLAIN returned no plan; the assertions below would pass on an empty string")
				}
				return plan.String()
			}
			const outboxScan = "Seq Scan on worker_job_outbox"
			// A keyed plan reads one or two rows per node here (one strand delivery per shape). A walk reads the finalize
			// index (cleanedOutboxRows/finalizeEvery + 1 = 1601 entries) or river_job (liveRiverJobs = 5000 rows). The
			// bound sits an order of magnitude from both.
			const finalizeStrandWorkBound = 100
			bindingPattern := regexp.MustCompile(`\n\t\tAND job\.args @> jsonb_build_object\('domain', jsonb_build_object\('id', \w+\.id::text\)\)`)
			// One subtest per shape, so a failure names the survey it belongs to
			// and the other shapes are still checked.
			for _, shape := range repair.shapes {
				t.Run(shape.name, func(t *testing.T) {
					plan := explain(t, shape.survey)
					if strings.Contains(plan, outboxScan) {
						t.Fatalf("the %s survey scans the whole outbox:\n%s", shape.name, plan)
					}
					if shape.name == providerUnitShapeName {
						if !strings.Contains(plan, "uq_worker_job_outbox_dedupe_key") {
							t.Fatalf("the %s survey does not reach the outbox through its dedupe-key index:\n%s",
								shape.name, plan)
						}
						return
					}
					if shape.name == "finalize" {
						checkFinalizeStrandSurveyProbes(t, ctx, admin, shape.survey, now, finalizeStrandWorkBound)
						return
					}
					// "No Seq Scan" alone is not the claim: a full walk of the
					// outbox through an index is the same defect under another
					// node name. The outbox must be PROBED, once per River job,
					// on the join key.
					if !strings.Contains(plan, "(river_job_id = job.id)") {
						t.Fatalf("the %s survey does not reach the outbox by a river_job_id probe for "+
							"each River job:\n%s", shape.name, plan)
					}
					// And the River job must come from River's args index, not from
					// a scan of river_job, which is the same cost moved one table over.
					if !strings.Contains(plan, "river_job_args_index") || strings.Contains(plan, "Seq Scan on river_job") {
						t.Fatalf("the %s survey does not find the River job through River's args "+
							"index:\n%s", shape.name, plan)
					}
					unbound := bindingPattern.ReplaceAllString(shape.survey, "")
					if unbound == shape.survey {
						t.Fatalf("the %s survey carries no River binding to remove; the control below "+
							"would plan the shipped query twice", shape.name)
					}
					if control := explain(t, unbound); !strings.Contains(control, outboxScan) {
						t.Fatalf("CONTROL: the %s survey WITHOUT the River binding does not scan the outbox, "+
							"so this fixture cannot tell the two queries apart:\n%s", shape.name, control)
					}
				})
			}
			// CHAOS-8431: the retired-kind survey names rows by job_kind and orders by id; without an index on job_kind
			// every strand pass walked the primary key of the whole outbox. It is planned with its real values (a
			// prepared statement plans its first executions that way) and, as the control, with the index dropped inside
			// a transaction that is rolled back: the control MUST walk the outbox, or the fixture could not tell the two
			// apart.
			t.Run("the retired-kind survey probes the job_kind index", func(t *testing.T) {
				survey := strings.NewReplacer("$1::int", "100").Replace(retiredKindsSQL)
				plan := func(statements ...string) string {
					t.Helper()
					connection, err := admin.Acquire(ctx)
					if err != nil {
						t.Fatal(err)
					}
					defer connection.Release()
					defer func() { _, _ = connection.Conn().PgConn().Exec(ctx, "ROLLBACK").ReadAll() }()
					results, err := connection.Conn().PgConn().Exec(ctx, strings.Join(statements, ";")).ReadAll()
					if err != nil {
						t.Fatal(err)
					}
					var out strings.Builder
					for _, result := range results {
						if result.Err != nil {
							t.Fatal(result.Err)
						}
						for _, row := range result.Rows {
							if len(row) == 1 {
								out.Write(row[0])
								out.WriteString("\n")
							}
						}
					}
					if out.Len() == 0 {
						t.Fatal("EXPLAIN returned no plan; the assertions below would pass on an empty string")
					}
					return out.String()
				}
				with := plan("EXPLAIN " + survey)
				if !strings.Contains(with, "ix_worker_job_outbox_job_kind") ||
					strings.Contains(with, outboxScan) || strings.Contains(with, "worker_job_outbox_pkey") {
					t.Fatalf("the retired-kind survey does not find its rows through the job_kind index:\n%s", with)
				}
				// A pgx-cached statement switches to the generic plan after a few runs; the kinds are literals so the
				// partial index predicate is proven there too.
				generic := plan("BEGIN", "SET LOCAL plan_cache_mode = force_generic_plan",
					"PREPARE retired_kind_survey(int) AS "+retiredKindsSQL, "EXPLAIN EXECUTE retired_kind_survey(100)", "ROLLBACK")
				if !strings.Contains(generic, "ix_worker_job_outbox_job_kind") || strings.Contains(generic, outboxScan) ||
					strings.Contains(generic, "worker_job_outbox_pkey") {
					t.Fatalf("the generic plan of the retired-kind survey does not use the job_kind index:\n%s", generic)
				}
				control := plan("BEGIN", "DROP INDEX public.ix_worker_job_outbox_job_kind", "EXPLAIN "+survey, "ROLLBACK")
				if !strings.Contains(control, "worker_job_outbox_pkey") && !strings.Contains(control, outboxScan) {
					t.Fatalf("CONTROL: without the index the retired-kind survey does not walk the outbox, so this "+
						"fixture cannot tell the two plans apart:\n%s", control)
				}
			})
		})
	})

	t.Run("a pass is bounded and takes the oldest deliveries first", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		runID := integrationUUID(30)
		seedDailyRun(t, ctx, admin, fixture.orgID, runID, "running", "pending", nil)
		// codex review round 3: the previous version of this test staggered
		// delivered_at in the SAME order the outbox ids are generated
		// (integrationUUID counts upward), so ORDER BY outbox.id alone would
		// have produced the identical result and passed. The timestamps are now
		// assigned in REVERSE of id order, so id-ordering and delivery-ordering
		// disagree and only the correct one satisfies the assertions.
		const seeded = 5
		byDeliveredAt := make([]string, seeded)
		for index := range seeded {
			partitionID := integrationUUID(31 + index)
			seedDailyPartition(t, ctx, admin, partitionID, runID, "running", ptr(now.Add(-time.Hour)))
			outboxID := deliverDailyPartition(t, ctx, fixture, partitionID, now)
			makeJobTerminal(t, ctx, admin, riverJobFor(t, ctx, admin, outboxID), "completed", now.Add(-2*time.Hour))
			age := seeded - 1 - index
			if _, err := admin.Exec(ctx,
				"UPDATE public.worker_job_outbox SET delivered_at=$2 WHERE id=$1",
				outboxID, now.Add(time.Duration(age)*time.Minute)); err != nil {
				t.Fatal(err)
			}
			// Position in delivered_at order, oldest first: the LAST row
			// created carries the OLDEST delivered_at.
			byDeliveredAt[age] = outboxID
		}
		result, err := repair.Step(ctx, now, 2)
		if err != nil {
			t.Fatal(err)
		}
		if result.Rearmed != 2 {
			t.Fatalf("Step(limit=2) = %+v, want exactly 2 rearmed", result)
		}
		// Assert WHICH rows moved, in delivered_at order. Because id order is the
		// reverse of delivery order here, a pass that ordered by id would move
		// the wrong two and fail.
		for position, outboxID := range byDeliveredAt {
			var status string
			if err := admin.QueryRow(ctx,
				"SELECT status FROM public.worker_job_outbox WHERE id=$1", outboxID).Scan(&status); err != nil {
				t.Fatal(err)
			}
			want := "delivered"
			if position < 2 {
				want = "pending"
			}
			if status != want {
				t.Fatalf("the row at delivered_at position %d (id %s) is %q, want %q: the pass did "+
					"not take the oldest deliveries first", position, outboxID, status, want)
			}
		}
	})

	// The post-delete re-check. Between the predicate that selected a terminal
	// job and the delete that removes it, River could in principle move that
	// job back to a runnable state; deleting it then would destroy work that
	// was about to run. The window is too narrow to hit by scheduling, so it
	// is driven directly: the real query and the real transaction are used,
	// and only the delete is replaced by one that reports a job which is no
	// longer terminal.
	t.Run("a delivery that turned runnable before the delete is not removed", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		partitionID := integrationUUID(40)
		runID := integrationUUID(41)
		seedDailyRun(t, ctx, admin, fixture.orgID, runID, "running", "pending", nil)
		seedDailyPartition(t, ctx, admin, partitionID, runID, "running", ptr(now.Add(-time.Hour)))
		outboxID := deliverDailyPartition(t, ctx, fixture, partitionID, now)
		jobID := riverJobFor(t, ctx, admin, outboxID)
		makeJobTerminal(t, ctx, admin, jobID, "completed", now.Add(-2*time.Hour))

		racing, err := NewStrandRepair(queue, domain, "river")
		if err != nil {
			t.Fatal(err)
		}
		racing.client = resurrectingDelete{id: jobID}
		if _, err := racing.Step(ctx, now, 10); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("Step() error = %v, want ErrUnavailable when the deleted job was not terminal", err)
		}
		assertOutboxStillDelivered(t, ctx, admin, outboxID, jobID)
		if !riverJobExists(t, ctx, admin, jobID) {
			t.Fatal("the transaction was committed after a non-terminal delete")
		}

		// Control: the same repair with the real delete does rearm the row, so
		// the refusal above is the re-check firing and not the fixture simply
		// failing to match the predicate.
		control, err := NewStrandRepair(queue, domain, "river")
		if err != nil {
			t.Fatal(err)
		}
		result, err := control.Step(ctx, now, 10)
		if err != nil || result.Rearmed != 1 {
			t.Fatalf("control Step() = %+v, %v; want 1 rearmed", result, err)
		}
	})

	// Confirmation pass 3 finding (P3, codex, CHAOS-4438): rearm's `lost`
	// count is an observation of another, INDEPENDENT transaction's
	// already-committed race (a different replica rearmed the row first) --
	// unlike `rearmed`, which counts writes made under THIS transaction and
	// correctly zeroes when it rolls back, `lost` is true regardless of
	// whether this transaction's own writes succeed. Two candidates are
	// approved: A hits the write-loop error (resurrectingDelete, same as the
	// subtest above); B has ALREADY been rearmed by a simulated concurrent
	// replica (its outbox row flipped back to 'pending' with river_job_id
	// cleared) by the time rearm's own lock query runs, so it never appears
	// in `locked` at all. If `lost` were discarded on A's error (the bug this
	// pass found), this test observes 0 instead of 1.
	t.Run("a genuinely lost race survives a later write-loop error", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)

		partitionA := integrationUUID(46)
		runA := integrationUUID(47)
		seedDailyRun(t, ctx, admin, fixture.orgID, runA, "running", "pending", nil)
		seedDailyPartition(t, ctx, admin, partitionA, runA, "running", ptr(now.Add(-time.Hour)))
		outboxA := deliverDailyPartition(t, ctx, fixture, partitionA, now)
		jobA := riverJobFor(t, ctx, admin, outboxA)
		makeJobTerminal(t, ctx, admin, jobA, "completed", now.Add(-2*time.Hour))

		partitionB := integrationUUID(48)
		runB := integrationUUID(49)
		seedDailyRun(t, ctx, admin, fixture.orgID, runB, "running", "pending", nil)
		seedDailyPartition(t, ctx, admin, partitionB, runB, "running", ptr(now.Add(-time.Hour)))
		outboxB := deliverDailyPartition(t, ctx, fixture, partitionB, now)
		jobB := riverJobFor(t, ctx, admin, outboxB)
		makeJobTerminal(t, ctx, admin, jobB, "completed", now.Add(-2*time.Hour))
		// Simulate another replica's ALREADY-COMMITTED rearm of B, happening
		// after phase 1 would have surveyed it but before this test's own
		// rearm() call locks it -- exactly the window `lost` exists to name.
		if _, err := admin.Exec(ctx,
			`UPDATE public.worker_job_outbox
			 SET status = 'pending', river_job_id = NULL, delivered_at = NULL
			 WHERE id = $1`, outboxB); err != nil {
			t.Fatal(err)
		}

		racing, err := NewStrandRepair(queue, domain, "river")
		if err != nil {
			t.Fatal(err)
		}
		racing.client = resurrectingDelete{id: jobA}

		approved := []strandCandidate{
			{outboxID: outboxA, riverJobID: jobA},
			{outboxID: outboxB, riverJobID: jobB},
		}
		rearmed, lost, err := racing.rearm(ctx, racing.shapes[0].lock, now, 10, approved)
		if !errors.Is(err, ErrUnavailable) {
			t.Fatalf("rearm() error = %v, want ErrUnavailable when the deleted job was not terminal", err)
		}
		if len(rearmed) != 0 {
			t.Fatalf("rearm() rearmed = %d rows, want 0 -- the write transaction rolled back", len(rearmed))
		}
		if lost != 1 {
			t.Fatalf(
				"rearm() lost = %d, want 1 -- candidate b's already-committed race loss must survive "+
					"candidate a's later write-loop error",
				lost,
			)
		}
		assertOutboxStillDelivered(t, ctx, admin, outboxA, jobA)
	})

	// THE PROVIDER-UNIT STRAND, seeded exactly as production produced it.
	//
	// lane-sync-diag measured sync run 115e6246 on 2026-09-07: a Postgres
	// restore at ~00:20Z, then all five River attempts for 17 provider units
	// burned inside a 77-second window at 00:36:57-00:38:18Z, every one of them
	// recorded as the fixed safeError string "dev-health job failed
	// [retryable]". The outbox rows stayed 'delivered' pointing at DISCARDED
	// jobs; the units stayed 'dispatching' with attempts=0 and no lease, so
	// LeaseRepair could not see them by construction, and the dispatcher's
	// 624 republishes were no-ops (producer.go returns nil on a conflicting
	// row without reading its status). Nothing in the system reached them for
	// thirteen hours.
	//
	// RED CONTROL: on the code this replaces, StrandRepair registered three
	// shapes -- partition, finalize, workgraph -- and no sync.provider_unit
	// shape at all, so Step() returned Rearmed=0 for every row below and the
	// outbox row stayed 'delivered' forever.
	t.Run("a provider unit whose river delivery died terminally is rearmed", func(t *testing.T) {
		for _, testCase := range []struct {
			name string
			// riverState / riverAttempt place the delivery on this shape's side
			// of the boundary with joboutbox.TerminalDeliveryRepair (which
			// takes 'discarded' with attempts REMAINING) and with
			// syncreconciler.UnreclaimableSweep (separated by outboxAttempts).
			riverState     string
			riverAttempt   int
			outboxAttempts int
			unitStatus     string
			unitAttempts   int
			unitLeased     bool
			runStatus      string
			wantRearmed    int
			wantSkippedJob int
			reason         string
		}{
			{
				name:       "discarded with river budget spent and outbox budget left",
				riverState: "discarded", riverAttempt: 5, outboxAttempts: 1,
				unitStatus: "dispatching", runStatus: "dispatching",
				wantRearmed: 1,
				reason:      "the exact 115e6246 shape: 5/5 discarded, outbox attempt_count 1 of 5",
			},
			{
				name:       "cancelled",
				riverState: "cancelled", riverAttempt: 1, outboxAttempts: 1,
				unitStatus: "dispatching", runStatus: "running",
				wantRearmed: 1,
				reason:      "TerminalDeliveryRepair matches 'discarded' only, so cancelled is unambiguously ours at any attempt",
			},
			{
				name:       "discarded but the outbox delivery budget is spent",
				riverState: "discarded", riverAttempt: 5, outboxAttempts: 5,
				unitStatus: "dispatching", runStatus: "dispatching",
				wantRearmed: 0,
				reason:      "recovery is out of road; this row belongs to UnreclaimableSweep, and rearming it here would be an unbounded loop the sweep could never break into",
			},
			{
				name:       "discarded with river attempts still remaining",
				riverState: "discarded", riverAttempt: 2, outboxAttempts: 1,
				unitStatus: "dispatching", runStatus: "dispatching",
				wantRearmed: 0,
				reason:      "this is TerminalDeliveryRepair's half of the disjointness split (attempt < max_attempts)",
			},
			{
				name:       "the delivery completed",
				riverState: "completed", riverAttempt: 1, outboxAttempts: 1,
				unitStatus: "dispatching", runStatus: "dispatching",
				wantRearmed: 0, wantSkippedJob: 1,
				reason: "a completed delivery means the handler ACKed; the SyncRunUnit CAS owns what happens next, and the refusal is COUNTED rather than filtered away",
			},
			{
				name:       "the unit already ran and its river delivery is dead",
				riverState: "discarded", riverAttempt: 5, outboxAttempts: 1,
				unitStatus: "dispatching", unitAttempts: 4, runStatus: "dispatching",
				wantRearmed: 1,
				reason: "CHAOS-6890 (prod run dbb92927, unit 22488b42: attempts 4, River discarded 5/5, outbox 1 of 5, no lease, " +
					"worker silent for 33 h): the retry ladder does not own a unit whose delivery River has finished with -- " +
					"without this rearm nothing ever does, and the unit holds a bucket slot and its run open for ever",
			},
			{
				name:       "the unit holds a lease",
				riverState: "discarded", riverAttempt: 5, outboxAttempts: 1,
				unitStatus: "dispatching", unitLeased: true, runStatus: "dispatching",
				wantRearmed: 0,
				reason:      "a leased unit is being worked on; LeaseRepair owns an expired one",
			},
			{
				name:       "the run is already terminal",
				riverState: "discarded", riverAttempt: 5, outboxAttempts: 1,
				unitStatus: "dispatching", runStatus: "partial_failed",
				wantRearmed: 0,
				reason:      "redelivering into a rolled-up run would reopen work nothing is waiting on",
			},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				resetStrandTables(t, ctx, admin)
				now := time.Now().UTC().Truncate(time.Microsecond)
				unitID := seedSyncStrandUnit(t, ctx, admin, fixture.orgID, syncStrandUnitSpec{
					runStatus:  testCase.runStatus,
					unitStatus: testCase.unitStatus,
					attempts:   testCase.unitAttempts,
					leased:     testCase.unitLeased,
					now:        now,
				})
				outboxID := deliverStrandSeed(t, ctx, fixture, now,
					jobcontract.KindSyncProviderUnit,
					"sync.provider_unit:"+unitID,
					"sync_run_unit", unitID,
					jobcontract.ProviderUnitPayload{UnitID: unitID},
				)
				jobID := riverJobFor(t, ctx, admin, outboxID)
				setJobBudget(t, ctx, admin, jobID, testCase.riverState, testCase.riverAttempt, now)
				setOutboxAttemptCount(t, ctx, admin, outboxID, testCase.outboxAttempts)

				result, err := repair.Step(ctx, now, 10)
				if err != nil {
					t.Fatalf("Step(): %v", err)
				}
				if result.Rearmed != testCase.wantRearmed {
					t.Fatalf("Rearmed = %d, want %d -- %s", result.Rearmed, testCase.wantRearmed, testCase.reason)
				}
				if result.SkippedJobLive != testCase.wantSkippedJob {
					t.Fatalf("SkippedJobLive = %d, want %d -- %s",
						result.SkippedJobLive, testCase.wantSkippedJob, testCase.reason)
				}
				if len(result.ProviderUnitRearms) != testCase.wantRearmed {
					t.Fatalf("ProviderUnitRearms = %d entries, want %d -- the identities and the count "+
						"are read from one slice and can never disagree",
						len(result.ProviderUnitRearms), testCase.wantRearmed)
				}
				if testCase.wantRearmed == 0 {
					assertOutboxStillDelivered(t, ctx, admin, outboxID, jobID)
					return
				}
				assertOutboxRearmed(t, ctx, admin, outboxID)
				if riverJobExists(t, ctx, admin, jobID) {
					t.Fatal("the dead River delivery survived the rearm; a replacement can never be minted while it holds the unique key")
				}
				rearm := result.ProviderUnitRearms[0]
				if rearm.OutboxID != outboxID || rearm.RiverJobID != jobID ||
					rearm.DedupeKey != "sync.provider_unit:"+unitID {
					t.Fatalf("ProviderUnitRearms[0] = %+v, want outbox %s / job %d / unit %s -- "+
						"this is the only durable handle back to the incident, because River's own "+
						"error row is the fixed \"dev-health job failed [retryable]\" string",
						rearm, outboxID, jobID, unitID)
				}
			})
		}
	})

	// THE THREE-WAY DISJOINTNESS, EXECUTED across the whole attempt_count
	// range rather than argued from the SQL.
	//
	// Three paths can act on one provider-unit outbox row and two RECOVER
	// while one DESTROYS, so an overlap is a correctness bug: the sweep could
	// terminalize a unit a repair was about to revive, or two repairs could
	// hand the same row back and forth. unreclaimable_sweep.go's own doc
	// comment refuses to settle this with an ordering argument, because a
	// timing argument stops being true during an incident -- which is exactly
	// when all three are live.
	//
	// Both joboutbox repairs are driven FOR REAL here (no hand-written model
	// of their predicates, which is the drift this repository has been bitten
	// by), at every value of outbox.attempt_count from 0 to max_attempts, in
	// both River shapes that reach them. The sweep is the third path and lives
	// in another package; its two halves of the same boundary are pinned from
	// its own side by TestUnreclaimableSweepDefersAUnitWhoseOutboxDeliveryBudgetRemains
	// and TestUnreclaimableSweepSelectsAUnitWhoseDeliveryBudgetIsSpent.
	//
	// A row where BOTH stay silent is not automatically a gap: an outbox budget
	// of max_attempts spent is precisely where recovery is out of road and the
	// sweep becomes the owner. The OTHER silent row -- a discard with River
	// attempts remaining -- is a real, separate defect on origin/main, pinned
	// by TestTerminalDeliveryRepairCannotMatchAProviderUnitDiscard below.
	t.Run("exactly one provider-unit path claims a row at every attempt_count", func(t *testing.T) {
		const maxAttempts = 5
		for _, shape := range []struct {
			name string
			// riverState/riverAttempt/riverError place the delivery on one
			// side of the FIRST axis (River's own per-delivery budget).
			riverState   string
			riverAttempt int
			riverError   string
			// wantTerminal/wantStrand: which repair owns the row while the
			// OUTBOX budget remains. At most one is ever true.
			wantTerminal bool
			wantStrand   bool
			reason       string
		}{
			{
				// TerminalDeliveryRepair's half of the River-budget axis --
				// and it claims NOTHING, which is a measured fact about
				// origin/main, not an artefact of this fixture. See
				// TestTerminalDeliveryRepairCannotMatchAProviderUnitDiscard
				// below for the proof and the mechanism.
				name:       "discarded, river budget left, rescue sentinel",
				riverState: "discarded", riverAttempt: 2,
				riverError: riverUnhandledRescueError,
				reason: "neither: this is TerminalDeliveryRepair's half of the split, and that repair is " +
					"structurally unable to match a provider-unit discard (unique_states contradiction)",
			},
			{
				name:       "discarded, river budget spent",
				riverState: "discarded", riverAttempt: maxAttempts,
				riverError: "dev-health job failed [retryable]",
				wantStrand: true,
				reason:     "the 115e6246 shape: River has no retry left, so the strand shape owns it",
			},
			{
				name:       "cancelled",
				riverState: "cancelled", riverAttempt: 1,
				riverError: "JobCancelError: dev-health job failed [validation]",
				wantStrand: true,
				reason:     "TerminalDeliveryRepair matches 'discarded' only, so cancelled is unambiguously the strand shape's at any attempt",
			},
			{
				name:       "discarded, river budget left, NO rescue sentinel",
				riverState: "discarded", riverAttempt: 2,
				riverError: "dev-health job failed [retryable]",
				reason:     "neither: a knowingly narrower cut, documented on selectTerminalDeliveryStatesSQL",
			},
		} {
			for outboxAttempts := 0; outboxAttempts <= maxAttempts; outboxAttempts++ {
				name := fmt.Sprintf("%s/attempt_count=%d", shape.name, outboxAttempts)
				t.Run(name, func(t *testing.T) {
					resetStrandTables(t, ctx, admin)
					now := time.Now().UTC().Truncate(time.Microsecond)
					unitID := seedSyncStrandUnit(t, ctx, admin, fixture.orgID, syncStrandUnitSpec{
						runStatus: "dispatching", unitStatus: "dispatching", now: now,
					})
					outboxID := deliverStrandSeed(t, ctx, fixture, now,
						jobcontract.KindSyncProviderUnit, "sync.provider_unit:"+unitID,
						"sync_run_unit", unitID, jobcontract.ProviderUnitPayload{UnitID: unitID})
					jobID := riverJobFor(t, ctx, admin, outboxID)
					setJobBudget(t, ctx, admin, jobID, shape.riverState, shape.riverAttempt, now)
					setJobLastError(t, ctx, admin, jobID, shape.riverError)
					setOutboxAttemptCount(t, ctx, admin, outboxID, outboxAttempts)

					// The OUTBOX budget is the second axis: once it is spent,
					// neither repair may claim the row whatever River says.
					budgetLeft := outboxAttempts < maxAttempts
					wantTerminal := shape.wantTerminal && budgetLeft
					wantStrand := shape.wantStrand && budgetLeft

					terminalResult, err := terminalRepair.Step(ctx, now, 10)
					if err != nil {
						t.Fatalf("TerminalDeliveryRepair.Step(): %v", err)
					}
					// Run the strand repair against the state the terminal
					// repair left, exactly as the reconciler loop does -- so a
					// row both would claim shows up as two rearms here rather
					// than being hidden by running them in isolation.
					strandResult, err := repair.Step(ctx, now, 10)
					if err != nil {
						t.Fatalf("StrandRepair.Step(): %v", err)
					}

					gotTerminal := terminalResult.Recovered
					gotStrand := len(strandResult.ProviderUnitRearms)
					if gotTerminal != boolToInt(wantTerminal) || gotStrand != boolToInt(wantStrand) {
						t.Fatalf(
							"terminal=%d strand=%d, want terminal=%d strand=%d "+
								"(river %s attempt=%d/%d, outbox attempt_count=%d/%d) -- %s",
							gotTerminal, gotStrand, boolToInt(wantTerminal), boolToInt(wantStrand),
							shape.riverState, shape.riverAttempt, maxAttempts,
							outboxAttempts, maxAttempts, shape.reason,
						)
					}
					if gotTerminal+gotStrand > 1 {
						t.Fatalf("BOTH repairs claimed one row (terminal=%d strand=%d): the two recovery "+
							"paths are no longer disjoint and will fight over it", gotTerminal, gotStrand)
					}
				})
			}
		}
	})

	// TerminalDeliveryRepair CANNOT MATCH A PROVIDER-UNIT DISCARD.
	//
	// Found while executing the disjointness matrix above: the shape that
	// repair is documented to own -- a job River's unhandled-kind rescue
	// discarded with attempts still on the clock -- produces zero recoveries,
	// at every outbox attempt_count. It is not a fixture artefact; it is a
	// contradiction between two pieces of origin/main:
	//
	//   - repairProviderUnitTerminalDeliverySQL requires BOTH
	//     `candidate_job.state::text = 'discarded'` AND
	//     `river_job_state_in_bitmask(candidate_job.unique_states, state)` --
	//     i.e. the dead job must still be HOLDING the unique key, which is why
	//     the repair goes on to delete it before minting a replacement.
	//   - uniqueStatesForKind (inserter.go) deliberately gives
	//     sync.provider_unit `rivertype.UniqueOptsByStateDefault()`, whose own
	//     comment says "a discarded/cancelled provider transport row is not a
	//     successful logical delivery... lets the fenced outbox repair create a
	//     replacement" -- so for this kind, discarded is EXCLUDED from
	//     unique_states and the dead job holds nothing.
	//
	// The two were written for the same goal from opposite directions: one
	// assumes the key is held and deletes to free it, the other guarantees the
	// key is already free. Their conjunction is unsatisfiable, so this repair
	// has never fired for the only job_kind it selects
	// (`WHERE outbox.job_kind = 'sync.provider_unit'`).
	//
	// NOT FIXED HERE, deliberately: repairing it means changing an existing
	// recovery path's semantics -- either dropping the bitmask predicate (and
	// with it the "we are freeing the key" justification for the delete) or
	// widening uniqueStatesForKind (which changes deduplication for every
	// provider unit). That is its own review, not a rider on this one. It is
	// pinned here so the contradiction is a red test the day someone touches
	// either side, rather than a silent no-op for another year.
	//
	// It also bounds codex r1's P2 on this file: the unbounded-rearm trace it
	// describes runs THROUGH this repair, so it is unreachable today. The
	// outbox-budget predicate was still added to that query, because the guard
	// has to already be there on the day the contradiction is resolved.
	t.Run("terminal delivery repair cannot match a provider-unit discard", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		unitID := seedSyncStrandUnit(t, ctx, admin, fixture.orgID, syncStrandUnitSpec{
			runStatus: "dispatching", unitStatus: "dispatching", now: now,
		})
		outboxID := deliverStrandSeed(t, ctx, fixture, now,
			jobcontract.KindSyncProviderUnit, "sync.provider_unit:"+unitID,
			"sync_run_unit", unitID, jobcontract.ProviderUnitPayload{UnitID: unitID})
		jobID := riverJobFor(t, ctx, admin, outboxID)
		// Exactly the shape the repair documents: rescue sentinel, attempts
		// remaining, outbox budget remaining.
		setJobBudget(t, ctx, admin, jobID, "discarded", 2, now)
		setJobLastError(t, ctx, admin, jobID, riverUnhandledRescueError)
		setOutboxAttemptCount(t, ctx, admin, outboxID, 1)

		// The mechanism, asserted directly rather than inferred from a zero
		// result -- a zero could equally mean the fixture failed to build the
		// row, and that would make this test prove nothing.
		var holdsUniqueKey, stateInMask bool
		var uniqueStates string
		if err := admin.QueryRow(ctx, `
			SELECT unique_key IS NOT NULL,
			       river.river_job_state_in_bitmask(unique_states, state),
			       unique_states::text
			FROM river.river_job WHERE id = $1`, jobID).
			Scan(&holdsUniqueKey, &stateInMask, &uniqueStates); err != nil {
			t.Fatal(err)
		}
		if !holdsUniqueKey {
			t.Fatal("the relay minted a provider-unit job with no unique_key at all; " +
				"this test's premise about WHICH predicate excludes it is wrong")
		}
		if stateInMask {
			t.Fatalf("river_job_state_in_bitmask(unique_states=%s, 'discarded') is TRUE -- "+
				"uniqueStatesForKind no longer excludes discarded for sync.provider_unit, so the "+
				"contradiction this test pins is resolved. Re-derive TerminalDeliveryRepair's "+
				"reachability and update the disjointness table in unreclaimable_sweep.go", uniqueStates)
		}

		result, err := terminalRepair.Step(ctx, now, 10)
		if err != nil {
			t.Fatalf("TerminalDeliveryRepair.Step(): %v", err)
		}
		if result.Recovered != 0 {
			t.Fatalf("Recovered = %d, want 0 -- the bitmask predicate above is false, so this query "+
				"cannot select the row; a non-zero here means the query changed and this whole "+
				"finding needs re-deriving", result.Recovered)
		}
		assertOutboxStillDelivered(t, ctx, admin, outboxID, jobID)
	})

	// THE 624 FALSE SUCCESSES, made observable.
	//
	// The dispatcher republished sync run 115e6246's units on every countdown
	// for thirteen hours. Producer.Publish's ON CONFLICT DO NOTHING found the
	// existing row, compared job_kind / contract_version / payload_hash /
	// prerequisite_completion_key, agreed on all four, and returned nil --
	// never looking at `status`. The row was 'delivered', which the relay's
	// claim SQL will never pick up again, so every one of those publishes put
	// nothing in front of the unit and reported success.
	//
	// RED CONTROL: before ErrDeliveryAlreadyTerminal existed, the delivered and
	// dead cases below both returned a plain nil, indistinguishable from the
	// pending case that genuinely does have a delivery coming.
	t.Run("republishing onto a terminal outbox row reports itself", func(t *testing.T) {
		producer, err := NewProducer(admin, registry)
		if err != nil {
			t.Fatal(err)
		}
		republish := func(t *testing.T, unitID string) error {
			t.Helper()
			organizationID := fixture.orgID
			tx, err := admin.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			return producer.Publish(ctx, tx, jobcontract.KindSyncProviderUnit, jobcontract.Envelope{
				ContractVersion: 1,
				CorrelationID:   "strand-integration-" + unitID,
				IdempotencyKey:  "sync.provider_unit:" + unitID,
				OrganizationID:  &organizationID,
				Domain:          jobcontract.DomainLink{Type: "sync_run_unit", ID: unitID},
				Payload:         jobcontract.ProviderUnitPayload{UnitID: unitID},
			})
		}

		t.Run("delivered", func(t *testing.T) {
			resetStrandTables(t, ctx, admin)
			now := time.Now().UTC().Truncate(time.Microsecond)
			unitID := seedSyncStrandUnit(t, ctx, admin, fixture.orgID, syncStrandUnitSpec{
				runStatus: "dispatching", unitStatus: "dispatching", now: now,
			})
			outboxID := deliverStrandSeed(t, ctx, fixture, now,
				jobcontract.KindSyncProviderUnit, "sync.provider_unit:"+unitID,
				"sync_run_unit", unitID, jobcontract.ProviderUnitPayload{UnitID: unitID})
			jobID := riverJobFor(t, ctx, admin, outboxID)

			err := republish(t, unitID)
			if !errors.Is(err, ErrDeliveryAlreadyTerminal) {
				t.Fatalf("Publish() = %v, want ErrDeliveryAlreadyTerminal -- this is the return that "+
					"reported 624 successful publishes into a dead row", err)
			}
			// The status is what the caller acts on.
			if !strings.Contains(err.Error(), "status=delivered") {
				t.Fatalf("error %q does not name the row's status", err.Error())
			}
			// river_job_id is deliberately NOT in this message -- see the
			// comment on the SELECT in producer.go. Asserted as a negative so
			// re-adding it is a deliberate change with the twenty-fixture cost
			// re-examined, not an accident.
			if strings.Contains(err.Error(), "river_job_id") {
				t.Fatalf("error %q names river_job_id; that column is not read on the publish path", err.Error())
			}
			_ = jobID
			// The dedupe key embeds the domain id and this text reaches
			// operator logs, so it must NOT be echoed back.
			if strings.Contains(err.Error(), unitID) {
				t.Fatalf("error %q echoes the unit id; the message must carry only the fixed status "+
					"literal and River's own job id", err.Error())
			}
			// Published, just not newly delivered: every publisher that owns no
			// repair path must keep treating this as success.
			if !IsPublished(err) {
				t.Fatal("IsPublished() rejected an already-staged envelope; every non-dispatch publisher " +
					"would start failing on an ordinary idempotent republish")
			}
		})

		t.Run("dead", func(t *testing.T) {
			resetStrandTables(t, ctx, admin)
			now := time.Now().UTC().Truncate(time.Microsecond)
			unitID := seedSyncStrandUnit(t, ctx, admin, fixture.orgID, syncStrandUnitSpec{
				runStatus: "dispatching", unitStatus: "dispatching", now: now,
			})
			outboxID := deliverStrandSeed(t, ctx, fixture, now,
				jobcontract.KindSyncProviderUnit, "sync.provider_unit:"+unitID,
				"sync_run_unit", unitID, jobcontract.ProviderUnitPayload{UnitID: unitID})
			// ck_worker_job_outbox_delivery_state forbids a non-'delivered' row
			// from keeping river_job_id/delivered_at, so both are cleared with
			// the status -- this is the shape the relay itself writes when it
			// exhausts an outbox row.
			if _, err := admin.Exec(ctx, `
				UPDATE public.worker_job_outbox
				SET status = 'dead', river_job_id = NULL, delivered_at = NULL
				WHERE id = $1`, outboxID); err != nil {
				t.Fatal(err)
			}

			err := republish(t, unitID)
			if !errors.Is(err, ErrDeliveryAlreadyTerminal) {
				t.Fatalf("Publish() = %v, want ErrDeliveryAlreadyTerminal for a dead row", err)
			}
			if !strings.Contains(err.Error(), "status=dead") {
				t.Fatalf("error %q must name the dead status", err.Error())
			}
		})

		t.Run("pending", func(t *testing.T) {
			resetStrandTables(t, ctx, admin)
			now := time.Now().UTC().Truncate(time.Microsecond)
			unitID := seedSyncStrandUnit(t, ctx, admin, fixture.orgID, syncStrandUnitSpec{
				runStatus: "dispatching", unitStatus: "dispatching", now: now,
			})
			outboxID := deliverStrandSeed(t, ctx, fixture, now,
				jobcontract.KindSyncProviderUnit, "sync.provider_unit:"+unitID,
				"sync_run_unit", unitID, jobcontract.ProviderUnitPayload{UnitID: unitID})
			// Exactly what a rearm leaves behind.
			if _, err := admin.Exec(ctx, `
				UPDATE public.worker_job_outbox
				SET status = 'pending', river_job_id = NULL, delivered_at = NULL
				WHERE id = $1`, outboxID); err != nil {
				t.Fatal(err)
			}

			// A pending row IS reachable by the relay's claim SQL, so a
			// delivery genuinely is coming and this must stay a plain nil.
			// Without this case the sentinel could be returned for every
			// conflict and the two other subtests would still pass.
			if err := republish(t, unitID); err != nil {
				t.Fatalf("Publish() = %v, want nil: a pending row is still claimable by the relay", err)
			}
		})
	})

	// CHAOS-13863 / CHAOS-5041: a daily partition written failed_permanent keeps its
	// run 'running', so the post-sync chain behind the run's completion fence
	// waits. That wait is bounded by the undelivered sweep, which reads the RUN
	// status and age and never a partition status: past the ceiling the fenced
	// work-graph row goes dead and its request is canceled, as for any run that
	// never finalizes. A younger row stays pending.
	t.Run("undelivered: a failed_permanent partition does not hold the chain past the ceiling", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		expired := now.Add(-DefaultUndeliveredCeiling - time.Hour)
		dailyRun := integrationUUID(6201)
		seedDailyRun(t, ctx, admin, fixture.orgID, dailyRun, "running", "pending", nil)
		seedDailyPartition(t, ctx, admin, integrationUUID(6202), dailyRun, "succeeded", nil)
		if _, err := admin.Exec(ctx, `
			INSERT INTO public.daily_metrics_partitions (
				id, run_id, ordinal, repo_ids, status, failure_reason, created_at, updated_at
			) VALUES ($1, $2, 1, '[]'::json, 'failed_permanent', 'zero_rows_with_source_data',
				statement_timestamp(), statement_timestamp())`,
			integrationUUID(6203), dailyRun); err != nil {
			t.Fatal(err)
		}
		pastCeiling, young := integrationUUID(6204), integrationUUID(6205)
		seedWorkGraphRequest(t, ctx, admin, fixture.orgID, pastCeiling, jobcontract.KindWorkGraphBuild, "pending", nil)
		seedWorkGraphRequest(t, ctx, admin, fixture.orgID, young, jobcontract.KindWorkGraphBuild, "pending", nil)
		agedOutbox := publishFencedWorkGraph(t, ctx, fixture, jobcontract.KindWorkGraphBuild, pastCeiling,
			"daily_metrics_run:"+dailyRun)
		ageOutbox(t, ctx, admin, agedOutbox, expired)
		youngOutbox := publishFencedWorkGraph(t, ctx, fixture, jobcontract.KindWorkGraphBuild, young,
			"daily_metrics_run:"+dailyRun)

		if _, err := repair.Step(ctx, now, 10); err != nil {
			t.Fatal(err)
		}
		if status, code := outboxStatusAndCode(t, ctx, admin, agedOutbox); status != "dead" || code != UndeliveredReasonPrerequisiteExpired {
			t.Fatalf("row past the ceiling = (%s, %q), want (dead, %s): a failed_permanent partition must not hold the chain",
				status, code, UndeliveredReasonPrerequisiteExpired)
		}
		if got := workGraphRequestState(t, ctx, admin, pastCeiling); got != "canceled" {
			t.Fatalf("request behind the aged row = %s, want canceled", got)
		}
		if status, _ := outboxStatusAndCode(t, ctx, admin, youngOutbox); status != "pending" {
			t.Fatalf("young row = %s, want pending (the ceiling, not the partition, decides)", status)
		}
	})

	// A fenced row the relay can never claim, because its prerequisite failed
	// or never finished, used to sit 'pending' with no attempt and no error
	// code forever. This is the invariant the undelivered sweep exists for:
	// after ONE pass, no work-graph request is non-terminal while its outbox
	// row is dead, or pending behind an absent fence past the ceiling.
	t.Run("undelivered: one pass leaves no non-terminal request behind an undeliverable row", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		expired := now.Add(-DefaultUndeliveredCeiling - time.Hour)
		dailyFailed, dailyRunning, dailySucceeded := integrationUUID(6001), integrationUUID(6002), integrationUUID(6003)
		seedDailyRun(t, ctx, admin, fixture.orgID, dailyFailed, "failed", "failed", nil)
		seedDailyRun(t, ctx, admin, fixture.orgID, dailyRunning, "running", "pending", nil)
		seedDailyRun(t, ctx, admin, fixture.orgID, dailySucceeded, "succeeded", "succeeded", nil)
		markFence(t, ctx, admin, "daily_metrics_run:"+dailySucceeded)

		failedHead := integrationUUID(6101)
		canceledHead, afterCanceled := integrationUUID(6102), integrationUUID(6103)
		pendingHead, afterExpired := integrationUUID(6104), integrationUUID(6105)
		blocked := integrationUUID(6106)
		released := integrationUUID(6107)
		superseded := integrationUUID(6108)
		deadDelivery := integrationUUID(6109)
		for _, seed := range []struct{ id, kind, state string }{
			{failedHead, jobcontract.KindWorkGraphBuild, "pending"},
			{canceledHead, jobcontract.KindWorkGraphBuild, "canceled"},
			{afterCanceled, jobcontract.KindInvestmentMaterialize, "pending"},
			{pendingHead, jobcontract.KindWorkGraphBuild, "pending"},
			{afterExpired, jobcontract.KindInvestmentMaterialize, "pending"},
			{blocked, jobcontract.KindWorkGraphBuild, "pending"},
			{released, jobcontract.KindWorkGraphBuild, "pending"},
			{superseded, jobcontract.KindInvestmentMaterialize, "canceled"},
			{deadDelivery, jobcontract.KindWorkGraphBuild, "pending"},
		} {
			seedWorkGraphRequest(t, ctx, admin, fixture.orgID, seed.id, seed.kind, seed.state, nil)
		}
		failedOutbox := publishFencedWorkGraph(t, ctx, fixture, jobcontract.KindWorkGraphBuild, failedHead,
			"daily_metrics_run:"+dailyFailed)
		afterCanceledOutbox := publishFencedWorkGraph(t, ctx, fixture, jobcontract.KindInvestmentMaterialize,
			afterCanceled, "work_graph_execution_request:"+canceledHead)
		expiredOutbox := publishFencedWorkGraph(t, ctx, fixture, jobcontract.KindInvestmentMaterialize,
			afterExpired, "work_graph_execution_request:"+pendingHead)
		ageOutbox(t, ctx, admin, expiredOutbox, expired)
		blockedOutbox := publishFencedWorkGraph(t, ctx, fixture, jobcontract.KindWorkGraphBuild, blocked,
			"daily_metrics_run:"+dailyRunning)
		releasedOutbox := publishFencedWorkGraph(t, ctx, fixture, jobcontract.KindWorkGraphBuild, released,
			"daily_metrics_run:"+dailySucceeded)
		ageOutbox(t, ctx, admin, releasedOutbox, expired)
		supersededOutbox := publishFencedWorkGraph(t, ctx, fixture, jobcontract.KindInvestmentMaterialize,
			superseded, "daily_metrics_run:"+dailyRunning)
		deadOutbox := publishFencedWorkGraph(t, ctx, fixture, jobcontract.KindWorkGraphBuild, deadDelivery, "")
		if _, err := admin.Exec(ctx, `
			UPDATE public.worker_job_outbox
			SET status = 'dead', last_error_code = 'river_insert_failed',
				last_error_detail = 'queue insertion failed', last_error_at = $2
			WHERE id = $1`, deadOutbox, now); err != nil {
			t.Fatal(err)
		}
		// A non-work-graph kind has no request row to cancel; its outbox row
		// still goes terminal with the reason.
		finalizeOutbox := publishFencedSeed(t, ctx, fixture, jobcontract.KindDailyMetricsFinalize,
			"metrics.daily_finalize:"+dailyRunning, "daily_metrics_run", dailyRunning,
			jobcontract.DailyMetricsFinalizePayload{RunID: dailyRunning}, "daily_metrics_run:"+dailyFailed)

		// The operator report reads the same classification on the DOMAIN
		// role, which is the pool workerctl uses.
		report := undeliveredReport(t, ctx, domain, now)
		for key, want := range map[string]int64{
			jobcontract.KindWorkGraphBuild + "/" + UndeliveredReasonPrerequisiteFailed:         1,
			jobcontract.KindInvestmentMaterialize + "/" + UndeliveredReasonPrerequisiteFailed:  1,
			jobcontract.KindInvestmentMaterialize + "/" + UndeliveredReasonPrerequisiteExpired: 1,
			jobcontract.KindWorkGraphBuild + "/blocked":                                        1,
			jobcontract.KindInvestmentMaterialize + "/" + UndeliveredReasonRequestTerminal:     1,
			jobcontract.KindWorkGraphBuild + "/" + UndeliveredReasonDeliveryDead:               1,
			jobcontract.KindDailyMetricsFinalize + "/" + UndeliveredReasonPrerequisiteFailed:   1,
		} {
			if report[key] != want {
				t.Fatalf("report[%s] = %d, want %d (report %v)", key, report[key], want, report)
			}
		}
		if len(report) != 7 {
			t.Fatalf("report = %v, want exactly the seven stuck classes", report)
		}

		result, err := repair.Step(ctx, now, 10)
		if err != nil {
			t.Fatal(err)
		}
		if result.UndeliveredBlocked != 1 || result.UndeliveredRaceLost != 0 ||
			len(result.UndeliveredResolutions) != 6 || result.Rearmed != 0 {
			t.Fatalf("Step() = %+v, want 6 resolutions, 1 blocked, 0 race lost", result)
		}
		assertUndeliveredInvariant(t, ctx, admin, now)

		for _, check := range []struct {
			outbox, status, code string
		}{
			{failedOutbox, "dead", UndeliveredReasonPrerequisiteFailed},
			{afterCanceledOutbox, "dead", UndeliveredReasonPrerequisiteFailed},
			{expiredOutbox, "dead", UndeliveredReasonPrerequisiteExpired},
			{supersededOutbox, "dead", UndeliveredReasonRequestTerminal},
			{deadOutbox, "dead", "river_insert_failed"},
			{finalizeOutbox, "dead", UndeliveredReasonPrerequisiteFailed},
			{blockedOutbox, "pending", ""},
			{releasedOutbox, "pending", ""},
		} {
			status, code := outboxStatusAndCode(t, ctx, admin, check.outbox)
			if status != check.status || code != check.code {
				t.Fatalf("outbox %s = (%s, %q), want (%s, %q)", check.outbox, status, code, check.status, check.code)
			}
		}
		for request, want := range map[string]string{
			failedHead: "canceled", afterExpired: "canceled", afterCanceled: "canceled",
			deadDelivery: "canceled", superseded: "canceled", canceledHead: "canceled",
			blocked: "pending", released: "pending", pendingHead: "pending",
		} {
			if got := workGraphRequestState(t, ctx, admin, request); got != want {
				t.Fatalf("request %s state = %s, want %s", request, got, want)
			}
		}

		// The dead rows stay out of the relay, the released row is delivered,
		// and a second pass is a no-op apart from the level it reports.
		if _, err := relay.Step(ctx, now.Add(time.Second), 10); err != nil {
			t.Fatal(err)
		}
		if status, _ := outboxStatusAndCode(t, ctx, admin, releasedOutbox); status != "delivered" {
			t.Fatalf("released outbox status = %s, want delivered", status)
		}
		if status, _ := outboxStatusAndCode(t, ctx, admin, failedOutbox); status != "dead" {
			t.Fatalf("failed outbox status = %s after a relay step, want dead", status)
		}
		again, err := repair.Step(ctx, now.Add(time.Second), 10)
		if err != nil {
			t.Fatal(err)
		}
		if again.UndeliveredResolutions != nil || again.UndeliveredBlocked != 1 || again.UndeliveredRaceLost != 0 {
			t.Fatalf("second Step() = %+v, want nothing left to resolve", again)
		}
	})

	// A canceled head makes its own dependants unreachable in turn: the chain
	// drains one link per pass.
	t.Run("undelivered: a canceled head drains its chain on the next pass", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		dailyFailed := integrationUUID(6201)
		seedDailyRun(t, ctx, admin, fixture.orgID, dailyFailed, "failed", "failed", nil)
		build, materialize := integrationUUID(6202), integrationUUID(6203)
		seedWorkGraphRequest(t, ctx, admin, fixture.orgID, build, jobcontract.KindWorkGraphBuild, "pending", nil)
		seedWorkGraphRequest(t, ctx, admin, fixture.orgID, materialize, jobcontract.KindInvestmentMaterialize, "pending", nil)
		publishFencedWorkGraph(t, ctx, fixture, jobcontract.KindWorkGraphBuild, build, "daily_metrics_run:"+dailyFailed)
		materializeOutbox := publishFencedWorkGraph(t, ctx, fixture, jobcontract.KindInvestmentMaterialize, materialize,
			"work_graph_execution_request:"+build)

		first, err := repair.Step(ctx, now, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(first.UndeliveredResolutions) != 1 || first.UndeliveredBlocked != 1 {
			t.Fatalf("first Step() = %+v, want the build resolved and the materialize still blocked", first)
		}
		second, err := repair.Step(ctx, now, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(second.UndeliveredResolutions) != 1 || second.UndeliveredResolutions[0].OutboxID != materializeOutbox ||
			second.UndeliveredResolutions[0].Reason != UndeliveredReasonPrerequisiteFailed {
			t.Fatalf("second Step() = %+v, want the materialize resolved as prerequisite_failed", second)
		}
		assertUndeliveredInvariant(t, ctx, admin, now)
	})

	// A fence that lands between the survey and the writes must win: both
	// writes re-prove it, so the request stays pending for the relay.
	t.Run("undelivered: a fence that arrives first is never overridden", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		head := integrationUUID(6301)
		seedDailyRun(t, ctx, admin, fixture.orgID, head, "running", "pending", nil)
		request := integrationUUID(6302)
		seedWorkGraphRequest(t, ctx, admin, fixture.orgID, request, jobcontract.KindWorkGraphBuild, "pending", nil)
		outboxID := publishFencedWorkGraph(t, ctx, fixture, jobcontract.KindWorkGraphBuild, request,
			"daily_metrics_run:"+head)
		ageOutbox(t, ctx, admin, outboxID, now.Add(-DefaultUndeliveredCeiling-time.Hour))
		candidates, _, err := repair.surveyUndelivered(ctx, now, 10)
		if err != nil || len(candidates) != 1 {
			t.Fatalf("survey = %+v, %v; want the expired row", candidates, err)
		}
		markFence(t, ctx, admin, "daily_metrics_run:"+head)
		ids := []string{candidates[0].outboxID}
		canceled, err := repair.returningIDs(ctx, repair.queryDomain, undeliveredCancelRequestsSQL,
			[]string{request}, ids)
		if err != nil || len(canceled) != 0 {
			t.Fatalf("cancel after the fence = %v, %v; want refused", canceled, err)
		}
		dead, err := repair.returningIDs(ctx, repair.queryQueue, undeliveredMarkDeadSQL,
			now, ids, []string{UndeliveredReasonPrerequisiteExpired},
			[]string{undeliveredReasonDetail[UndeliveredReasonPrerequisiteExpired]})
		if err != nil || len(dead) != 0 {
			t.Fatalf("mark dead after the fence = %v, %v; want refused", dead, err)
		}
		if got := workGraphRequestState(t, ctx, admin, request); got != "pending" {
			t.Fatalf("request state = %s, want pending", got)
		}
		if status, _ := outboxStatusAndCode(t, ctx, admin, outboxID); status != "pending" {
			t.Fatalf("outbox status = %s, want pending", status)
		}
	})

	// The blocker, made executable. Without the CHAOS-3997 grants the repair
	// cannot read the domain row, and the operator must be able to tell that
	// from a database outage.
	t.Run("a missing grant reports itself rather than looking unavailable", func(t *testing.T) {
		resetStrandTables(t, ctx, admin)
		now := time.Now().UTC().Truncate(time.Microsecond)
		if _, err := admin.Exec(ctx,
			"REVOKE SELECT ON TABLE public.daily_metrics_partitions FROM "+strandQueueRole); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, err := admin.Exec(ctx,
				"GRANT SELECT ON TABLE public.daily_metrics_partitions TO "+strandQueueRole); err != nil {
				t.Fatal(err)
			}
		}()
		_, err := repair.Step(ctx, now, 10)
		if !errors.Is(err, ErrNotAuthorized) {
			t.Fatalf("Step() error = %v, want ErrNotAuthorized", err)
		}
		if errors.Is(err, ErrUnavailable) {
			t.Fatal("a denied statement must not be reported as an unavailable database")
		}
	})
}

func ptr(value time.Time) *time.Time { return &value }

// seedJobRun writes the execution-state row the repair reads on the domain
// pool. Keyed on (job_kind, idempotency_key) exactly as PostgresIdempotency
// keys it, where idempotency_key is the outbox dedupe_key.
func seedJobRun(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool,
	jobKind, idempotencyKey, orgID, domainID, status string, leaseExpires *time.Time,
) {
	t.Helper()
	var claimToken *string
	if leaseExpires != nil {
		token := integrationUUID(9500)
		claimToken = &token
	}
	// finished_at follows ck_worker_job_run_claim_state from alembic 0052: a
	// 'running' row has a claim and no finish time, every other status has a
	// finish time and no claim. An expired lease is still a lease, so the
	// reclaimable 'running' fixture stays valid.
	var finishedAt *time.Time
	if status != "running" {
		finished := time.Now().UTC().Truncate(time.Microsecond)
		finishedAt = &finished
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO public.worker_job_runs (
			id, job_kind, idempotency_key, org_id, domain_type, domain_id,
			status, claim_token, lease_expires_at, attempt_count,
			started_at, finished_at, created_at, updated_at
		) VALUES ($1, $2, $3, $4, 'daily_metrics_partition', $5, $6, $7, $8, 1,
			statement_timestamp(), $9, statement_timestamp(), statement_timestamp())`,
		integrationUUID(9600), jobKind, idempotencyKey, orgID, domainID,
		status, claimToken, leaseExpires, finishedAt); err != nil {
		t.Fatal(err)
	}
}

// resurrectingDelete reports a successful delete of a job that is no longer
// terminal, which is what River would report if the job had been made runnable
// again between the predicate and the delete.
type resurrectingDelete struct{ id int64 }

func (stub resurrectingDelete) JobDeleteTx(context.Context, pgx.Tx, int64) (*rivertype.JobRow, error) {
	return &rivertype.JobRow{ID: stub.id, State: rivertype.JobStateAvailable}, nil
}

func createStrandRoles(t *testing.T, ctx context.Context, pool *pgxpool.Pool, domainRole, queueRole string) {
	t.Helper()
	for _, statement := range []string{
		"CREATE ROLE " + domainRole + " LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '" + strandDomainPassword + "'",
		"CREATE ROLE " + queueRole + " LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '" + strandQueuePassword + "'",
	} {
		if _, err := pool.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
}

func createStrandSchema(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	// The migrated schema, not a hand copy: daily_metrics_runs / partitions (alembic 0057, 0095 and the
	// permanent-failure state of 0113), work_graph_execution_requests with its terminal-immutability
	// trigger (0060), worker_job_outbox (0046, 0063), worker_job_completion_fences (0063),
	// worker_job_runs (0052) and the run/unit/integration tables the provider-unit shape reads. The
	// first draft of this file invented an org_id column on daily_metrics_partitions that production
	// does not have, so the suite stayed green while the shipped query crash-looped the prod reconciler
	// -- the reason this fixture now is the migrated schema itself.
	//
	// It must run BEFORE ApplyPinnedMigrations: the queue role's SELECT grants on both tables are
	// `to_regclass(...) IS NOT NULL` guarded (internal/storage/river/migrate.go:511-512), so a table
	// created after the migration silently gets no grant at all and the provider-unit shape fails as
	// ErrNotAuthorized for a fixture-ordering reason.
	pgschema.Apply(ctx, t, pool)
}

func resetStrandTables(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	// CASCADE: the migrated schema has tables that reference sync_run_units / sync_runs (chunk
	// checkpoints, effect chunks and snapshots, dispatch outbox, watermarks) and the ledgers; naming
	// every referencing table would couple this fixture to the schema's table list, and this database
	// belongs to the test, so truncating them all is what "reset" means here.
	if _, err := pool.Exec(ctx, `TRUNCATE
		public.worker_job_outbox, public.worker_job_completion_fences,
		public.daily_metrics_partitions, public.daily_metrics_runs,
		public.work_graph_execution_requests, public.worker_job_runs,
		public.sync_run_units, public.sync_runs,
		river.river_job RESTART IDENTITY CASCADE`); err != nil {
		t.Fatal(err)
	}
}

func seedDailyRun(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool,
	orgID, runID, status, finalizationStatus string, finalizationLease *time.Time,
) {
	t.Helper()
	var claimToken *string
	if finalizationLease != nil {
		token := integrationUUID(9700)
		claimToken = &token
	}
	// The generation is derived from the run id so uq_daily_metrics_run_generation
	// can never collide across fixtures that share the org and target day. It is
	// passed as its own parameter rather than reusing $1: a parameter bound to a
	// uuid column in one place and a varchar column in another is exactly the
	// "inconsistent types deduced" parse failure this hotfix documents.
	if _, err := pool.Exec(ctx, `
		INSERT INTO public.daily_metrics_runs (
			id, org_id, target_day, generation, status, finalization_status,
			finalization_claim_token, finalization_lease_expires_at,
			created_at, updated_at
		) VALUES ($1, $2, CURRENT_DATE, $7, $3, $4, $5, $6,
			statement_timestamp(), statement_timestamp())`,
		runID, orgID, status, finalizationStatus, claimToken, finalizationLease,
		runID); err != nil {
		t.Fatal(err)
	}
}

// seedDailyPartition takes no organization: daily_metrics_partitions has no
// org_id column in production, a partition's org is reachable ONLY through its
// run_id foreign key. The first draft of this fixture invented that column,
// which is exactly how the suite stayed green against a schema production does
// not have. The ordinal is assigned as the next free slot for the run, which
// keeps uq_daily_metrics_partition_ordinal satisfied without every caller
// numbering its partitions by hand.
func seedDailyPartition(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool,
	partitionID, runID, status string, leaseExpires *time.Time,
) {
	t.Helper()
	var claimToken *string
	if leaseExpires != nil {
		token := integrationUUID(9000)
		claimToken = &token
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO public.daily_metrics_partitions (
			id, run_id, ordinal, repo_ids, status, claim_token, lease_expires_at,
			created_at, updated_at
		)
		SELECT $1, $2, COALESCE(MAX(sibling.ordinal) + 1, 0), '[]'::json, $3, $4, $5,
			statement_timestamp(), statement_timestamp()
		FROM public.daily_metrics_partitions AS sibling
		WHERE sibling.run_id = $2`,
		partitionID, runID, status, claimToken, leaseExpires); err != nil {
		t.Fatal(err)
	}
}

func seedWorkGraphRequest(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool,
	orgID, requestID, kind, state string, leaseExpires *time.Time,
) {
	t.Helper()
	var claimToken *string
	if state == "running" {
		token := integrationUUID(9001)
		claimToken = &token
	} else {
		leaseExpires = nil
	}
	// scope, llm_concurrency, spend_limit_microunits, correlation_id and
	// idempotency_key are NOT NULL without defaults in alembic 0060, so the
	// fixture must supply them. The idempotency key is kind-prefixed exactly as
	// the work-graph publisher builds its dedupe keys, and stays unique across
	// the cross-kind fixture because the kind is part of it. The request id is
	// passed again as $7 for the text columns rather than reusing $1: a
	// parameter bound to a uuid column in one place and a text column in
	// another is exactly the "inconsistent types deduced" parse failure this
	// hotfix documents.
	if _, err := pool.Exec(ctx, `
		INSERT INTO public.work_graph_execution_requests (
			id, org_id, kind, scope, llm_concurrency, spend_limit_microunits,
			correlation_id, idempotency_key, state, claim_token, lease_expires_at
		) VALUES ($1, $2, $3, '{}'::jsonb, 1, 0, $7, $3 || ':' || $7, $4, $5, $6)`,
		requestID, orgID, kind, state, claimToken, leaseExpires,
		requestID); err != nil {
		t.Fatal(err)
	}
}

// deliverDailyPartition seeds a pending outbox row and drives the real relay
// until it is delivered, so every fixture starts from a delivery the
// production path actually produced rather than one hand-written to match the
// predicate.
func deliverDailyPartition(t *testing.T, ctx context.Context, fixture *strandFixture, partitionID string, now time.Time) string {
	t.Helper()
	return deliverStrandSeed(t, ctx, fixture, now, jobcontract.KindDailyMetricsPartition,
		"metrics.daily_partition:"+partitionID, "daily_metrics_partition", partitionID,
		jobcontract.DailyMetricsPartitionPayload{PartitionID: partitionID})
}

func deliverDailyFinalize(t *testing.T, ctx context.Context, fixture *strandFixture, runID string, now time.Time) string {
	t.Helper()
	return deliverStrandSeed(t, ctx, fixture, now, jobcontract.KindDailyMetricsFinalize,
		"metrics.daily_finalize:"+runID, "daily_metrics_run", runID,
		jobcontract.DailyMetricsFinalizePayload{RunID: runID})
}

func deliverWorkGraphBuild(t *testing.T, ctx context.Context, fixture *strandFixture, requestID string, now time.Time) string {
	t.Helper()
	return deliverStrandSeed(t, ctx, fixture, now, jobcontract.KindWorkGraphBuild,
		"workgraph.build:"+requestID, "work_graph_request", requestID,
		jobcontract.WorkGraphBuildPayload{RequestID: requestID})
}

func deliverStrandSeed(
	t *testing.T, ctx context.Context, fixture *strandFixture, now time.Time,
	kind, dedupeKey, domainType, domainID string, payload any,
) string {
	t.Helper()
	envelope := jobcontract.Envelope{
		ContractVersion: 1,
		CorrelationID:   "strand-integration-" + domainID,
		IdempotencyKey:  dedupeKey,
		OrganizationID:  &fixture.orgID,
		Domain:          jobcontract.DomainLink{Type: domainType, ID: domainID},
		Payload:         payload,
	}
	args, err := jobcontract.MarshalCanonical(envelope)
	if err != nil {
		t.Fatal(err)
	}
	fixture.nextOutbox++
	outboxID := integrationUUID(5000 + fixture.nextOutbox)
	// Queue, priority and max attempts are read from the registry rather than
	// written by hand. The inserter rejects a stored row whose policy differs
	// from its descriptor by even one field, and it does so as a TERMINAL
	// 'policy_rejected' -- so a hand-picked value does not fail loudly, it
	// quietly marks the fixture row dead and leaves the assertions below
	// testing nothing.
	descriptor, ok := fixture.registry.Descriptor(kind)
	if !ok {
		t.Fatalf("no registry descriptor for %s", kind)
	}
	seedOutbox(t, ctx, fixture.admin, outboxSeed{
		ID:          outboxID,
		DedupeKey:   dedupeKey,
		Kind:        kind,
		Version:     1,
		Args:        args,
		PayloadHash: canonicalHash(args),
		Queue:       descriptor.Queue,
		Priority:    descriptor.Priority,
		MaxAttempts: descriptor.MaxAttempts,
		ScheduledAt: now.Add(-time.Minute),
	})
	if _, err := fixture.relay.Step(ctx, now, 10); err != nil {
		t.Fatal(err)
	}
	var status, errorCode, errorDetail string
	if err := fixture.admin.QueryRow(ctx, `
		SELECT status, coalesce(last_error_code, ''), coalesce(last_error_detail, '')
		FROM public.worker_job_outbox WHERE id=$1`, outboxID).
		Scan(&status, &errorCode, &errorDetail); err != nil {
		t.Fatal(err)
	}
	if status != "delivered" {
		t.Fatalf("fixture outbox row is %q (%s: %s), want delivered: the relay did not produce a "+
			"delivery and every assertion below would be vacuous", status, errorCode, errorDetail)
	}
	return outboxID
}

// syncStrandUnitSpec is the domain half of the provider-unit strand: the run
// and unit states that decide whether the repair may act at all.
type syncStrandUnitSpec struct {
	runStatus  string
	unitStatus string
	attempts   int
	leased     bool
	now        time.Time
}

// seedSyncStrandUnit writes one sync_runs + sync_run_units pair, plus the
// integration rows they reference. The integration rows are written once and
// left alone by resetStrandTables' TRUNCATE, so this is idempotent across
// subtests.
//
// The unit id is a v4 UUID from integrationUUID, which matters: the shape's
// join casts the envelope's domain id to uuid behind a
// '^[0-9a-f]{8}-...-[1-5]...-[89ab]...$' format guard rather than casting
// unit.id to text, because a text cast is not sargable against the primary key
// and CHAOS-4092 turned exactly that into a 9.5h crash loop. A fixture id that
// failed the guard would make every assertion here vacuous.
func seedSyncStrandUnit(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, orgID string, spec syncStrandUnitSpec,
) string {
	t.Helper()
	credentialID := integrationUUID(7001)
	integrationID := integrationUUID(7002)
	sourceID := integrationUUID(7003)
	runID := integrationUUID(7004)
	unitID := integrationUUID(7005)
	for _, statement := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO public.integration_credentials (id, org_id, provider, name, is_active, created_at, updated_at)
			VALUES ($1, $2, 'github', 'strand-credential', TRUE, now(), now()) ON CONFLICT DO NOTHING`,
			[]any{credentialID, orgID}},
		{`INSERT INTO public.integrations (id, org_id, provider, name, credential_id, config, is_active, created_at, updated_at)
			VALUES ($1, $2, 'github', 'strand-integration', $3, '{}'::json, TRUE, now(), now())
			ON CONFLICT DO NOTHING`, []any{integrationID, orgID, credentialID}},
		{`INSERT INTO public.integration_sources (id, org_id, integration_id, provider, source_type, external_id, name, full_name,
			metadata, is_enabled, discovered_at, last_seen_at)
			VALUES ($1, $2, $3, 'github', 'repository', 'strand-source', 'strand-source', 'full-chaos/strand-source',
			'{}'::json, TRUE, now(), now())
			ON CONFLICT DO NOTHING`, []any{sourceID, orgID, integrationID}},
		{`INSERT INTO public.sync_runs (
			id, org_id, integration_id, triggered_by, mode, status, total_units, completed_units, failed_units, created_at
		) VALUES ($1, $2, $3, 'test', 'incremental', $4, 1, 0, 0, now())`,
			[]any{runID, orgID, integrationID, spec.runStatus}},
	} {
		if _, err := pool.Exec(ctx, statement.sql, statement.args...); err != nil {
			t.Fatal(err)
		}
	}
	var leaseOwner *string
	var leaseExpires *time.Time
	if spec.leased {
		owner := "strand-fixture-owner"
		expires := spec.now.Add(5 * time.Minute)
		leaseOwner, leaseExpires = &owner, &expires
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO public.sync_run_units (
			id, org_id, sync_run_id, integration_id, source_id, provider, dataset_key,
			cost_class, mode, status, attempts, lease_owner, lease_expires_at,
			created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, 'github', 'repo-metadata', 'light', 'incremental',
			$6, $7, $8, $9, $10, $10)`,
		unitID, orgID, runID, integrationID, sourceID,
		spec.unitStatus, spec.attempts, leaseOwner, leaseExpires, spec.now,
	); err != nil {
		t.Fatal(err)
	}
	return unitID
}

// setJobBudget drives BOTH halves of the disjointness split in one statement:
// the River state and the attempt counter that separates this repair from
// internal/joboutbox.TerminalDeliveryRepair. makeJobTerminal above cannot be
// reused because it never writes `attempt`, and a fixture that leaves attempt
// at its default would silently sit on the wrong side of the boundary while
// looking like it tested the right one.
func setJobBudget(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool,
	jobID int64, state string, attempt int, finalizedAt time.Time,
) {
	t.Helper()
	command, err := pool.Exec(ctx, `
		UPDATE river.river_job
		SET state = $2::river.river_job_state, attempt = $3, finalized_at = $4
		WHERE id = $1`, jobID, state, attempt, finalizedAt)
	if err != nil {
		t.Fatal(err)
	}
	if command.RowsAffected() != 1 {
		t.Fatalf("no River job %d to restate", jobID)
	}
}

// setOutboxAttemptCount drives the OTHER side of the same boundary -- the one
// against syncreconciler.UnreclaimableSweep. attempt_count is the only clock
// that survives a rearm, which is why the split hangs off it; see
// repairStrandedProviderUnitSQL's own comment.
// setJobLastError rewrites the delivery's LAST River error, which is the
// third axis of the disjointness split: TerminalDeliveryRepair matches only
// River's own unhandled-kind rescue sentinel, and a fixture that left the
// error unset would silently test only the states, never the sentinel.
func setJobLastError(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, jobID int64, message string,
) {
	t.Helper()
	command, err := pool.Exec(ctx, `
		UPDATE river.river_job
		SET errors = ARRAY[jsonb_build_object('attempt', attempt, 'error', $2::text)]
		WHERE id = $1`, jobID, message)
	if err != nil {
		t.Fatal(err)
	}
	if command.RowsAffected() != 1 {
		t.Fatalf("no River job %d to restate", jobID)
	}
}

func boolToInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func setOutboxAttemptCount(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, outboxID string, attemptCount int,
) {
	t.Helper()
	command, err := pool.Exec(ctx,
		"UPDATE public.worker_job_outbox SET attempt_count = $2 WHERE id = $1", outboxID, attemptCount)
	if err != nil {
		t.Fatal(err)
	}
	if command.RowsAffected() != 1 {
		t.Fatalf("no outbox row %s to restate", outboxID)
	}
}

func riverJobFor(t *testing.T, ctx context.Context, pool *pgxpool.Pool, outboxID string) int64 {
	t.Helper()
	var jobID *int64
	if err := pool.QueryRow(ctx,
		"SELECT river_job_id FROM public.worker_job_outbox WHERE id=$1", outboxID).Scan(&jobID); err != nil {
		t.Fatal(err)
	}
	if jobID == nil {
		t.Fatal("outbox row carries no River delivery")
	}
	return *jobID
}

func makeJobTerminal(t *testing.T, ctx context.Context, pool *pgxpool.Pool, jobID int64, state string, finalizedAt time.Time) {
	t.Helper()
	command, err := pool.Exec(ctx,
		"UPDATE river.river_job SET state=$2::river.river_job_state, finalized_at=$3 WHERE id=$1",
		jobID, state, finalizedAt)
	if err != nil {
		t.Fatal(err)
	}
	if command.RowsAffected() != 1 {
		t.Fatalf("no River job %d to make terminal", jobID)
	}
}

func setJobState(t *testing.T, ctx context.Context, pool *pgxpool.Pool, jobID int64, state string) {
	t.Helper()
	command, err := pool.Exec(ctx,
		"UPDATE river.river_job SET state=$2::river.river_job_state, finalized_at=NULL WHERE id=$1",
		jobID, state)
	if err != nil {
		t.Fatal(err)
	}
	if command.RowsAffected() != 1 {
		t.Fatalf("no River job %d to restate", jobID)
	}
}

func riverJobExists(t *testing.T, ctx context.Context, pool *pgxpool.Pool, jobID int64) bool {
	t.Helper()
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM river.river_job WHERE id=$1", jobID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count > 0
}

func assertOutboxRearmed(t *testing.T, ctx context.Context, pool *pgxpool.Pool, outboxID string) {
	t.Helper()
	var status, errorCode string
	var riverJobID *int64
	var deliveredAt, claimExpiresAt *time.Time
	if err := pool.QueryRow(ctx, `
		SELECT status, coalesce(last_error_code, ''), river_job_id, delivered_at, claim_expires_at
		FROM public.worker_job_outbox WHERE id=$1`, outboxID).
		Scan(&status, &errorCode, &riverJobID, &deliveredAt, &claimExpiresAt); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || riverJobID != nil || deliveredAt != nil || claimExpiresAt != nil {
		t.Fatalf("rearmed row = status %q, river_job_id %v, delivered_at %v, claim_expires_at %v",
			status, riverJobID, deliveredAt, claimExpiresAt)
	}
	if errorCode != strandRecoveryCode {
		t.Fatalf("rearmed row error code = %q, want %q", errorCode, strandRecoveryCode)
	}
}

func assertOutboxStillDelivered(t *testing.T, ctx context.Context, pool *pgxpool.Pool, outboxID string, jobID int64) {
	t.Helper()
	var status string
	var riverJobID *int64
	if err := pool.QueryRow(ctx,
		"SELECT status, river_job_id FROM public.worker_job_outbox WHERE id=$1", outboxID).
		Scan(&status, &riverJobID); err != nil {
		t.Fatal(err)
	}
	if status != "delivered" || riverJobID == nil || *riverJobID != jobID {
		t.Fatalf("row = status %q, river_job_id %v; want an untouched delivery of job %d",
			status, riverJobID, jobID)
	}
}

// publishFencedWorkGraph writes a work-graph outbox row through the real
// producer, gated on prerequisite (empty for an ungated row), exactly as the
// work-graph request writer does.
func publishFencedWorkGraph(
	t *testing.T, ctx context.Context, fixture *strandFixture, kind, requestID, prerequisite string,
) string {
	t.Helper()
	domainType, payload := "work_graph_request", any(jobcontract.WorkGraphBuildPayload{RequestID: requestID})
	if kind == jobcontract.KindInvestmentMaterialize {
		domainType, payload = "investment_request", jobcontract.InvestmentMaterializePayload{RequestID: requestID}
	}
	return publishFencedSeed(t, ctx, fixture, kind, kind+":"+requestID, domainType, requestID, payload, prerequisite)
}

func publishFencedSeed(
	t *testing.T, ctx context.Context, fixture *strandFixture,
	kind, dedupeKey, domainType, domainID string, payload any, prerequisite string,
) string {
	t.Helper()
	producer, err := NewTransactionProducer(fixture.registry)
	if err != nil {
		t.Fatal(err)
	}
	envelope := jobcontract.Envelope{
		ContractVersion: 1,
		CorrelationID:   "undelivered-integration-" + domainID,
		IdempotencyKey:  dedupeKey,
		OrganizationID:  &fixture.orgID,
		Domain:          jobcontract.DomainLink{Type: domainType, ID: domainID},
		Payload:         payload,
	}
	tx, err := fixture.admin.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if prerequisite == "" {
		err = producer.Publish(ctx, tx, kind, envelope)
	} else {
		err = producer.PublishAfter(ctx, tx, kind, envelope, prerequisite)
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return OutboxRowID(dedupeKey).String()
}

func markFence(t *testing.T, ctx context.Context, pool *pgxpool.Pool, key string) {
	t.Helper()
	if _, err := pool.Exec(ctx,
		"INSERT INTO public.worker_job_completion_fences (completion_key) VALUES ($1)", key); err != nil {
		t.Fatal(err)
	}
}

func ageOutbox(t *testing.T, ctx context.Context, pool *pgxpool.Pool, outboxID string, at time.Time) {
	t.Helper()
	if _, err := pool.Exec(ctx, `
		UPDATE public.worker_job_outbox
		SET created_at = $2, scheduled_at = $2, next_attempt_at = $2, updated_at = $2
		WHERE id = $1`, outboxID, at); err != nil {
		t.Fatal(err)
	}
}

func outboxStatusAndCode(t *testing.T, ctx context.Context, pool *pgxpool.Pool, outboxID string) (string, string) {
	t.Helper()
	var status, code string
	if err := pool.QueryRow(ctx, `
		SELECT status, COALESCE(last_error_code, '') FROM public.worker_job_outbox WHERE id = $1`,
		outboxID).Scan(&status, &code); err != nil {
		t.Fatal(err)
	}
	return status, code
}

func workGraphRequestState(t *testing.T, ctx context.Context, pool *pgxpool.Pool, requestID string) string {
	t.Helper()
	var state string
	if err := pool.QueryRow(ctx,
		"SELECT state FROM public.work_graph_execution_requests WHERE id = $1", requestID).Scan(&state); err != nil {
		t.Fatal(err)
	}
	return state
}

func undeliveredReport(t *testing.T, ctx context.Context, pool *pgxpool.Pool, now time.Time) map[string]int64 {
	t.Helper()
	rows, err := pool.Query(ctx, UndeliveredReportSQL, now.Add(-DefaultUndeliveredCeiling))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	report := map[string]int64{}
	for rows.Next() {
		var kind, reason string
		var count int64
		var oldest time.Time
		if err := rows.Scan(&kind, &reason, &count, &oldest); err != nil {
			t.Fatal(err)
		}
		report[kind+"/"+reason] = count
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return report
}

// assertUndeliveredInvariant reads the invariant straight from the tables
// rather than from the sweep's own result: no work-graph request is pending
// while its outbox row is dead, or while it waits behind an absent fence for
// longer than the ceiling. A running or ambiguous request is owned by its
// lease or the ambiguous-repair contract and is outside the invariant.
func assertUndeliveredInvariant(t *testing.T, ctx context.Context, pool *pgxpool.Pool, now time.Time) {
	t.Helper()
	var violations int
	if err := pool.QueryRow(ctx, `
		SELECT count(*)
		FROM public.work_graph_execution_requests AS request
		JOIN public.worker_job_outbox AS outbox
			ON outbox.args #>> '{domain,id}' = request.id::text
			AND outbox.job_kind = request.kind
		WHERE request.state = 'pending'
			AND outbox.river_job_id IS NULL
			AND (
				outbox.status = 'dead'
				OR (
					outbox.status = 'pending'
					AND outbox.prerequisite_completion_key IS NOT NULL
					AND GREATEST(outbox.created_at, outbox.scheduled_at) <= $1
					AND NOT EXISTS (
						SELECT 1 FROM public.worker_job_completion_fences AS fence
						WHERE fence.completion_key = outbox.prerequisite_completion_key
					)
				)
			)`, now.Add(-DefaultUndeliveredCeiling)).Scan(&violations); err != nil {
		t.Fatal(err)
	}
	if violations != 0 {
		t.Fatalf("%d work-graph requests are pending behind an undeliverable outbox row", violations)
	}
}

// startStaleFinalizeAdmin is a fresh Postgres at the migrated schema with the River tables, as admin.
func startStaleFinalizeAdmin(t *testing.T, ctx context.Context, rolePrefix string) *pgxpool.Pool {
	t.Helper()
	instance, err := containers.StartPostgres(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	admin := openIntegrationPool(t, ctx, instance.URI)
	t.Cleanup(admin.Close)
	createStrandSchema(t, ctx, admin)
	domainRole, err := containers.RoleName(rolePrefix+"_domain", instance)
	if err != nil {
		t.Fatal(err)
	}
	queueRole, err := containers.RoleName(rolePrefix+"_queue", instance)
	if err != nil {
		t.Fatal(err)
	}
	createStrandRoles(t, ctx, admin, domainRole, queueRole)
	if _, err := riverstore.ApplyPinnedMigrations(ctx, admin, riverstore.MigrationOptions{
		Schema: "river", DomainRole: domainRole, QueueRole: queueRole,
	}); err != nil {
		t.Fatal(err)
	}
	return admin
}

// Round 1 P2 (acp P2-2): statement A on Postgres honours the cursor's frozen bound. With a cursor set, a candidate
// written after the bound (and before the cutoff) is NOT read; once the cursor wraps (nil) it is.
func TestStaleFinalizeStatementAHoldsTheCursorBound(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	admin := startStaleFinalizeAdmin(t, ctx, "sfbound")
	now := time.Now().UTC().Truncate(time.Microsecond)
	cutoff := now.Add(-StaleFinalizeHorizon)
	cursorAt, bound := cutoff.Add(-10*time.Hour), cutoff.Add(-5*time.Hour)
	runs := map[string]time.Time{
		"00000000-0000-4000-8000-0000000b0001": cutoff.Add(-8 * time.Hour), // after the cursor, before the bound
		"00000000-0000-4000-8000-0000000b0002": cutoff.Add(-2 * time.Hour), // after the bound, before the cutoff
	}
	day := 0
	for runID, at := range runs {
		day++
		if _, err := admin.Exec(ctx, `
WITH run AS (
    INSERT INTO public.daily_metrics_runs (id, org_id, target_day, generation, status, finalization_status, created_at, updated_at)
    VALUES ($1::uuid, '00000000-0000-4000-8000-0000000b0000'::uuid, DATE '2026-04-01' + $3::int, 'bound:' || $1, 'running', 'pending', $2, $2)
    RETURNING id
)
INSERT INTO public.daily_metrics_partitions (id, run_id, ordinal, repo_ids, status, attempt_count, completed_at, created_at, updated_at)
SELECT gen_random_uuid(), run.id, 0, '[]'::jsonb, 'succeeded', 1, $2, $2, $2 FROM run`, runID, at, day); err != nil {
			t.Fatal(err)
		}
	}
	jobTable := `"river"."river_job"`
	candidatesSQL := fmt.Sprintf(staleFinalizeCandidatesSQLTemplate, jobTable)
	levelsSQL := fmt.Sprintf(staleFinalizeLevelsSQLTemplate, jobTable)
	read := func(cursor *staleFinalizeCursor) []string {
		t.Helper()
		survey := surveyStaleFinalize(ctx, admin.Begin, staleFinalizeBaseExistsSQL, candidatesSQL, levelsSQL, cutoff, 10, cursor)
		if len(survey.failures) != 0 {
			t.Fatalf("survey failures %+v", survey.failures)
		}
		ids := []string{}
		for _, candidate := range survey.candidates {
			ids = append(ids, candidate.runID)
		}
		return ids
	}
	cursor := &staleFinalizeCursor{updatedAt: cursorAt, runID: "00000000-0000-4000-8000-000000000000", bound: bound}
	if got := read(cursor); !reflect.DeepEqual(got, []string{"00000000-0000-4000-8000-0000000b0001"}) {
		t.Fatalf("with the cursor bound: candidates %v, want only the run written before the bound", got)
	}
	if got := read(nil); !reflect.DeepEqual(got, []string{"00000000-0000-4000-8000-0000000b0001", "00000000-0000-4000-8000-0000000b0002"}) {
		t.Fatalf("after the wrap: candidates %v, want both runs, oldest first", got)
	}
}

// seedStaleFinalizeRuns writes base runs (shape D: running, finalize pending, one succeeded partition, all written at
// the given time) with the given ids.
func seedStaleFinalizeRuns(t *testing.T, ctx context.Context, admin *pgxpool.Pool, at time.Time, runIDs ...string) {
	t.Helper()
	for index, runID := range runIDs {
		if _, err := admin.Exec(ctx, `
WITH run AS (
    INSERT INTO public.daily_metrics_runs (id, org_id, target_day, generation, status, finalization_status, created_at, updated_at)
    VALUES ($1::uuid, '00000000-0000-4000-8000-0000000c0000'::uuid, DATE '2025-01-01' + $3::int, 'live-arm:' || $1, 'running', 'pending', $2, $2)
    RETURNING id
)
INSERT INTO public.daily_metrics_partitions (id, run_id, ordinal, repo_ids, status, attempt_count, completed_at, created_at, updated_at)
SELECT gen_random_uuid(), run.id, 0, '[]'::jsonb, 'succeeded', 1, $2, $2, $2 FROM run`, runID, at, index); err != nil {
			t.Fatal(err)
		}
	}
}

// seedRiverFinalizeJob writes one metrics.daily_finalize River job with the given args and state.
func seedRiverFinalizeJob(t *testing.T, ctx context.Context, admin *pgxpool.Pool, args, state string, at time.Time) {
	t.Helper()
	var finalizedAt *time.Time
	if state == "completed" || state == "discarded" || state == "cancelled" {
		finalizedAt = &at
	}
	if _, err := admin.Exec(ctx, `
INSERT INTO river.river_job (args, attempt, created_at, finalized_at, kind, max_attempts, metadata, priority, queue, state, scheduled_at)
VALUES ($1::jsonb, 1, $2, $3, 'metrics.daily_finalize', 4, '{}'::jsonb, 2, 'metrics', $4::river.river_job_state, $2)`,
		args, at, finalizedAt, state); err != nil {
		t.Fatal(err)
	}
}

// pm ruling on #6867 (2): the live-job fragment's River arm, now an uncorrelated IN, answers as the old EXISTS did at
// both use sites -- statement A (AND NOT live) and statement B (CASE WHEN live). A finalize job with no domain id, one
// whose domain id is a JSON number, and one in each excluded state make no run live; a run with a live job is live,
// once, also with two live jobs. Without the IS NOT NULL in the subquery, the no-id job puts a NULL into the set and
// "NOT (run.id IN (...) OR ...)" turns NULL: statement A then drops every candidate.
func TestStaleFinalizeLiveJobArmAnswersAsTheContainmentCheck(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	admin := startStaleFinalizeAdmin(t, ctx, "sflive")
	now := time.Now().UTC().Truncate(time.Microsecond)
	old := now.Add(-72 * time.Hour)
	cutoff := now.Add(-StaleFinalizeHorizon)
	const (
		noJob      = "00000000-0000-4000-8000-0000000c0001"
		completed  = "00000000-0000-4000-8000-0000000c0002"
		discarded  = "00000000-0000-4000-8000-0000000c0003"
		cancelled  = "00000000-0000-4000-8000-0000000c0004"
		live       = "00000000-0000-4000-8000-0000000c0005"
		twoLive    = "00000000-0000-4000-8000-0000000c0006"
		numericIDs = "00000000-0000-4000-8000-0000000c0007"
	)
	seedStaleFinalizeRuns(t, ctx, admin, old, noJob, completed, discarded, cancelled, live, twoLive, numericIDs)
	domain := func(id string) string {
		return `{"domain": {"type": "daily_metrics_run", "id": "` + id + `"}}`
	}
	seedRiverFinalizeJob(t, ctx, admin, `{"domain": {"type": "daily_metrics_run"}}`, "available", old)
	seedRiverFinalizeJob(t, ctx, admin, `{}`, "available", old)
	seedRiverFinalizeJob(t, ctx, admin, `{"domain": {"type": "daily_metrics_run", "id": 7}}`, "available", old)
	seedRiverFinalizeJob(t, ctx, admin, domain(completed), "completed", old)
	seedRiverFinalizeJob(t, ctx, admin, domain(discarded), "discarded", old)
	seedRiverFinalizeJob(t, ctx, admin, domain(cancelled), "cancelled", old)
	seedRiverFinalizeJob(t, ctx, admin, domain(live), "available", old)
	seedRiverFinalizeJob(t, ctx, admin, domain(twoLive), "scheduled", old)
	seedRiverFinalizeJob(t, ctx, admin, domain(twoLive), "retryable", old)

	jobTable := `"river"."river_job"`
	survey := surveyStaleFinalize(ctx, admin.Begin, staleFinalizeBaseExistsSQL,
		fmt.Sprintf(staleFinalizeCandidatesSQLTemplate, jobTable), fmt.Sprintf(staleFinalizeLevelsSQLTemplate, jobTable),
		cutoff, 20, nil)
	if len(survey.failures) != 0 {
		t.Fatalf("survey failures %+v", survey.failures)
	}
	got := map[string]bool{}
	for _, candidate := range survey.candidates {
		got[candidate.runID] = true
	}
	want := map[string]bool{noJob: true, completed: true, discarded: true, cancelled: true, numericIDs: true}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("statement A candidates %v, want %v (every run but the two with a live job)", got, want)
	}
	if survey.levels == nil || *survey.levels != (StaleFinalizeLevels{Live: 2}) {
		t.Fatalf("statement B levels %+v, want Live 2 (one per run with a live job) and nothing else", survey.levels)
	}
}

// At a base of 1000 runs (500 with a live finalize job, 500 with none, so both River arms are evaluated) the plans of
// statements 0, A and B read river_job and daily_metrics_partitions once each: no node on either table runs more than
// once, and every uncorrelated set is a hashed subplan (statement 0: the base's partitions set; A and B: live job,
// recent job, partitions). The fixture is not ANALYZEd, as in the CI run that showed the per-run partitions scan.
func TestStaleFinalizeSurveyReadsRiverJobOnceAtTheCap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	admin := startStaleFinalizeAdmin(t, ctx, "sfonce")
	now := time.Now().UTC().Truncate(time.Microsecond)
	old := now.Add(-72 * time.Hour)
	cutoff := now.Add(-StaleFinalizeHorizon)
	if _, err := admin.Exec(ctx, `
WITH run AS (
    INSERT INTO public.daily_metrics_runs (id, org_id, target_day, generation, status, finalization_status, created_at, updated_at)
    SELECT gen_random_uuid(), '00000000-0000-4000-8000-0000000c1000'::uuid, DATE '2020-01-01' + n, 'live-level:' || n, 'running', 'pending', $1, $1
    FROM generate_series(1, 1000) AS n
    RETURNING id, target_day
), partition AS (
    INSERT INTO public.daily_metrics_partitions (id, run_id, ordinal, repo_ids, status, attempt_count, completed_at, created_at, updated_at)
    SELECT gen_random_uuid(), run.id, 0, '[]'::jsonb, 'succeeded', 1, $1, $1, $1 FROM run
)
INSERT INTO river.river_job (args, attempt, created_at, finalized_at, kind, max_attempts, metadata, priority, queue, state, scheduled_at)
SELECT jsonb_build_object('domain', jsonb_build_object('type', 'daily_metrics_run', 'id', run.id::text)),
       0, $1, NULL, 'metrics.daily_finalize', 4, '{}'::jsonb, 2, 'metrics', 'scheduled', $1 + interval '30 days'
FROM run WHERE run.target_day <= DATE '2020-01-01' + 500`, old); err != nil {
		t.Fatal(err)
	}
	jobTable := `"river"."river_job"`
	for _, statement := range []struct {
		name, query string
		args        []any
		hashed      int
	}{
		{"statement 0", staleFinalizeBaseExistsSQL, []any{cutoff}, 1},
		{"statement A", fmt.Sprintf(staleFinalizeCandidatesSQLTemplate, jobTable), []any{cutoff, 100, nil, nil, nil}, 4},
		{"statement B", fmt.Sprintf(staleFinalizeLevelsSQLTemplate, jobTable), []any{cutoff, staleFinalizeLevelCap + 1}, 4},
	} {
		tx, err := admin.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, staleFinalizeJITOff); err != nil {
			t.Fatal(err)
		}
		var raw []byte
		// VERBOSE: statement B evaluates the live-job arm in a target-list CASE, which only the Output lines show.
		if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE, VERBOSE, FORMAT JSON) "+statement.query, statement.args...).Scan(&raw); err != nil {
			t.Fatalf("EXPLAIN %s: %v", statement.name, err)
		}
		_ = tx.Rollback(ctx)
		var plans []struct {
			Plan explainNode `json:"Plan"`
		}
		if err := json.Unmarshal(raw, &plans); err != nil || len(plans) != 1 {
			t.Fatalf("EXPLAIN %s: %v", statement.name, err)
		}
		var riverNodes, partitionNodes int
		var walk func(node explainNode)
		walk = func(node explainNode) {
			if node.RelationName == "river_job" {
				riverNodes++
				if node.ActualLoops > 1 {
					t.Fatalf("%s reads river_job %.0f times through %s (once per base run):\n%s", statement.name, node.ActualLoops, node.NodeType, raw)
				}
			}
			childIndex := ""
			if len(node.Plans) == 1 {
				childIndex = node.Plans[0].IndexName
			}
			if node.RelationName == "worker_job_outbox" && node.ActualLoops > 1 && !outboxRunProbe(node.NodeType, node.IndexName, node.IndexCond, node.RecheckCond, childIndex) {
				t.Fatalf("%s reads worker_job_outbox %.0f times through %s (once per base run):\n%s", statement.name, node.ActualLoops, node.NodeType, raw)
			}
			if node.RelationName == "daily_metrics_partitions" {
				partitionNodes++
				if node.ActualLoops > 1 && !partitionsRunProbe(node.NodeType, node.IndexCond) {
					t.Fatalf("%s reads daily_metrics_partitions %.0f times through %s (once per base run):\n%s", statement.name, node.ActualLoops, node.NodeType, raw)
				}
			}
			for _, child := range node.Plans {
				walk(child)
			}
		}
		walk(plans[0].Plan)
		if (statement.name != "statement 0" && riverNodes < 2) || partitionNodes == 0 {
			t.Fatalf("%s: %d river_job and %d daily_metrics_partitions nodes, want both River arms and the partitions set:\n%s",
				statement.name, riverNodes, partitionNodes, raw)
		}
		// Both River arms are HASHED subplans: a set larger than work_mem x hash_mem_multiplier falls back to a per-row
		// subplan, which this names before the loops count shows it.
		hashed := map[string]bool{}
		for _, name := range hashedSubPlan.FindAllString(string(raw), -1) {
			hashed[name] = true
		}
		if len(hashed) < statement.hashed {
			t.Fatalf("%s: %d hashed subplans %v, want %d:\n%s", statement.name, len(hashed), hashed, statement.hashed, raw)
		}
	}
}

var hashedSubPlan = regexp.MustCompile(`hashed SubPlan \d+`)

// partitionsRunProbeCond is the no-partitions arm's lookup: an index-only probe keyed on the base run's id. Run once
// per base run it costs one index descent each, not a read of the table, so it is the one per-run partitions node
// allowed. The base check cannot pass as it: it reads updated_at, which no partitions index holds.
var partitionsRunProbeCond = regexp.MustCompile(`^\((partition(_\d+)?\.)?run_id = run\.id\)$`)

func partitionsRunProbe(nodeType, indexCond string) bool {
	return nodeType == "Index Only Scan" && partitionsRunProbeCond.MatchString(indexCond)
}

// outboxRunProbe is the recent arm's outbox lookup: a probe of ix_worker_job_outbox_finalize_domain_id keyed on the
// base run's id (an Index Scan with that Index Cond, or a Bitmap Heap Scan over that index with it as Recheck Cond). It
// reads the run's own finalize rows only. A walk of another outbox index filtered by the run id is not it.
// Either side order: a parameterized qual can print as "(run.id)::text = (args #>> ...)".
var outboxRunProbeCond = regexp.MustCompile(`\((\w+\.)?args #>> '\{domain,id\}'::text\[\]\) = \(run\.id\)::text|\(run\.id\)::text = \((\w+\.)?args #>> '\{domain,id\}'::text\[\]\)`)

func outboxRunProbe(nodeType, indexName, indexCond, recheckCond, childIndex string) bool {
	keyed := outboxRunProbeCond.MatchString
	switch nodeType {
	case "Index Scan", "Index Only Scan":
		return indexName == "ix_worker_job_outbox_finalize_domain_id" && keyed(indexCond)
	case "Bitmap Heap Scan":
		return childIndex == "ix_worker_job_outbox_finalize_domain_id" && keyed(recheckCond)
	}
	return false
}

// explainNode is one node of EXPLAIN (ANALYZE, FORMAT JSON).
type explainNode struct {
	NodeType         string        `json:"Node Type"`
	RelationName     string        `json:"Relation Name"`
	IndexName        string        `json:"Index Name"`
	IndexCond        string        `json:"Index Cond"`
	RecheckCond      string        `json:"Recheck Cond"`
	ActualRows       float64       `json:"Actual Rows"`
	ActualLoops      float64       `json:"Actual Loops"`
	RemovedByFilter  float64       `json:"Rows Removed by Filter"`
	RemovedByRecheck float64       `json:"Rows Removed by Index Recheck"`
	Plans            []explainNode `json:"Plans"`
}

// checkFinalizeStrandSurveyProbes holds the finalize strand survey to keyed probes (pm ruling 2026-11-23, #6850): run
// with real values, every node on worker_job_outbox or river_job carries a key condition and reads at most workBound
// rows (rows + rows removed, times loops); the outbox is reached through ix_worker_job_outbox_finalize_domain_id. The
// control plans it again with that index dropped in a rolled-back transaction: it must then lose the index and go back
// to the River route (a river_job_id probe) or scan the outbox, so the index is what the plan rides on.
func checkFinalizeStrandSurveyProbes(t *testing.T, ctx context.Context, admin *pgxpool.Pool, survey string, now time.Time, workBound float64) {
	t.Helper()
	tx, err := admin.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	explain := func() (string, explainNode) {
		t.Helper()
		var raw []byte
		if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+survey, now.UTC(), 100).Scan(&raw); err != nil {
			t.Fatalf("EXPLAIN the finalize survey: %v", err)
		}
		var plans []struct {
			Plan explainNode `json:"Plan"`
		}
		if err := json.Unmarshal(raw, &plans); err != nil || len(plans) != 1 {
			t.Fatalf("EXPLAIN the finalize survey: %v", err)
		}
		return string(raw), plans[0].Plan
	}
	raw, root := explain()
	nodes := 0
	var walk func(node explainNode)
	walk = func(node explainNode) {
		if node.RelationName == "worker_job_outbox" || node.RelationName == "river_job" {
			nodes++
			keyed := (node.NodeType == "Index Scan" || node.NodeType == "Index Only Scan") && node.IndexCond != "" ||
				node.NodeType == "Bitmap Heap Scan" && node.RecheckCond != ""
			if !keyed {
				t.Fatalf("the finalize survey reads %s through an unkeyed %s:\n%s", node.RelationName, node.NodeType, raw)
			}
			read := (node.ActualRows + node.RemovedByFilter + node.RemovedByRecheck) * node.ActualLoops
			t.Logf("INFO finalize survey %s %s: %.0f rows read over %.0f loops", node.NodeType, node.RelationName, read, node.ActualLoops)
			if read > workBound {
				t.Fatalf("the finalize survey reads %.0f rows of %s through %s, bound %.0f:\n%s", read, node.RelationName, node.NodeType, workBound, raw)
			}
		}
		for _, child := range node.Plans {
			walk(child)
		}
	}
	walk(root)
	if nodes < 2 {
		t.Fatalf("the finalize survey has %d outbox/river_job nodes, want both tables read:\n%s", nodes, raw)
	}
	if !strings.Contains(raw, "ix_worker_job_outbox_finalize_domain_id") {
		t.Fatalf("the finalize survey does not reach the outbox through ix_worker_job_outbox_finalize_domain_id:\n%s", raw)
	}
	if _, err := tx.Exec(ctx, "DROP INDEX public.ix_worker_job_outbox_finalize_domain_id"); err != nil {
		t.Fatal(err)
	}
	control, controlRoot := explain()
	riverRoute, outboxScan := false, false
	var walkControl func(node explainNode)
	walkControl = func(node explainNode) {
		if node.RelationName == "worker_job_outbox" {
			riverRoute = riverRoute || strings.Contains(node.IndexCond, "river_job_id = job.id")
			outboxScan = outboxScan || node.NodeType == "Seq Scan"
		}
		for _, child := range node.Plans {
			walkControl(child)
		}
	}
	walkControl(controlRoot)
	if strings.Contains(control, "ix_worker_job_outbox_finalize_domain_id") || !(riverRoute || outboxScan) {
		t.Fatalf("CONTROL: with the finalize index dropped the survey does not go back to the River route or an "+
			"outbox scan, so this cell cannot tell the index from the plan:\n%s", control)
	}
}

// Recent-arm ruling (a): the River arm of the recent fragment, now an uncorrelated IN, answers as the old correlated
// EXISTS did for every run of a matrix -- no job, a finalize job at created_at exactly the cutoff, one after it, a job
// of another kind with the run's id, and (for every run) a finalize job with no domain id and one whose domain id is
// JSON null -- and never answers NULL, so "NOT (... OR run.id IN (...))" in statement A cannot turn unknown. Then both
// use sites: A's candidates and B's levels.
func TestStaleFinalizeRecentJobArmAnswersAsTheContainmentCheck(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	admin := startStaleFinalizeAdmin(t, ctx, "sfrecent")
	now := time.Now().UTC().Truncate(time.Microsecond)
	old := now.Add(-72 * time.Hour)
	cutoff := now.Add(-StaleFinalizeHorizon)
	const (
		noJob     = "00000000-0000-4000-8000-0000000d0001"
		atCutoff  = "00000000-0000-4000-8000-0000000d0002"
		recent    = "00000000-0000-4000-8000-0000000d0003"
		otherKind = "00000000-0000-4000-8000-0000000d0004"
	)
	seedStaleFinalizeRuns(t, ctx, admin, old, noJob, atCutoff, recent, otherKind)
	domain := func(id string) string {
		return `{"domain": {"type": "daily_metrics_run", "id": "` + id + `"}}`
	}
	seedRiverFinalizeJob(t, ctx, admin, `{"domain": {"type": "daily_metrics_run"}}`, "completed", now)
	seedRiverFinalizeJob(t, ctx, admin, `{"domain": {"type": "daily_metrics_run", "id": null}}`, "completed", now)
	seedRiverFinalizeJob(t, ctx, admin, domain(atCutoff), "completed", cutoff)
	seedRiverFinalizeJob(t, ctx, admin, domain(recent), "completed", now)
	if _, err := admin.Exec(ctx, `
INSERT INTO river.river_job (args, attempt, created_at, finalized_at, kind, max_attempts, metadata, priority, queue, state, scheduled_at)
VALUES ($1::jsonb, 1, $2, $2, 'metrics.daily_partition', 4, '{}'::jsonb, 2, 'metrics', 'completed', $2)`, domain(otherKind), now); err != nil {
		t.Fatal(err)
	}
	const oldArm = `EXISTS (
		SELECT 1 FROM river.river_job AS job
		WHERE job.kind = 'metrics.daily_finalize'
			AND job.args @> jsonb_build_object('domain', jsonb_build_object('id', run.id::text))
			AND job.created_at > $1
	)`
	// The production River arm, cut out of the fragment: "(EXISTS (<outbox>) OR <river arm>)".
	parts := strings.SplitN(fmt.Sprintf(staleFinalizeRecentSQL, `"river"."river_job"`), ") OR ", 2)
	if len(parts) != 2 || !strings.HasPrefix(parts[1], "run.id::text IN (") {
		t.Fatalf("the recent fragment no longer has the shape this cell cuts: %q", parts)
	}
	newArm := strings.TrimSuffix(strings.TrimSpace(parts[1]), ")")
	rows, err := admin.Query(ctx, `SELECT run.id::text, (`+oldArm+`), (`+newArm+`) FROM public.daily_metrics_runs AS run ORDER BY run.id`, cutoff)
	if err != nil {
		t.Fatal(err)
	}
	// A Fatalf inside the loop must not leave the connection busy: the pool's Close in the cleanup would wait forever.
	defer rows.Close()
	wantRecent := map[string]bool{recent: true}
	seen := 0
	for rows.Next() {
		var runID string
		var oldAnswer, newAnswer *bool
		if err := rows.Scan(&runID, &oldAnswer, &newAnswer); err != nil {
			t.Fatal(err)
		}
		seen++
		if oldAnswer == nil || newAnswer == nil {
			t.Fatalf("run %s: old %v new %v, want two non-NULL answers", runID, oldAnswer, newAnswer)
		}
		if *oldAnswer != *newAnswer || *newAnswer != wantRecent[runID] {
			t.Fatalf("run %s: old %v new %v, want both %v", runID, *oldAnswer, *newAnswer, wantRecent[runID])
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil || seen != 4 {
		t.Fatalf("compared %d runs (err %v), want 4", seen, err)
	}

	jobTable := `"river"."river_job"`
	survey := surveyStaleFinalize(ctx, admin.Begin, staleFinalizeBaseExistsSQL,
		fmt.Sprintf(staleFinalizeCandidatesSQLTemplate, jobTable), fmt.Sprintf(staleFinalizeLevelsSQLTemplate, jobTable),
		cutoff, 20, nil)
	if len(survey.failures) != 0 {
		t.Fatalf("survey failures %+v", survey.failures)
	}
	got := map[string]bool{}
	for _, candidate := range survey.candidates {
		got[candidate.runID] = true
	}
	if want := map[string]bool{noJob: true, atCutoff: true, otherKind: true}; !reflect.DeepEqual(got, want) {
		t.Fatalf("statement A candidates %v, want %v (every run but the one with a recent finalize job)", got, want)
	}
	if survey.levels == nil || *survey.levels != (StaleFinalizeLevels{Recent: 1}) {
		t.Fatalf("statement B levels %+v, want Recent 1 and nothing else", survey.levels)
	}
}

// Outbox-arm ruling (b), pm 2026-11-24: the outbox arm of the live-job fragment (an unrelayed row: pending or
// claimed), now an uncorrelated IN, answers as the old correlated EXISTS did for every run of a matrix: pending,
// claimed, delivered, dead, created exactly at the cutoff, created after it, a pending row of another kind, no outbox
// row. The outbox also holds pending and recent finalize rows with no domain id and with a JSON-null one; no answer is
// NULL. Then both use sites: A's candidates and B's levels (the recent arm, still a keyed EXISTS, counts its run).
func TestStaleFinalizeLiveOutboxArmAnswersAsTheCorrelatedCheck(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	admin := startStaleFinalizeAdmin(t, ctx, "sfoutbox")
	now := time.Now().UTC().Truncate(time.Microsecond)
	old := now.Add(-72 * time.Hour)
	cutoff := now.Add(-StaleFinalizeHorizon)
	const (
		pending   = "00000000-0000-4000-8000-000000100001"
		claimed   = "00000000-0000-4000-8000-000000100002"
		delivered = "00000000-0000-4000-8000-000000100003"
		dead      = "00000000-0000-4000-8000-000000100004"
		atCutoff  = "00000000-0000-4000-8000-000000100005"
		recent    = "00000000-0000-4000-8000-000000100006"
		otherKind = "00000000-0000-4000-8000-000000100007"
		noOutbox  = "00000000-0000-4000-8000-000000100008"
	)
	seedStaleFinalizeRuns(t, ctx, admin, old, pending, claimed, delivered, dead, atCutoff, recent, otherKind, noOutbox)
	riverJob := int64(4000000)
	outbox := func(key, kind, args, status string, created time.Time) {
		t.Helper()
		var claimToken, riverJobID any
		var claimedAt, claimExpires, deliveredAt *time.Time
		switch status {
		case "claimed":
			claimToken, claimedAt, claimExpires = "00000000-0000-4000-8000-0000001000ff", &old, &now
		case "delivered":
			riverJob++
			riverJobID, deliveredAt = riverJob, &created
		}
		if _, err := admin.Exec(ctx, `
INSERT INTO public.worker_job_outbox
    (id, dedupe_key, job_kind, contract_version, args, payload_hash, queue, priority, max_attempts, scheduled_at,
     status, claim_token, claimed_at, claim_expires_at, attempt_count, next_attempt_at, river_job_id, delivered_at,
     created_at, updated_at)
VALUES (gen_random_uuid(), $1, $2, 1, $3::json, 'sha256:' || repeat('0', 64), 'metrics', 2, 4, $4, $5, $6::uuid, $7, $8, 1, $4,
        $9, $10, $4, $4)`,
			key, kind, args, created, status, claimToken, claimedAt, claimExpires, riverJobID, deliveredAt); err != nil {
			t.Fatal(err)
		}
	}
	domain := func(id string) string {
		return `{"contract_version": 1, "domain": {"type": "daily_metrics_run", "id": "` + id + `"}}`
	}
	const finalize = "metrics.daily_finalize"
	outbox("outbox-arm:pending", finalize, domain(pending), "pending", old)
	outbox("outbox-arm:claimed", finalize, domain(claimed), "claimed", old)
	outbox("outbox-arm:delivered", finalize, domain(delivered), "delivered", old)
	outbox("outbox-arm:dead", finalize, domain(dead), "dead", old)
	outbox("outbox-arm:at-cutoff", finalize, domain(atCutoff), "delivered", cutoff)
	outbox("outbox-arm:recent", finalize, domain(recent), "delivered", now.Add(-time.Hour))
	outbox("outbox-arm:other-kind", "metrics.daily_partition", domain(otherKind), "pending", now.Add(-time.Hour))
	noID := `{"contract_version": 1, "domain": {"type": "daily_metrics_run"}}`
	nullID := `{"contract_version": 1, "domain": {"type": "daily_metrics_run", "id": null}}`
	outbox("outbox-arm:pending-no-id", finalize, noID, "pending", old)
	outbox("outbox-arm:pending-null-id", finalize, nullID, "pending", old)
	outbox("outbox-arm:recent-no-id", finalize, noID, "delivered", now.Add(-time.Hour))
	outbox("outbox-arm:recent-null-id", finalize, nullID, "delivered", now.Add(-time.Hour))

	const oldLive = `EXISTS (
		SELECT 1 FROM public.worker_job_outbox AS outbox
		WHERE outbox.job_kind = 'metrics.daily_finalize'
			AND outbox.args #>> '{domain,id}' = run.id::text
			AND outbox.status IN ('pending', 'claimed')
	)`
	// The production outbox arm, cut out of its fragment: "(<River IN> OR <outbox IN>)".
	jobTable := `"river"."river_job"`
	live := strings.SplitN(fmt.Sprintf(staleFinalizeLiveJobSQL, jobTable), ") OR ", 2)
	if len(live) != 2 {
		t.Fatalf("the live fragment no longer has two arms: %q", live)
	}
	newLive := strings.TrimSuffix(strings.TrimSpace(live[1]), ")")
	if !strings.HasPrefix(newLive, "run.id::text IN (") || !strings.Contains(newLive, "public.worker_job_outbox") {
		t.Fatalf("the live fragment's outbox arm is not the uncorrelated set this cell compares: %q", newLive)
	}
	rows, err := admin.Query(ctx, `SELECT run.id::text, (`+oldLive+`), (`+newLive+`) FROM public.daily_metrics_runs AS run ORDER BY run.id`)
	if err != nil {
		t.Fatal(err)
	}
	// A Fatalf inside the loop must not leave the connection busy: the pool's Close in the cleanup would wait forever.
	defer rows.Close()
	wantLive := map[string]bool{pending: true, claimed: true}
	seen := 0
	for rows.Next() {
		var runID string
		var oldL, newL *bool
		if err := rows.Scan(&runID, &oldL, &newL); err != nil {
			t.Fatal(err)
		}
		seen++
		if oldL == nil || newL == nil {
			t.Fatalf("run %s: live old %v new %v, want two non-NULL answers", runID, oldL, newL)
		}
		if *oldL != *newL || *newL != wantLive[runID] {
			t.Fatalf("run %s: live old %v new %v, want both %v", runID, *oldL, *newL, wantLive[runID])
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil || seen != 8 {
		t.Fatalf("compared %d runs (err %v), want 8", seen, err)
	}

	survey := surveyStaleFinalize(ctx, admin.Begin, staleFinalizeBaseExistsSQL,
		fmt.Sprintf(staleFinalizeCandidatesSQLTemplate, jobTable), fmt.Sprintf(staleFinalizeLevelsSQLTemplate, jobTable),
		cutoff, 20, nil)
	if len(survey.failures) != 0 {
		t.Fatalf("survey failures %+v", survey.failures)
	}
	got := map[string]bool{}
	for _, candidate := range survey.candidates {
		got[candidate.runID] = true
	}
	// delivered, dead and at-cutoff rows point at River ids no river_job row has, so they are not the strand shape.
	if want := map[string]bool{delivered: true, dead: true, atCutoff: true, otherKind: true, noOutbox: true}; !reflect.DeepEqual(got, want) {
		t.Fatalf("statement A candidates %v, want %v", got, want)
	}
	if survey.levels == nil || *survey.levels != (StaleFinalizeLevels{Live: 2, Recent: 1}) {
		t.Fatalf("statement B levels %+v, want Live 2 and Recent 1 and nothing else", survey.levels)
	}
}

// Strand-shape ruling (a), pm 2026-11-24: the strand-shape fragment, now an uncorrelated IN over the delivered finalize
// rows whose River job still exists, answers as the old correlated EXISTS did for every run of a matrix -- a delivered
// finalize row with its River job; one whose River job is gone; a pending finalize row; a delivered row of another kind
// with a River job; no outbox row -- and never answers NULL, though the outbox also holds delivered finalize rows with a
// River job and no domain id or a JSON-null one. Then both use sites: A's candidates and B's levels.
func TestStaleFinalizeStrandShapeArmAnswersAsTheCorrelatedCheck(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	admin := startStaleFinalizeAdmin(t, ctx, "sfstrand")
	now := time.Now().UTC().Truncate(time.Microsecond)
	old := now.Add(-72 * time.Hour)
	cutoff := now.Add(-StaleFinalizeHorizon)
	const (
		strand       = "00000000-0000-4000-8000-0000000f0001"
		riverGone    = "00000000-0000-4000-8000-0000000f0002"
		notDelivered = "00000000-0000-4000-8000-0000000f0003"
		otherKind    = "00000000-0000-4000-8000-0000000f0004"
		noOutbox     = "00000000-0000-4000-8000-0000000f0005"
	)
	seedStaleFinalizeRuns(t, ctx, admin, old, strand, riverGone, notDelivered, otherKind, noOutbox)
	job := func(args string) int64 {
		t.Helper()
		var id int64
		if err := admin.QueryRow(ctx, `
INSERT INTO river.river_job (args, attempt, created_at, finalized_at, kind, max_attempts, metadata, priority, queue, state, scheduled_at)
VALUES ($1::jsonb, 1, $2, $2, 'metrics.daily_finalize', 4, '{}'::jsonb, 2, 'metrics', 'completed', $2) RETURNING id`, args, old).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	outbox := func(key, kind, args, status string, riverJobID *int64) {
		t.Helper()
		var deliveredAt *time.Time
		if status == "delivered" {
			deliveredAt = &old
		}
		if _, err := admin.Exec(ctx, `
INSERT INTO public.worker_job_outbox
    (id, dedupe_key, job_kind, contract_version, args, payload_hash, queue, priority, max_attempts, scheduled_at,
     status, attempt_count, next_attempt_at, river_job_id, delivered_at, created_at, updated_at)
VALUES (gen_random_uuid(), $1, $2, 1, $3::json, 'sha256:' || repeat('0', 64), 'metrics', 2, 4, $4, $5, 1, $4, $6, $7, $4, $4)`,
			key, kind, args, old, status, riverJobID, deliveredAt); err != nil {
			t.Fatal(err)
		}
	}
	domain := func(id string) string {
		return `{"contract_version": 1, "domain": {"type": "daily_metrics_run", "id": "` + id + `"}}`
	}
	strandJob, otherJob := job(domain(strand)), job(`{"domain": {"type": "daily_metrics_run"}}`)
	gone := int64(987654321)
	outbox("strand-arm:strand", "metrics.daily_finalize", domain(strand), "delivered", &strandJob)
	outbox("strand-arm:gone", "metrics.daily_finalize", domain(riverGone), "delivered", &gone)
	outbox("strand-arm:pending", "metrics.daily_finalize", domain(notDelivered), "pending", nil)
	outbox("strand-arm:other-kind", "metrics.daily_partition", domain(otherKind), "delivered", &otherJob)
	noID, nullID := job(`{"domain": {"type": "daily_metrics_run"}}`), job(`{"domain": {"type": "daily_metrics_run"}}`)
	outbox("strand-arm:no-id", "metrics.daily_finalize", `{"contract_version": 1, "domain": {"type": "daily_metrics_run"}}`, "delivered", &noID)
	outbox("strand-arm:null-id", "metrics.daily_finalize", `{"contract_version": 1, "domain": {"type": "daily_metrics_run", "id": null}}`, "delivered", &nullID)

	const oldArm = `EXISTS (
		SELECT 1 FROM public.worker_job_outbox AS outbox
		JOIN river.river_job AS job ON job.id = outbox.river_job_id
		WHERE outbox.job_kind = 'metrics.daily_finalize'
			AND outbox.status = 'delivered'
			AND outbox.args #>> '{domain,id}' = run.id::text
	)`
	newArm := fmt.Sprintf(staleFinalizeStrandShapeSQL, `"river"."river_job"`)
	if !strings.HasPrefix(newArm, "run.id::text IN (") {
		t.Fatalf("the strand-shape fragment is not the uncorrelated set this cell compares: %q", newArm)
	}
	rows, err := admin.Query(ctx, `SELECT run.id::text, (`+oldArm+`), (`+newArm+`) FROM public.daily_metrics_runs AS run ORDER BY run.id`)
	if err != nil {
		t.Fatal(err)
	}
	// A Fatalf inside the loop must not leave the connection busy: the pool's Close in the cleanup would wait forever.
	defer rows.Close()
	seen := 0
	for rows.Next() {
		var runID string
		var oldAnswer, newAnswer *bool
		if err := rows.Scan(&runID, &oldAnswer, &newAnswer); err != nil {
			t.Fatal(err)
		}
		seen++
		if oldAnswer == nil || newAnswer == nil {
			t.Fatalf("run %s: old %v new %v, want two non-NULL answers", runID, oldAnswer, newAnswer)
		}
		if want := runID == strand; *oldAnswer != *newAnswer || *newAnswer != want {
			t.Fatalf("run %s: old %v new %v, want both %v", runID, *oldAnswer, *newAnswer, want)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil || seen != 5 {
		t.Fatalf("compared %d runs (err %v), want 5", seen, err)
	}

	jobTable := `"river"."river_job"`
	survey := surveyStaleFinalize(ctx, admin.Begin, staleFinalizeBaseExistsSQL,
		fmt.Sprintf(staleFinalizeCandidatesSQLTemplate, jobTable), fmt.Sprintf(staleFinalizeLevelsSQLTemplate, jobTable),
		cutoff, 20, nil)
	if len(survey.failures) != 0 {
		t.Fatalf("survey failures %+v", survey.failures)
	}
	got := map[string]bool{}
	for _, candidate := range survey.candidates {
		got[candidate.runID] = true
	}
	if want := map[string]bool{riverGone: true, otherKind: true, noOutbox: true}; !reflect.DeepEqual(got, want) {
		t.Fatalf("statement A candidates %v, want %v (the strand run and the run with an unrelayed row are refused)", got, want)
	}
	if survey.levels == nil || *survey.levels != (StaleFinalizeLevels{Live: 1, StrandShape: 1}) {
		t.Fatalf("statement B levels %+v, want Live 1 and StrandShape 1 and nothing else", survey.levels)
	}
}

// The base fragment's partition check is an uncorrelated set, `run.id NOT IN (SELECT partition.run_id ... WHERE
// status <> 'succeeded' OR updated_at > $1)`, read once per statement. It answers as the old correlated NOT EXISTS for
// every run of a matrix -- every partition succeeded and old; one partition not succeeded; one updated exactly at the
// cutoff; one updated after it; no partition; two partitions, one succeeded and old and one pending -- never NULL. Then
// the use sites: statement 0, A's candidates and B's levels. The partition columns are NOT NULL, so the
// `partition.run_id IS NOT NULL` guard in the set is an equivalent mutant today: no cell kills it.
func TestStaleFinalizeBasePartitionArmAnswersAsTheCorrelatedCheck(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	admin := startStaleFinalizeAdmin(t, ctx, "sfbase")
	now := time.Now().UTC().Truncate(time.Microsecond)
	old := now.Add(-72 * time.Hour)
	cutoff := now.Add(-StaleFinalizeHorizon)
	const (
		allOld        = "00000000-0000-4000-8000-0000000e0001"
		notSucceeded  = "00000000-0000-4000-8000-0000000e0002"
		atCutoff      = "00000000-0000-4000-8000-0000000e0003"
		afterCutoff   = "00000000-0000-4000-8000-0000000e0004"
		noPartition   = "00000000-0000-4000-8000-0000000e0005"
		twoPartitions = "00000000-0000-4000-8000-0000000e0006"
	)
	for index, runID := range []string{allOld, notSucceeded, atCutoff, afterCutoff, noPartition, twoPartitions} {
		if _, err := admin.Exec(ctx, `
INSERT INTO public.daily_metrics_runs (id, org_id, target_day, generation, status, finalization_status, created_at, updated_at)
VALUES ($1::uuid, '00000000-0000-4000-8000-0000000e0000'::uuid, DATE '2025-06-01' + $3::int, 'base-arm:' || $1, 'running', 'pending', $2, $2)`,
			runID, old, index); err != nil {
			t.Fatal(err)
		}
	}
	partition := func(runID string, ordinal int, status string, at time.Time) {
		t.Helper()
		if _, err := admin.Exec(ctx, `
INSERT INTO public.daily_metrics_partitions (id, run_id, ordinal, repo_ids, status, attempt_count, completed_at, created_at, updated_at)
VALUES (gen_random_uuid(), $1::uuid, $2, '[]'::jsonb, $3, 1, $4, $4, $4)`, runID, ordinal, status, at); err != nil {
			t.Fatal(err)
		}
	}
	partition(allOld, 0, "succeeded", old)
	partition(notSucceeded, 0, "pending", old)
	partition(atCutoff, 0, "succeeded", cutoff)
	partition(afterCutoff, 0, "succeeded", now.Add(-time.Hour))
	partition(twoPartitions, 0, "succeeded", old)
	partition(twoPartitions, 1, "pending", old)

	const oldArm = `NOT EXISTS (
		SELECT 1 FROM public.daily_metrics_partitions AS partition
		WHERE partition.run_id = run.id
			AND (partition.status <> 'succeeded' OR partition.updated_at > $1)
	)`
	// The production partition check, cut out of the base fragment: "... AND run.updated_at <= $1\n\tAND <check>".
	parts := strings.SplitN(staleFinalizeBaseSQL, "AND run.updated_at <= $1\n\tAND ", 2)
	if len(parts) != 2 || !strings.HasPrefix(parts[1], "run.id NOT IN (") {
		t.Fatalf("the base fragment does not end in the uncorrelated partition set this cell compares: %q", staleFinalizeBaseSQL)
	}
	newArm := parts[1]
	rows, err := admin.Query(ctx, `SELECT run.id::text, (`+oldArm+`), (`+newArm+`) FROM public.daily_metrics_runs AS run ORDER BY run.id`, cutoff)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	inBase := map[string]bool{allOld: true, atCutoff: true, noPartition: true}
	seen := 0
	for rows.Next() {
		var runID string
		var oldAnswer, newAnswer *bool
		if err := rows.Scan(&runID, &oldAnswer, &newAnswer); err != nil {
			t.Fatal(err)
		}
		seen++
		if oldAnswer == nil || newAnswer == nil {
			t.Fatalf("run %s: old %v new %v, want two non-NULL answers", runID, oldAnswer, newAnswer)
		}
		if *oldAnswer != *newAnswer || *newAnswer != inBase[runID] {
			t.Fatalf("run %s: old %v new %v, want both %v", runID, *oldAnswer, *newAnswer, inBase[runID])
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil || seen != 6 {
		t.Fatalf("compared %d runs (err %v), want 6", seen, err)
	}

	var exists bool
	if err := admin.QueryRow(ctx, staleFinalizeBaseExistsSQL, cutoff).Scan(&exists); err != nil || !exists {
		t.Fatalf("statement 0 = %v (err %v), want true: three runs are in the base", exists, err)
	}
	jobTable := `"river"."river_job"`
	survey := surveyStaleFinalize(ctx, admin.Begin, staleFinalizeBaseExistsSQL,
		fmt.Sprintf(staleFinalizeCandidatesSQLTemplate, jobTable), fmt.Sprintf(staleFinalizeLevelsSQLTemplate, jobTable),
		cutoff, 20, nil)
	if len(survey.failures) != 0 {
		t.Fatalf("survey failures %+v", survey.failures)
	}
	got := map[string]bool{}
	for _, candidate := range survey.candidates {
		got[candidate.runID] = true
	}
	if want := map[string]bool{allOld: true, atCutoff: true}; !reflect.DeepEqual(got, want) {
		t.Fatalf("statement A candidates %v, want %v", got, want)
	}
	if survey.levels == nil || *survey.levels != (StaleFinalizeLevels{NoPartitions: 1}) {
		t.Fatalf("statement B levels %+v, want NoPartitions 1 and nothing else", survey.levels)
	}
}
