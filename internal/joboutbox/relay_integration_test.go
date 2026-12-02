//go:build integration

package joboutbox

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/full-chaos/dev-health-ops/internal/jobcontract"
	"github.com/full-chaos/dev-health-ops/internal/jobroute"
	"github.com/full-chaos/dev-health-ops/internal/jobruntime"
	"github.com/full-chaos/dev-health-ops/internal/platform/health"
	riverstore "github.com/full-chaos/dev-health-ops/internal/storage/river"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/containers"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgschema"
	"github.com/full-chaos/dev-health-ops/internal/testsupport/pgseed"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
)

const (
	outboxDomainPassword = "outbox_domain_password"
	outboxQueuePassword  = "outbox_queue_password"
)

type relayRouteNoQuiescer struct{}

func (relayRouteNoQuiescer) Quiesce(context.Context, string) error { return nil }

type failingRiverClient struct {
	err          error
	beforeReturn func()
}

func (client failingRiverClient) InsertTx(
	context.Context,
	pgx.Tx,
	river.JobArgs,
	*river.InsertOpts,
) (*rivertype.JobInsertResult, error) {
	if client.beforeReturn != nil {
		client.beforeReturn()
	}
	return nil, client.err
}

func TestGenericOutboxLiveFailureInjectionMatrix(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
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

	adminPool := openIntegrationPool(t, ctx, instance.URI)
	defer adminPool.Close()
	createOutboxSchema(t, ctx, adminPool)
	// CREATE ROLE is cluster-scoped, not database-scoped -- a scratch
	// database does not isolate it (CHAOS-4661). Deriving both role names
	// from this call's own database identity is what makes two successive
	// runs, and two concurrent lanes, collision-free.
	outboxDomainRole, err := containers.RoleName("outbox_domain_runtime", instance)
	if err != nil {
		t.Fatal(err)
	}
	defer containers.DropRole(adminPool, outboxDomainRole, t.Logf)
	outboxQueueRole, err := containers.RoleName("outbox_queue_runtime", instance)
	if err != nil {
		t.Fatal(err)
	}
	defer containers.DropRole(adminPool, outboxQueueRole, t.Logf)
	createOutboxRoles(t, ctx, adminPool, outboxDomainRole, outboxQueueRole)
	if _, err := riverstore.ApplyPinnedMigrations(ctx, adminPool, riverstore.MigrationOptions{
		Schema:     "river",
		DomainRole: outboxDomainRole,
		QueueRole:  outboxQueueRole,
	}); err != nil {
		t.Fatal(err)
	}
	queueURI := integrationRoleURI(t, instance.URI, outboxQueueRole, outboxQueuePassword)
	queuePool := openIntegrationPool(t, ctx, queueURI)
	defer queuePool.Close()
	productionRegistry, err := jobruntime.Load(filepath.Join("..", "..", "contracts", "jobs", "v1"))
	if err != nil {
		t.Fatal(err)
	}
	// CHAOS-3033 (PR #1292, ee2141eca) moved every checked-in job kind except
	// sync.provider_unit to state go_default / route river; provider_unit
	// stayed the sole canary at river_canary for a time. CHAOS-5320: the
	// Celery dispatch plane is gone fleet-wide (prod Celery stopped
	// 2026-08-19), so celery is no longer a resolvable rollback route
	// ANYWHERE -- every kind below celeryRemovedKinds moved from
	// go_default/river/celery to celery_removed/river/none in that same
	// change (3 kinds -- sync-coverage refresh, team-repo-ownership-derivation,
	// work-item-attribution -- were already there, born native with no Celery
	// predecessor at all). sync.provider_unit's own canary graduated to the
	// same celery_removed/river/none shape once its Go handler
	// (internal/jobs/providerunit) covered every provider/dataset pair the
	// checked-in matrix lists -- it is no longer the one deliberate exception
	// in this loop. This loop is a drift tripwire: it asserts the *current*
	// checked-in policy shape, not the pre-cutover all-celery baseline, so a
	// future accidental state/route edit in migration-state.json still fails
	// loudly here.
	celeryRemovedKinds := map[string]bool{
		jobcontract.KindSyncProviderUnit:             true,
		jobcontract.KindSyncCoverageRefresh:          true,
		jobcontract.KindTeamRepoOwnershipDerivation:  true,
		jobcontract.KindRemainingWorkItemAttribution: true,
		jobcontract.KindDimensionFold:                true,
		jobcontract.KindLLMBudgetStaleReservations:   true,
		jobcontract.KindProviderOAuthRevocations:     true,
		jobcontract.KindExternalPushExpirySweep:      true,
		jobcontract.KindInvestmentMaterialize:        true,
		jobcontract.KindDailyMetricsDispatch:         true,
		jobcontract.KindDailyMetricsFinalize:         true,
		jobcontract.KindDailyMetricsPartition:        true,
		jobcontract.KindRemainingCapacity:            true,
		jobcontract.KindRemainingComplexity:          true,
		jobcontract.KindRemainingDORA:                true,
		jobcontract.KindRemainingMembership:          true,
		jobcontract.KindRemainingRecommendations:     true,
		jobcontract.KindRemainingReleaseImpact:       true,
		jobcontract.KindBillingNotification:          true,
		jobcontract.KindWebhookDelivery:              true,
		jobcontract.KindReportExecuteOnDemand:        true,
		jobcontract.KindReportExecuteScheduled:       true,
		jobcontract.KindTeamAutoimport:               true,
		jobcontract.KindHeartbeat:                    true,
		jobcontract.KindRetentionCleanup:             true,
		jobcontract.KindWorkGraphBuild:               true,
	}
	for _, descriptor := range productionRegistry.Descriptors() {
		if celeryRemovedKinds[descriptor.Kind] {
			if descriptor.Route != "river" || descriptor.MigrationState != "celery_removed" || descriptor.RollbackRoute != "none" || !descriptor.Executable() {
				t.Fatalf("%s celery_removed policy drifted: %#v", descriptor.Kind, descriptor)
			}
			continue
		}
		if descriptor.Route != "river" || descriptor.MigrationState != "go_default" || descriptor.RollbackRoute != "celery" || !descriptor.Executable() {
			t.Fatalf("checked-in production route drifted from post-cutover go_default/river policy: %#v", descriptor)
		}
	}
	registry := integrationRouteRegistry(productionRegistry, map[string]string{
		jobcontract.KindHeartbeat:        "river",
		jobcontract.KindRetentionCleanup: "river",
	})
	repository, err := NewRepository(queuePool)
	if err != nil {
		t.Fatal(err)
	}
	inserter, err := NewRiverInserter(queuePool, "river", registry)
	if err != nil {
		t.Fatal(err)
	}

	// CHAOS-4429 (codex review finding, round 4, live proof team-lead
	// required before merge): a missing grant on the CORE outbox claim
	// table must report ErrNotAuthorized, not ErrUnavailable, from the real
	// Repository -- and ReconcilerLoop must still treat it as fatal
	// (Errors() fires), unlike a transient ErrUnavailable which it now
	// absorbs and retries. This is the exact regression class codex caught
	// in round 3 (strand_repair.go only), reproduced end to end against a
	// real, migrated Postgres and a real role/grant posture, not a fake.
	t.Run("a missing grant on the outbox table reports itself rather than looking unavailable, and ReconcilerLoop treats it as fatal", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)

		// Repository-level proof first, independent of the loop: the claim
		// path itself must classify the denial correctly.
		if _, err := adminPool.Exec(ctx,
			"REVOKE SELECT, UPDATE ON TABLE public.worker_job_outbox FROM "+outboxQueueRole); err != nil {
			t.Fatal(err)
		}
		revoked := true
		restoreGrant := func() {
			if !revoked {
				return
			}
			if _, err := adminPool.Exec(context.Background(),
				"GRANT SELECT, UPDATE ON TABLE public.worker_job_outbox TO "+outboxQueueRole); err != nil {
				t.Error(err)
				return
			}
			revoked = false
		}
		defer restoreGrant()

		_, claimErr := repository.ClaimDue(ctx, now, 10, 30*time.Second)
		if !errors.Is(claimErr, ErrNotAuthorized) {
			t.Fatalf("ClaimDue() error = %v, want ErrNotAuthorized", claimErr)
		}
		if errors.Is(claimErr, ErrUnavailable) {
			t.Fatal("a denied statement must not be reported as an unavailable database")
		}

		restoreGrant()

		// End-to-end proof: a REAL ReconcilerLoop, backed by this same
		// repository, must surface the denial on Errors() (the fatal path)
		// once it reappears mid-run -- not absorb it as a retry-safe blip.
		loopRelay, err := NewRelay(repository, inserter, DefaultRelayConfig())
		if err != nil {
			t.Fatal(err)
		}
		loopRegistry := health.NewRegistry(time.Second)
		if err := (health.Gate{Registry: loopRegistry}).Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		loop, err := NewReconcilerLoop(loopRelay, ReconcilerLoopConfig{
			PollInterval: 50 * time.Millisecond,
			Limit:        7,
			Registry:     loopRegistry,
		})
		if err != nil {
			t.Fatal(err)
		}
		loopCtx, loopCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer loopCancel()
		if err := loop.Start(loopCtx); err != nil {
			t.Fatalf("Start() with an intact grant should succeed: %v", err)
		}
		defer func() {
			shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer shutdownCancel()
			_ = loop.Shutdown(shutdownCtx)
		}()

		if _, err := adminPool.Exec(ctx,
			"REVOKE SELECT, UPDATE ON TABLE public.worker_job_outbox FROM "+outboxQueueRole); err != nil {
			t.Fatal(err)
		}
		revoked = true
		defer restoreGrant()

		select {
		case fatal := <-loop.Errors():
			if !errors.Is(fatal, ErrNotAuthorized) {
				t.Fatalf("Errors() = %v, want it to wrap ErrNotAuthorized", fatal)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("ReconcilerLoop did not surface ErrNotAuthorized as fatal within 10s of the grant being revoked")
		}
	})

	t.Run("prerequisite fences do not consume relay attempts", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		seed := normalSeed(1, now)
		seedOutbox(t, ctx, adminPool, seed)
		const completionKey = "daily_metrics_run:00000000-0000-4000-8000-000000000099"
		if _, err := adminPool.Exec(ctx, `
UPDATE public.worker_job_outbox
SET prerequisite_completion_key = $1
WHERE id = $2::uuid`, completionKey, seed.ID); err != nil {
			t.Fatal(err)
		}
		claims, err := repository.ClaimDue(ctx, now, 10, 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if len(claims) != 0 {
			t.Fatalf("blocked successor claims=%d want=0", len(claims))
		}
		var attempts int
		if err := adminPool.QueryRow(ctx, `
SELECT attempt_count FROM public.worker_job_outbox WHERE id=$1::uuid`, seed.ID).Scan(&attempts); err != nil {
			t.Fatal(err)
		}
		if attempts != 0 {
			t.Fatalf("blocked successor attempts=%d want=0", attempts)
		}
		if _, err := adminPool.Exec(ctx, `
INSERT INTO public.worker_job_completion_fences (completion_key) VALUES ($1)`, completionKey); err != nil {
			t.Fatal(err)
		}
		claims, err = repository.ClaimDue(ctx, now, 10, 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if len(claims) != 1 || claims[0].ID != seed.ID {
			t.Fatalf("released claims=%#v", claims)
		}
	})

	t.Run("concurrent claimers never overlap", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		for index := 1; index <= 20; index++ {
			seedOutbox(t, ctx, adminPool, normalSeed(index, now))
		}
		var wait sync.WaitGroup
		wait.Add(2)
		results := make(chan []Claim, 2)
		for range 2 {
			go func() {
				defer wait.Done()
				claims, claimErr := repository.ClaimDue(ctx, now, 20, 30*time.Second)
				if claimErr != nil {
					t.Errorf("ClaimDue(): %v", claimErr)
				}
				results <- claims
			}()
		}
		wait.Wait()
		close(results)
		seen := map[string]string{}
		for claims := range results {
			for _, claim := range claims {
				if prior, duplicate := seen[claim.ID]; duplicate {
					t.Fatalf("row claimed twice with tokens %s and %s", prior, claim.ClaimToken)
				}
				seen[claim.ID] = claim.ClaimToken
			}
		}
		if len(seen) != 20 {
			t.Fatalf("claimed %d rows, want 20", len(seen))
		}
	})

	t.Run("claim-only crash expires and stale owner cannot mark", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		seedOutbox(t, ctx, adminPool, normalSeed(30, now))
		first := claimOne(t, ctx, repository, now, 2*time.Second)
		if claims, err := repository.ClaimDue(ctx, now.Add(time.Second), 1, 2*time.Second); err != nil || len(claims) != 0 {
			t.Fatalf("unexpired claim was reclaimed: %#v %v", claims, err)
		}
		second := claimOne(t, ctx, repository, now.Add(3*time.Second), 2*time.Second)
		if second.ClaimToken == first.ClaimToken || second.AttemptCount != 2 {
			t.Fatalf("expired lease did not create a fresh attempt: %#v", second)
		}
		if _, err := repository.Dispatch(ctx, first, now.Add(3*time.Second), inserter.Insert); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("stale Dispatch() error = %v", err)
		}
		if _, err := repository.Dispatch(ctx, second, now.Add(3*time.Second), inserter.Insert); err != nil {
			t.Fatal(err)
		}
		assertCounts(t, ctx, adminPool, statusDelivered, 1, 1)
	})

	t.Run("dispatch cannot commit after its lease expires", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		seedOutbox(t, ctx, adminPool, normalSeed(35, now))
		claim := claimOne(t, ctx, repository, now, time.Second)
		slowInsert := func(ctx context.Context, tx pgx.Tx, row Row) (int64, error) {
			time.Sleep(1100 * time.Millisecond)
			return inserter.Insert(ctx, tx, row)
		}
		if _, err := repository.Dispatch(ctx, claim, now, slowInsert); !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("expired in-flight Dispatch() error = %v", err)
		}
		assertCounts(t, ctx, adminPool, statusClaimed, 1, 0)
	})

	for _, crash := range []struct {
		name   string
		faults repositoryFaults
	}{
		{name: "after insert before mark", faults: repositoryFaults{afterInsert: injectedFault}},
		{name: "after mark before commit", faults: repositoryFaults{afterMark: injectedFault}},
	} {
		t.Run(crash.name+" rolls back both sides and reclaims", func(t *testing.T) {
			resetOutboxTables(t, ctx, adminPool)
			now := time.Now().UTC().Truncate(time.Microsecond)
			seedOutbox(t, ctx, adminPool, normalSeed(40, now))
			claim := claimOne(t, ctx, repository, now, 2*time.Second)
			faulting := &Repository{pool: queuePool, faults: crash.faults}
			if _, err := faulting.Dispatch(ctx, claim, now, inserter.Insert); !errors.Is(err, errInjectedCrash) {
				t.Fatalf("faulting Dispatch() error = %v", err)
			}
			assertCounts(t, ctx, adminPool, statusClaimed, 1, 0)
			reclaimed := claimOne(t, ctx, repository, now.Add(3*time.Second), 2*time.Second)
			if _, err := repository.Dispatch(ctx, reclaimed, now.Add(3*time.Second), inserter.Insert); err != nil {
				t.Fatal(err)
			}
			assertCounts(t, ctx, adminPool, statusDelivered, 1, 1)
		})
	}

	t.Run("commit-before-ack crash is already converged", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		seedOutbox(t, ctx, adminPool, normalSeed(50, now))
		claim := claimOne(t, ctx, repository, now, 2*time.Second)
		faulting := &Repository{pool: queuePool, faults: repositoryFaults{afterCommit: injectedFault}}
		if _, err := faulting.Dispatch(ctx, claim, now, inserter.Insert); !errors.Is(err, errInjectedCrash) {
			t.Fatalf("post-commit Dispatch() error = %v", err)
		}
		assertCounts(t, ctx, adminPool, statusDelivered, 1, 1)
		claims, err := repository.ClaimDue(ctx, now.Add(10*time.Second), 1, 2*time.Second)
		if err != nil || len(claims) != 0 {
			t.Fatalf("delivered row became claimable: %#v %v", claims, err)
		}
	})

	t.Run("duplicate retry verifies and reuses one River job", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		seed := normalSeed(60, now)
		seedOutbox(t, ctx, adminPool, seed)
		first := claimOne(t, ctx, repository, now, 2*time.Second)
		jobID, err := repository.Dispatch(ctx, first, now, inserter.Insert)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := adminPool.Exec(ctx, `
			UPDATE public.worker_job_outbox
			SET status='pending', river_job_id=NULL, delivered_at=NULL,
				claim_token=NULL, claimed_at=NULL, claim_expires_at=NULL,
				next_attempt_at=$2, updated_at=$2
			WHERE id=$1`, seed.ID, now.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		second := claimOne(t, ctx, repository, now.Add(time.Second), 2*time.Second)
		duplicateID, err := repository.Dispatch(ctx, second, now.Add(time.Second), inserter.Insert)
		if err != nil {
			t.Fatal(err)
		}
		if duplicateID != jobID {
			t.Fatalf("duplicate insert returned job %d, want %d", duplicateID, jobID)
		}
		assertCounts(t, ctx, adminPool, statusDelivered, 1, 1)
	})

	t.Run("existing unique job with different outbox identity fails closed", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		firstSeed := normalSeed(70, now)
		seedOutbox(t, ctx, adminPool, firstSeed)
		first := claimOne(t, ctx, repository, now, 2*time.Second)
		if _, err := repository.Dispatch(ctx, first, now, inserter.Insert); err != nil {
			t.Fatal(err)
		}
		if _, err := adminPool.Exec(ctx, "DELETE FROM public.worker_job_outbox WHERE id=$1", firstSeed.ID); err != nil {
			t.Fatal(err)
		}
		secondSeed := firstSeed
		secondSeed.ID = integrationUUID(71)
		seedOutbox(t, ctx, adminPool, secondSeed)
		relay, err := NewRelay(repository, inserter, DefaultRelayConfig())
		if err != nil {
			t.Fatal(err)
		}
		result, err := relay.Step(ctx, now.Add(time.Second), 1)
		if err != nil || result.Dead != 1 {
			t.Fatalf("Step() = %#v, %v", result, err)
		}
		assertCounts(t, ctx, adminPool, statusDead, 1, 1)
	})

	t.Run("unknown kind and version become redacted terminal rows", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		unknown := normalSeed(80, now)
		unknown.Kind = "secret.unknown"
		seedOutbox(t, ctx, adminPool, unknown)
		version := normalSeed(81, now)
		version.Version = 99
		seedOutbox(t, ctx, adminPool, version)
		relay, err := NewRelay(repository, inserter, DefaultRelayConfig())
		if err != nil {
			t.Fatal(err)
		}
		result, err := relay.Step(ctx, now, 10)
		if err != nil || result.Dead != 2 {
			t.Fatalf("Step() = %#v, %v", result, err)
		}
		// Every dead row is named with its reason, so the loop can log one
		// line per drop instead of only moving a counter.
		if len(result.DeadDeliveries) != 2 {
			t.Fatalf("DeadDeliveries = %#v, want both terminalized rows", result.DeadDeliveries)
		}
		named := map[string]DeadDelivery{}
		for _, dead := range result.DeadDeliveries {
			named[dead.OutboxID] = dead
		}
		for _, seed := range []outboxSeed{unknown, version} {
			if dead := named[seed.ID]; dead.Reason != "contract_rejected" || dead.JobKind != seed.Kind || dead.Attempts != 1 {
				t.Fatalf("DeadDeliveries[%s] = %#v, want contract_rejected for kind %q after 1 attempt", seed.ID, dead, seed.Kind)
			}
		}
		assertErrorEvidence(t, ctx, adminPool, "contract_rejected", "stored job contract was rejected")
	})

	t.Run("celery-deferred known kind defers rows but terminalizes unknown rows", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		deferred := normalSeed(85, now)
		seedOutbox(t, ctx, adminPool, deferred)
		unknown := normalSeed(86, now)
		unknown.Kind = "secret.unknown"
		seedOutbox(t, ctx, adminPool, unknown)

		// Post-CHAOS-3033 the checked-in registry has zero celery-routed
		// known kinds (see the drift tripwire above), so exercise "deferred
		// known kind stays pending" against an explicit celery override
		// instead of an incidentally-still-celery production kind.
		deferredRegistry := integrationRouteRegistry(productionRegistry, map[string]string{
			jobcontract.KindHeartbeat: "celery",
		})
		deferredInserter, err := NewRiverInserter(queuePool, "river", deferredRegistry)
		if err != nil {
			t.Fatal(err)
		}
		relay, err := NewRelay(repository, deferredInserter, DefaultRelayConfig())
		if err != nil {
			t.Fatal(err)
		}
		result, err := relay.Step(ctx, now, 10)
		if err != nil || result.Claimed != 1 || result.Dead != 1 || result.Delivered != 0 {
			t.Fatalf("Step() = %#v, %v", result, err)
		}
		assertOutboxStatus(t, ctx, adminPool, deferred.ID, statusPending, 0)
		assertOutboxStatus(t, ctx, adminPool, unknown.ID, statusDead, 1)
	})

	t.Run("celery rollback never reclaims an expired River claim", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		deferred := normalSeed(96, now)
		seedOutbox(t, ctx, adminPool, deferred)
		claim := claimOne(t, ctx, repository, now, time.Second)

		// Same rationale as above: force this known kind back onto celery so
		// the relay's claim-exclusion behavior for a deferred kind is still
		// exercised even though production no longer defers any kind itself.
		deferredRegistry := integrationRouteRegistry(productionRegistry, map[string]string{
			jobcontract.KindHeartbeat: "celery",
		})
		deferredInserter, err := NewRiverInserter(queuePool, "river", deferredRegistry)
		if err != nil {
			t.Fatal(err)
		}
		relay, err := NewRelay(repository, deferredInserter, DefaultRelayConfig())
		if err != nil {
			t.Fatal(err)
		}
		result, err := relay.Step(ctx, now.Add(2*time.Second), 1)
		// StepResult carries a []RetiredKindObservation field (CHAOS-4438),
		// which makes the struct non-comparable with == / != -- reflect.
		// DeepEqual is the replacement, not a per-field rewrite, since a
		// future field addition would otherwise need this assertion updated
		// by hand every time.
		if err != nil || !reflect.DeepEqual(result, StepResult{}) {
			t.Fatalf("Step() = %#v, %v", result, err)
		}

		var status, claimToken string
		var attempts int
		if err := adminPool.QueryRow(ctx, `
			SELECT status, attempt_count, claim_token::text
			FROM public.worker_job_outbox WHERE id=$1`, deferred.ID).
			Scan(&status, &attempts, &claimToken); err != nil {
			t.Fatal(err)
		}
		if status != statusClaimed || attempts != 1 || claimToken != claim.ClaimToken {
			t.Fatalf("deferred expired claim changed: status=%s attempts=%d claim=%s", status, attempts, claimToken)
		}
	})

	for routeIndex, route := range []string{"shadow", "river_canary", "river"} {
		t.Run("relay claims executable "+route+" route", func(t *testing.T) {
			resetOutboxTables(t, ctx, adminPool)
			now := time.Now().UTC().Truncate(time.Microsecond)
			seed := normalSeed(87+routeIndex, now)
			seedOutbox(t, ctx, adminPool, seed)
			routeRegistry := integrationRouteRegistry(productionRegistry, map[string]string{
				jobcontract.KindHeartbeat: route,
			})
			routeInserter, err := NewRiverInserter(queuePool, "river", routeRegistry)
			if err != nil {
				t.Fatal(err)
			}
			relay, err := NewRelay(repository, routeInserter, DefaultRelayConfig())
			if err != nil {
				t.Fatal(err)
			}
			result, err := relay.Step(ctx, now, 1)
			if err != nil || result.Claimed != 1 || result.Delivered != 1 {
				t.Fatalf("Step() = %#v, %v", result, err)
			}
			assertOutboxStatus(t, ctx, adminPool, seed.ID, statusDelivered, 1)
		})
	}

	t.Run("relay leaves known celery rows pending while executable and unknown rows converge", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		executable := normalSeed(82, now)
		seedOutbox(t, ctx, adminPool, executable)
		deferred := normalSeed(83, now)
		deferred.Kind = jobcontract.KindRetentionCleanup
		deferred.Queue = "retention"
		deferred.Priority = 3
		deferred.MaxAttempts = 3
		seedOutbox(t, ctx, adminPool, deferred)
		unknown := normalSeed(84, now)
		unknown.Kind = "secret.unknown"
		seedOutbox(t, ctx, adminPool, unknown)

		// Post-CHAOS-3033 retention_cleanup is already go_default/river in
		// production, so it must be forced back onto celery here for the
		// "known but deferred" arm of this scenario to still exist.
		mixedRegistry := integrationRouteRegistry(productionRegistry, map[string]string{
			jobcontract.KindHeartbeat:        "river",
			jobcontract.KindRetentionCleanup: "celery",
		})
		mixedInserter, err := NewRiverInserter(queuePool, "river", mixedRegistry)
		if err != nil {
			t.Fatal(err)
		}
		relay, err := NewRelay(repository, mixedInserter, DefaultRelayConfig())
		if err != nil {
			t.Fatal(err)
		}
		result, err := relay.Step(ctx, now, 10)
		if err != nil || result.Claimed != 2 || result.Delivered != 1 || result.Dead != 1 {
			t.Fatalf("Step() = %#v, %v", result, err)
		}

		var status string
		var attempts int
		var claimToken, errorCode *string
		if err := adminPool.QueryRow(ctx, `
			SELECT status, attempt_count, claim_token::text, last_error_code
			FROM public.worker_job_outbox WHERE id=$1`, deferred.ID).
			Scan(&status, &attempts, &claimToken, &errorCode); err != nil {
			t.Fatal(err)
		}
		if status != statusPending || attempts != 0 || claimToken != nil || errorCode != nil {
			t.Fatalf("deferred celery row was mutated: status=%s attempts=%d claim=%v error=%v",
				status, attempts, claimToken, errorCode)
		}
		assertOutboxStatus(t, ctx, adminPool, executable.ID, statusDelivered, 1)
		assertOutboxStatus(t, ctx, adminPool, unknown.ID, statusDead, 1)
	})

	t.Run("one paused route holds only its own kind while other kinds relay", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		for _, descriptor := range registry.Descriptors() {
			if _, err := adminPool.Exec(ctx, `
				INSERT INTO public.worker_job_routes (job_kind, transport, paused, generation, updated_at)
				VALUES ($1, $2, FALSE, 1, $3)
				ON CONFLICT (job_kind) DO UPDATE SET transport = $2, paused = FALSE, generation = 1, updated_at = $3`,
				descriptor.Kind, descriptor.Route, now); err != nil {
				t.Fatal(err)
			}
		}
		t.Cleanup(func() {
			if _, err := adminPool.Exec(context.Background(),
				`UPDATE public.worker_job_routes SET paused = FALSE WHERE job_kind = $1`,
				jobcontract.KindRetentionCleanup); err != nil {
				t.Errorf("unpause route: %v", err)
			}
		})
		if _, err := adminPool.Exec(ctx,
			`UPDATE public.worker_job_routes SET paused = TRUE WHERE job_kind = $1`,
			jobcontract.KindRetentionCleanup); err != nil {
			t.Fatal(err)
		}
		other := normalSeed(85, now)
		seedOutbox(t, ctx, adminPool, other)
		held := normalSeed(86, now)
		held.Kind = jobcontract.KindRetentionCleanup
		held.Queue = "retention"
		held.Priority = 3
		held.MaxAttempts = 3
		seedOutbox(t, ctx, adminPool, held)

		controller, err := jobroute.NewController(adminPool, registry, relayRouteNoQuiescer{})
		if err != nil {
			t.Fatal(err)
		}
		inserter, err := NewRiverInserter(queuePool, "river", registry)
		if err != nil {
			t.Fatal(err)
		}
		relay, err := NewRelayWithRoutes(repository, inserter, controller, DefaultRelayConfig())
		if err != nil {
			t.Fatal(err)
		}
		result, err := relay.Step(ctx, now, 10)
		if err != nil || result.Claimed != 1 || result.Delivered != 1 || result.PausedKinds != 1 {
			t.Fatalf("Step() = %#v, %v; want the unpaused kind relayed in the same step", result, err)
		}
		assertOutboxStatus(t, ctx, adminPool, other.ID, statusDelivered, 1)
		assertOutboxStatus(t, ctx, adminPool, held.ID, statusPending, 0)
	})

	t.Run("driver error is never persisted or returned", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		seedOutbox(t, ctx, adminPool, normalSeed(90, now))
		secret := "postgres://queue:super-secret@example.invalid/app"
		failingInserter := &RiverInserter{
			client:   failingRiverClient{err: errors.New(secret)},
			registry: registry,
		}
		relay, err := NewRelay(repository, failingInserter, DefaultRelayConfig())
		if err != nil {
			t.Fatal(err)
		}
		result, err := relay.Step(ctx, now, 1)
		if err != nil || result.Retried != 1 || strings.Contains(fmt.Sprint(err), secret) {
			t.Fatalf("Step() = %#v, %v", result, err)
		}
		assertErrorEvidence(t, ctx, adminPool, "river_insert_failed", "queue insertion failed")
		var stored string
		if err := adminPool.QueryRow(ctx, "SELECT last_error_detail FROM public.worker_job_outbox").Scan(&stored); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(stored, "secret") || strings.Contains(stored, "postgres://") {
			t.Fatalf("stored error leaked driver value: %q", stored)
		}
	})

	t.Run("failure evidence persistence outage is fatal", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		seedOutbox(t, ctx, adminPool, normalSeed(95, now))
		stepCtx, cancelStep := context.WithCancel(ctx)
		failingInserter := &RiverInserter{
			client: failingRiverClient{
				err:          errors.New("driver unavailable"),
				beforeReturn: cancelStep,
			},
			registry: registry,
		}
		relay, err := NewRelay(repository, failingInserter, DefaultRelayConfig())
		if err != nil {
			t.Fatal(err)
		}
		result, err := relay.Step(stepCtx, now, 1)
		if !errors.Is(err, ErrUnavailable) || result.Claimed != 1 || result.LeaseLost != 0 || result.Retried != 0 {
			t.Fatalf("Step() = %#v, %v", result, err)
		}
	})

	t.Run("terminal retention is bounded", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		var retainedOutboxID string
		for index := 100; index < 103; index++ {
			seed := normalSeed(index, now)
			seedOutbox(t, ctx, adminPool, seed)
			if index == 102 {
				retainedOutboxID = seed.ID
			}
			claim := claimOne(t, ctx, repository, now, 2*time.Second)
			if _, err := repository.Dispatch(ctx, claim, now, inserter.Insert); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := adminPool.Exec(ctx, `
			UPDATE public.worker_job_outbox
			SET delivered_at=$1, updated_at=$1
			WHERE status='delivered'`, now.Add(-48*time.Hour)); err != nil {
			t.Fatal(err)
		}
		for index := 100; index < 103; index++ {
			key := fmt.Sprintf(
				"daily_metrics_run:00000000-0000-4000-8000-%012d",
				index,
			)
			if _, err := adminPool.Exec(ctx, `
INSERT INTO public.worker_job_completion_fences (completion_key, completed_at)
VALUES ($1, $2)`, key, now.Add(-48*time.Hour)); err != nil {
				t.Fatal(err)
			}
			if index == 102 {
				if _, err := adminPool.Exec(ctx, `
UPDATE public.worker_job_outbox
SET prerequisite_completion_key=$1
WHERE id=$2::uuid`, key, retainedOutboxID); err != nil {
					t.Fatal(err)
				}
			}
		}
		deleted, err := repository.DeleteTerminalBefore(ctx, now.Add(-24*time.Hour), 2)
		if err != nil || deleted != 2 {
			t.Fatalf("DeleteTerminalBefore() = %d, %v", deleted, err)
		}
		assertCounts(t, ctx, adminPool, statusDelivered, 1, 3)
		var fences int
		if err := adminPool.QueryRow(ctx, `
SELECT count(*) FROM public.worker_job_completion_fences`).Scan(&fences); err != nil {
			t.Fatal(err)
		}
		if fences != 1 {
			t.Fatalf("retained completion fences=%d want=1", fences)
		}
	})

	t.Run("dead retention keeps minimal abandonment evidence", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Microsecond)
		seed := normalSeed(103, now)
		seedOutbox(t, ctx, adminPool, seed)
		claim := claimOne(t, ctx, repository, now, 30*time.Second)
		if err := repository.recordFailure(
			ctx, claim, now, failureContract, 4, now.Add(time.Minute),
		); err != nil {
			t.Fatal(err)
		}
		if _, err := adminPool.Exec(ctx, `
UPDATE public.worker_job_outbox SET updated_at=$2 WHERE id=$1::uuid`,
			seed.ID, now.Add(-48*time.Hour)); err != nil {
			t.Fatal(err)
		}

		deleted, err := repository.DeleteTerminalBefore(ctx, now.Add(-24*time.Hour), 10)
		if err != nil || deleted != 1 {
			t.Fatalf("DeleteTerminalBefore() = %d, %v", deleted, err)
		}
		assertCounts(t, ctx, adminPool, statusDead, 0, 0)

		var kind string
		var abandonedAt time.Time
		var attempts int
		var code *string
		if err := adminPool.QueryRow(ctx, `
SELECT job_kind, abandoned_at, attempt_count, last_error_code
FROM public.worker_job_delivery_abandonments
WHERE dedupe_key=$1`, seed.DedupeKey).Scan(
			&kind, &abandonedAt, &attempts, &code,
		); err != nil {
			t.Fatal(err)
		}
		if kind != seed.Kind || !abandonedAt.Equal(now.Add(-48*time.Hour)) || attempts != 1 ||
			code == nil || *code != "contract_rejected" {
			t.Fatalf(
				"abandonment = kind %q at %s attempts %d code %v",
				kind, abandonedAt, attempts, code,
			)
		}

		// Retention is retry-safe if the full row reappears after the fact: the
		// first terminal evidence stays authoritative and the duplicate row can
		// still be retired without mutating that evidence.
		seedOutbox(t, ctx, adminPool, seed)
		claim = claimOne(t, ctx, repository, now, 30*time.Second)
		if err := repository.recordFailure(
			ctx, claim, now, failurePolicy, 4, now.Add(time.Minute),
		); err != nil {
			t.Fatal(err)
		}
		if _, err := adminPool.Exec(ctx, `
UPDATE public.worker_job_outbox SET updated_at=$2 WHERE id=$1::uuid`,
			seed.ID, now.Add(-24*time.Hour)); err != nil {
			t.Fatal(err)
		}
		deleted, err = repository.DeleteTerminalBefore(ctx, now.Add(-time.Hour), 10)
		if err != nil || deleted != 1 {
			t.Fatalf("idempotent DeleteTerminalBefore() = %d, %v", deleted, err)
		}
		var evidenceCount int
		var retainedAt time.Time
		var retainedCode *string
		if err := adminPool.QueryRow(ctx, `
SELECT count(*), min(abandoned_at), min(last_error_code)
FROM public.worker_job_delivery_abandonments
WHERE dedupe_key=$1`, seed.DedupeKey).Scan(
			&evidenceCount, &retainedAt, &retainedCode,
		); err != nil {
			t.Fatal(err)
		}
		if evidenceCount != 1 || !retainedAt.Equal(now.Add(-48*time.Hour)) ||
			retainedCode == nil || *retainedCode != "contract_rejected" {
			t.Fatalf(
				"retained abandonment changed: count %d at %s code %v",
				evidenceCount, retainedAt, retainedCode,
			)
		}
	})

	t.Run("discarded provider delivery is rearmed once for an active due unit", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		// Dispatch validates leases against PostgreSQL statement_timestamp(), so
		// this lifecycle fixture must be anchored to the executing database day.
		now := time.Now().UTC().Truncate(time.Second)
		seed := providerUnitSeed(104, integrationUUID(4104), now)
		seedProviderUnitDomain(t, ctx, adminPool, seed, "dispatching", "running", now.Add(-time.Hour))
		seedOutbox(t, ctx, adminPool, seed.outbox)

		claim := claimOne(t, ctx, repository, now, 30*time.Second)
		firstJobID, err := repository.Dispatch(ctx, claim, now, inserter.Insert)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := adminPool.Exec(ctx, `
			UPDATE river.river_job
			SET state = 'discarded', attempt = 1, max_attempts = 5,
				unique_states = B'11111111',
				finalized_at = $2::timestamptz,
				errors = ARRAY[jsonb_build_object(
					'at', $2::timestamptz, 'attempt', 1,
					'error', 'Stuck job rescued by JobRescuer', 'trace', ''
				)]
			WHERE id = $1`, firstJobID, now.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}

		results := make(chan TerminalDeliveryRepairResult, 2)
		errorsByReplica := make(chan error, 2)
		var replicas sync.WaitGroup
		for range 2 {
			repair, repairErr := NewTerminalDeliveryRepair(queuePool, "river")
			if repairErr != nil {
				t.Fatal(repairErr)
			}
			replicas.Add(1)
			go func() {
				defer replicas.Done()
				result, stepErr := repair.Step(ctx, now.Add(2*time.Minute), 10)
				results <- result
				errorsByReplica <- stepErr
			}()
		}
		replicas.Wait()
		close(results)
		close(errorsByReplica)
		for stepErr := range errorsByReplica {
			if stepErr != nil {
				t.Fatal(stepErr)
			}
		}
		var recoveredTotal int
		for result := range results {
			recoveredTotal += result.Recovered
		}
		if recoveredTotal != 1 {
			t.Fatalf("replica recovery total=%d want=1", recoveredTotal)
		}

		repair, err := NewTerminalDeliveryRepair(queuePool, "river")
		if err != nil {
			t.Fatal(err)
		}
		relay, err := NewRelayWithRoutesAndRecovery(
			repository,
			inserter,
			fakeRouteResolver{route: "river"},
			repair,
			DefaultRelayConfig(),
		)
		if err != nil {
			t.Fatal(err)
		}
		delivery, err := relay.Step(ctx, now.Add(2*time.Minute), 10)
		if err != nil {
			t.Fatal(err)
		}
		if delivery.Recovered != 0 || delivery.Claimed != 1 || delivery.Delivered != 1 {
			t.Fatalf("delivery Step() = %#v", delivery)
		}
		var secondJobID int64
		if err := adminPool.QueryRow(ctx, `
			SELECT river_job_id FROM public.worker_job_outbox
			WHERE id = $1`, seed.outbox.ID).Scan(&secondJobID); err != nil {
			t.Fatal(err)
		}
		if secondJobID == firstJobID {
			t.Fatalf("replacement reused terminal River job %d", firstJobID)
		}
		assertOutboxStatus(t, ctx, adminPool, seed.outbox.ID, statusDelivered, 2)

		again, err := repair.Step(ctx, now.Add(3*time.Minute), 10)
		if err != nil || again.Recovered != 0 {
			t.Fatalf("second repair Step() = %#v, %v", again, err)
		}
		var jobs int
		if err := adminPool.QueryRow(ctx, `
			SELECT count(*) FROM river.river_job
			WHERE kind = $1`, jobcontract.KindSyncProviderUnit).Scan(&jobs); err != nil {
			t.Fatal(err)
		}
		if jobs != 1 {
			t.Fatalf("provider River jobs=%d want=1", jobs)
		}

		if _, err := adminPool.Exec(ctx, `
			UPDATE river.river_job
			SET state = 'discarded', attempt = 1, max_attempts = 5,
				finalized_at = $2::timestamptz,
				errors = ARRAY[jsonb_build_object(
					'at', $2::timestamptz, 'attempt', 1,
					'error', 'Stuck job rescued by JobRescuer', 'trace', ''
				)]
			WHERE id = $1`, secondJobID, now.Add(4*time.Minute)); err != nil {
			t.Fatal(err)
		}
		if _, err := adminPool.Exec(ctx, `
			UPDATE public.sync_run_units SET status = 'success'
			WHERE id = $1`, seed.unitID); err != nil {
			t.Fatal(err)
		}
		terminalUnit, err := repair.Step(ctx, now.Add(5*time.Minute), 10)
		if err != nil || terminalUnit.Recovered != 0 {
			t.Fatalf("terminal unit repair Step() = %#v, %v", terminalUnit, err)
		}
		if _, err := adminPool.Exec(ctx, `
			UPDATE public.sync_run_units SET status = 'dispatching'
			WHERE id = $1`, seed.unitID); err != nil {
			t.Fatal(err)
		}
		if _, err := adminPool.Exec(ctx, `
			UPDATE public.sync_runs SET status = 'failed'
			WHERE id = $1`, seed.runID); err != nil {
			t.Fatal(err)
		}
		terminalRun, err := repair.Step(ctx, now.Add(6*time.Minute), 10)
		if err != nil || terminalRun.Recovered != 0 {
			t.Fatalf("terminal run repair Step() = %#v, %v", terminalRun, err)
		}
		if _, err := adminPool.Exec(ctx, `
			UPDATE public.sync_runs SET status = 'running' WHERE id = $1`, seed.runID); err != nil {
			t.Fatal(err)
		}
		if _, err := adminPool.Exec(ctx, `
			UPDATE river.river_job
			SET errors = ARRAY[jsonb_build_object(
				'at', $2::timestamptz, 'attempt', 1,
				'error', 'provider request permanently rejected', 'trace', ''
			)]
			WHERE id = $1`, secondJobID, now.Add(7*time.Minute)); err != nil {
			t.Fatal(err)
		}
		ordinaryFailure, err := repair.Step(ctx, now.Add(8*time.Minute), 10)
		if err != nil || ordinaryFailure.Recovered != 0 {
			t.Fatalf("ordinary failure repair Step() = %#v, %v", ordinaryFailure, err)
		}
		if _, err := adminPool.Exec(ctx, `
			UPDATE river.river_job
			SET attempt = max_attempts,
				errors = ARRAY[jsonb_build_object(
					'at', $2::timestamptz, 'attempt', max_attempts,
					'error', 'Stuck job rescued by JobRescuer', 'trace', ''
				)]
			WHERE id = $1`, secondJobID, now.Add(9*time.Minute)); err != nil {
			t.Fatal(err)
		}
		exhausted, err := repair.Step(ctx, now.Add(10*time.Minute), 10)
		if err != nil || exhausted.Recovered != 0 {
			t.Fatalf("exhausted repair Step() = %#v, %v", exhausted, err)
		}
	})

	t.Run("post-repair contract rejection releases its retained discarded transport", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Second)
		seed := providerUnitSeed(105, integrationUUID(4105), now)
		seedProviderUnitDomain(t, ctx, adminPool, seed, "dispatching", "running", now.Add(-time.Hour))
		seedOutbox(t, ctx, adminPool, seed.outbox)
		claim := claimOne(t, ctx, repository, now, 30*time.Second)
		firstJobID, err := repository.Dispatch(ctx, claim, now, inserter.Insert)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := adminPool.Exec(ctx, `
			UPDATE river.river_job
			SET state = 'discarded', attempt = 1, max_attempts = 5,
				unique_states = B'11111111', finalized_at = $2::timestamptz,
				errors = ARRAY[jsonb_build_object(
					'at', $2::timestamptz, 'attempt', 1,
					'error', 'Stuck job rescued by JobRescuer', 'trace', ''
				)]
			WHERE id = $1`, firstJobID, now); err != nil {
			t.Fatal(err)
		}
		if _, err := adminPool.Exec(ctx, `
			UPDATE public.worker_job_outbox
			SET status = 'dead', river_job_id = NULL, delivered_at = NULL, attempt_count = 2,
				first_attempt_at = $2, last_attempt_at = $2,
				last_error_code = 'contract_rejected',
				last_error_detail = 'stored job contract was rejected',
				last_error_at = $2, updated_at = $2
			WHERE id = $1`, seed.outbox.ID, now); err != nil {
			t.Fatal(err)
		}

		results := make(chan TerminalDeliveryRepairResult, 2)
		errorsByReplica := make(chan error, 2)
		var replicas sync.WaitGroup
		for range 2 {
			repair, repairErr := NewTerminalDeliveryRepair(queuePool, "river")
			if repairErr != nil {
				t.Fatal(repairErr)
			}
			replicas.Add(1)
			go func() {
				defer replicas.Done()
				result, stepErr := repair.Step(ctx, now.Add(time.Minute), 10)
				results <- result
				errorsByReplica <- stepErr
			}()
		}
		replicas.Wait()
		close(results)
		close(errorsByReplica)
		var recovered, postRepairRecovered int
		for stepErr := range errorsByReplica {
			if stepErr != nil {
				t.Fatal(stepErr)
			}
		}
		for result := range results {
			recovered += result.Recovered
			postRepairRecovered += result.PostRepairContractRejectionsRecovered
		}
		if recovered != 1 || postRepairRecovered != 1 {
			t.Fatalf("post-repair contract replica recovery = %d/%d, want 1/1", recovered, postRepairRecovered)
		}
		var staleJobs int
		if err := adminPool.QueryRow(ctx, `SELECT count(*) FROM river.river_job WHERE id=$1`, firstJobID).Scan(&staleJobs); err != nil {
			t.Fatal(err)
		}
		if staleJobs != 0 {
			t.Fatal("terminal stale transport was not deleted")
		}
		repair, err := NewTerminalDeliveryRepair(queuePool, "river")
		if err != nil {
			t.Fatal(err)
		}
		relay, err := NewRelayWithRoutesAndRecovery(
			repository,
			inserter,
			fakeRouteResolver{route: "river"},
			repair,
			DefaultRelayConfig(),
		)
		if err != nil {
			t.Fatal(err)
		}
		delivery, err := relay.Step(ctx, now.Add(2*time.Minute), 10)
		if err != nil || delivery.Claimed != 1 || delivery.Delivered != 1 {
			t.Fatalf("post-repair contract relay Step() = %#v, %v", delivery, err)
		}
		var secondJobID int64
		if err := adminPool.QueryRow(ctx, `SELECT river_job_id FROM public.worker_job_outbox WHERE id=$1`, seed.outbox.ID).Scan(&secondJobID); err != nil {
			t.Fatal(err)
		}
		if secondJobID == firstJobID {
			t.Fatal("relay reattached the terminal duplicate instead of inserting a new job")
		}
		var secondState string
		if err := adminPool.QueryRow(ctx, `SELECT state::text FROM river.river_job WHERE id=$1`, secondJobID).Scan(&secondState); err != nil {
			t.Fatal(err)
		}
		if secondState != "available" && secondState != "scheduled" {
			t.Fatalf("fresh River job state=%s, want schedulable", secondState)
		}
		assertOutboxStatus(t, ctx, adminPool, seed.outbox.ID, statusDelivered, 3)
	})

	t.Run("mismatched terminal transport is never deleted or rearmed", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Second)
		seed := providerUnitSeed(106, integrationUUID(4106), now)
		seedProviderUnitDomain(t, ctx, adminPool, seed, "dispatching", "running", now.Add(-time.Hour))
		seedOutbox(t, ctx, adminPool, seed.outbox)
		claim := claimOne(t, ctx, repository, now, 30*time.Second)
		jobID, err := repository.Dispatch(ctx, claim, now, inserter.Insert)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := adminPool.Exec(ctx, `
			UPDATE river.river_job
			SET state = 'discarded', attempt = 1, max_attempts = 5,
				unique_states = B'11111111', finalized_at = $2::timestamptz,
				errors = ARRAY[jsonb_build_object(
					'at', $2::timestamptz, 'attempt', 1,
					'error', 'Stuck job rescued by JobRescuer', 'trace', ''
				)],
				metadata = jsonb_set(metadata, '{worker_outbox_id}', '"00000000-0000-4000-8000-000000009999"')
			WHERE id = $1`, jobID, now); err != nil {
			t.Fatal(err)
		}
		repair, err := NewTerminalDeliveryRepair(queuePool, "river")
		if err != nil {
			t.Fatal(err)
		}
		result, err := repair.Step(ctx, now.Add(time.Minute), 10)
		if err != nil || result != (TerminalDeliveryRepairResult{}) {
			t.Fatalf("mismatched transport repair Step() = %#v, %v", result, err)
		}
		assertOutboxStatus(t, ctx, adminPool, seed.outbox.ID, statusDelivered, 1)
		var jobs int
		if err := adminPool.QueryRow(ctx, `SELECT count(*) FROM river.river_job WHERE id=$1`, jobID).Scan(&jobs); err != nil {
			t.Fatal(err)
		}
		if jobs != 1 {
			t.Fatal("mismatched terminal transport was deleted")
		}
	})

	t.Run("post-repair recovery deletes only the latest exact stale transport", func(t *testing.T) {
		resetOutboxTables(t, ctx, adminPool)
		now := time.Now().UTC().Truncate(time.Second)
		seed := providerUnitSeed(107, integrationUUID(4107), now)
		seedProviderUnitDomain(t, ctx, adminPool, seed, "dispatching", "running", now.Add(-time.Hour))
		seedOutbox(t, ctx, adminPool, seed.outbox)
		claim := claimOne(t, ctx, repository, now, 30*time.Second)
		firstJobID, err := repository.Dispatch(ctx, claim, now, inserter.Insert)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := adminPool.Exec(ctx, `
			UPDATE river.river_job
			SET state = 'discarded', attempt = 1, max_attempts = 5,
				unique_states = B'11111111', finalized_at = $2::timestamptz,
				errors = ARRAY[jsonb_build_object(
					'at', $2::timestamptz, 'attempt', 1,
					'error', 'Stuck job rescued by JobRescuer', 'trace', ''
				)]
			WHERE id = $1`, firstJobID, now); err != nil {
			t.Fatal(err)
		}
		var secondStaleJobID int64
		if err := adminPool.QueryRow(ctx, `
			INSERT INTO river.river_job (
				args, attempt, created_at, errors, finalized_at, kind, max_attempts,
				metadata, priority, queue, state, scheduled_at, unique_key, unique_states
			)
			SELECT args, 1, $2::timestamptz, errors, $2::timestamptz, kind, max_attempts,
				metadata, priority, queue, 'discarded', scheduled_at,
				decode(repeat('ab', 32), 'hex'), B'11110101'
			FROM river.river_job WHERE id=$1
			RETURNING id`, firstJobID, now.Add(time.Second)).Scan(&secondStaleJobID); err != nil {
			t.Fatal(err)
		}
		if _, err := adminPool.Exec(ctx, `
			UPDATE public.worker_job_outbox
			SET status = 'dead', river_job_id = NULL, delivered_at = NULL, attempt_count = 2,
				first_attempt_at = $2, last_attempt_at = $2,
				last_error_code = 'contract_rejected',
				last_error_detail = 'stored job contract was rejected', last_error_at = $2, updated_at = $2
			WHERE id=$1`, seed.outbox.ID, now); err != nil {
			t.Fatal(err)
		}
		repair, err := NewTerminalDeliveryRepair(queuePool, "river")
		if err != nil {
			t.Fatal(err)
		}
		result, err := repair.Step(ctx, now.Add(2*time.Minute), 10)
		if err != nil || result != (TerminalDeliveryRepairResult{Recovered: 1, PostRepairContractRejectionsRecovered: 1}) {
			t.Fatalf("multi-stale repair Step() = %#v, %v", result, err)
		}
		var firstJobs, secondJobs int
		if err := adminPool.QueryRow(ctx, `SELECT count(*) FROM river.river_job WHERE id=$1`, firstJobID).Scan(&firstJobs); err != nil {
			t.Fatal(err)
		}
		if err := adminPool.QueryRow(ctx, `SELECT count(*) FROM river.river_job WHERE id=$1`, secondStaleJobID).Scan(&secondJobs); err != nil {
			t.Fatal(err)
		}
		if firstJobs != 0 || secondJobs != 1 {
			t.Fatalf("multi-stale deletion first/second=%d/%d, want 0/1", firstJobs, secondJobs)
		}
		relay, err := NewRelayWithRoutesAndRecovery(
			repository,
			inserter,
			fakeRouteResolver{route: "river"},
			repair,
			DefaultRelayConfig(),
		)
		if err != nil {
			t.Fatal(err)
		}
		delivery, err := relay.Step(ctx, now.Add(3*time.Minute), 10)
		if err != nil || delivery.Claimed != 1 || delivery.Delivered != 1 {
			t.Fatalf("multi-stale relay Step() = %#v, %v", delivery, err)
		}
		var freshJobID int64
		var freshState string
		if err := adminPool.QueryRow(ctx, `
			SELECT river_job_id FROM public.worker_job_outbox WHERE id=$1`, seed.outbox.ID).Scan(&freshJobID); err != nil {
			t.Fatal(err)
		}
		if freshJobID == firstJobID || freshJobID == secondStaleJobID {
			t.Fatalf("multi-stale relay reused terminal job %d", freshJobID)
		}
		if err := adminPool.QueryRow(ctx, `SELECT state::text FROM river.river_job WHERE id=$1`, freshJobID).Scan(&freshState); err != nil {
			t.Fatal(err)
		}
		if freshState != "available" && freshState != "scheduled" {
			t.Fatalf("multi-stale fresh River job state=%s, want schedulable", freshState)
		}
		assertOutboxStatus(t, ctx, adminPool, seed.outbox.ID, statusDelivered, 3)
	})
}

type outboxSeed struct {
	ID          string
	DedupeKey   string
	Kind        string
	Version     int
	Args        []byte
	PayloadHash string
	Queue       string
	Priority    int
	MaxAttempts int
	ScheduledAt time.Time
}

type providerUnitIntegrationSeed struct {
	outbox        outboxSeed
	integrationID string
	runID         string
	unitID        string
	orgID         string
}

func providerUnitSeed(index int, organizationID string, now time.Time) providerUnitIntegrationSeed {
	runID := integrationUUID(2000 + index)
	unitID := integrationUUID(3000 + index)
	idempotency := "sync.provider_unit:" + unitID
	envelope := jobcontract.Envelope{
		ContractVersion: 1,
		OrganizationID:  &organizationID,
		CorrelationID:   "sync-run:" + runID,
		IdempotencyKey:  idempotency,
		Domain: jobcontract.DomainLink{
			Type: "sync_run_unit",
			ID:   unitID,
		},
		Payload: jobcontract.ProviderUnitPayload{UnitID: unitID},
	}
	args, err := jobcontract.MarshalCanonical(envelope)
	if err != nil {
		panic(err)
	}
	return providerUnitIntegrationSeed{
		outbox: outboxSeed{
			ID:          integrationUUID(index),
			DedupeKey:   idempotency,
			Kind:        jobcontract.KindSyncProviderUnit,
			Version:     1,
			Args:        args,
			PayloadHash: canonicalHash(args),
			Queue:       "sync_provider",
			Priority:    2,
			MaxAttempts: 5,
			ScheduledAt: now,
		},
		integrationID: integrationUUID(4000 + index),
		runID:         runID,
		unitID:        unitID,
		orgID:         organizationID,
	}
}

func seedProviderUnitDomain(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	seed providerUnitIntegrationSeed,
	unitStatus string,
	runStatus string,
	availableAt time.Time,
) {
	t.Helper()
	// Real integration/run/unit rows (foreign keys): the integration is inactive, as this fixture always
	// had it, and the unit points at the org's default source.
	pgseed.EnsureSyncIntegration(ctx, t, pool, seed.orgID, seed.integrationID, "")
	if _, err := pool.Exec(ctx, `UPDATE public.integrations SET is_active = FALSE WHERE id = $1`, seed.integrationID); err != nil {
		t.Fatal(err)
	}
	pgseed.EnsureSyncRun(ctx, t, pool, pgseed.SyncRun{ID: seed.runID, OrgID: seed.orgID, IntegrationID: seed.integrationID, Status: runStatus})
	pgseed.InsertSyncRunUnit(ctx, t, pool, pgseed.SyncRunUnit{
		ID: seed.unitID, RunID: seed.runID, OrgID: seed.orgID, IntegrationID: seed.integrationID,
		Status: unitStatus, AvailableAt: &availableAt,
	})
}

func normalSeed(index int, now time.Time) outboxSeed {
	idempotency := fmt.Sprintf("heartbeat:integration:%d", index)
	envelope := jobcontract.Envelope{
		ContractVersion: 1,
		CorrelationID:   fmt.Sprintf("outbox-integration-%d", index),
		IdempotencyKey:  idempotency,
		Domain: jobcontract.DomainLink{
			Type: "schedule_occurrence",
			ID:   integrationUUID(1000 + index),
		},
		Payload: jobcontract.HeartbeatPayload{ScheduledFor: now.Format(time.RFC3339)},
	}
	args, err := jobcontract.MarshalCanonical(envelope)
	if err != nil {
		panic(err)
	}
	return outboxSeed{
		ID:          integrationUUID(index),
		DedupeKey:   idempotency,
		Kind:        jobcontract.KindHeartbeat,
		Version:     1,
		Args:        args,
		PayloadHash: canonicalHash(args),
		Queue:       "heartbeat",
		Priority:    2,
		MaxAttempts: 1,
		ScheduledAt: now,
	}
}

func integrationUUID(index int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012d", index)
}

func seedOutbox(t *testing.T, ctx context.Context, pool *pgxpool.Pool, seed outboxSeed) {
	t.Helper()
	_, err := pool.Exec(ctx, `
		INSERT INTO public.worker_job_outbox (
			id, dedupe_key, job_kind, contract_version, args, payload_hash,
			queue, priority, max_attempts, scheduled_at, status, attempt_count,
			next_attempt_at, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5::json, $6, $7, $8, $9, $10,
			'pending', 0, $10, $10, $10)`,
		seed.ID, seed.DedupeKey, seed.Kind, seed.Version, string(seed.Args), seed.PayloadHash,
		seed.Queue, seed.Priority, seed.MaxAttempts, seed.ScheduledAt)
	if err != nil {
		t.Fatal(err)
	}
}

func claimOne(t *testing.T, ctx context.Context, repository *Repository, now time.Time, lease time.Duration) Claim {
	t.Helper()
	claims, err := repository.ClaimDue(ctx, now, 1, lease)
	if err != nil || len(claims) != 1 {
		t.Fatalf("ClaimDue() = %#v, %v", claims, err)
	}
	return claims[0]
}

func assertCounts(t *testing.T, ctx context.Context, pool *pgxpool.Pool, status string, outbox, riverJobs int) {
	t.Helper()
	var outboxCount, riverCount int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM public.worker_job_outbox WHERE status=$1", status).Scan(&outboxCount); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM river.river_job").Scan(&riverCount); err != nil {
		t.Fatal(err)
	}
	if outboxCount != outbox || riverCount != riverJobs {
		t.Fatalf("counts = outbox %d River %d, want %d/%d", outboxCount, riverCount, outbox, riverJobs)
	}
}

func assertErrorEvidence(t *testing.T, ctx context.Context, pool *pgxpool.Pool, code, detail string) {
	t.Helper()
	rows, err := pool.Query(ctx, "SELECT last_error_code, last_error_detail FROM public.worker_job_outbox ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var values []string
	for rows.Next() {
		var actualCode, actualDetail string
		if err := rows.Scan(&actualCode, &actualDetail); err != nil {
			t.Fatal(err)
		}
		values = append(values, actualCode+":"+actualDetail)
	}
	sort.Strings(values)
	for _, value := range values {
		if value != code+":"+detail {
			t.Fatalf("error evidence = %q", value)
		}
	}
}

func assertOutboxStatus(
	t *testing.T,
	ctx context.Context,
	pool *pgxpool.Pool,
	id string,
	wantStatus string,
	wantAttempts int,
) {
	t.Helper()
	var status string
	var attempts int
	if err := pool.QueryRow(ctx, `
		SELECT status, attempt_count FROM public.worker_job_outbox WHERE id=$1`, id).
		Scan(&status, &attempts); err != nil {
		t.Fatal(err)
	}
	if status != wantStatus || attempts != wantAttempts {
		t.Fatalf("outbox %s = status %s attempts %d, want %s/%d", id, status, attempts, wantStatus, wantAttempts)
	}
}

func integrationRouteRegistry(
	production *jobruntime.Registry,
	routes map[string]string,
) enumerableRegistry {
	descriptors := production.Descriptors()
	byKind := make(map[string]jobruntime.Descriptor, len(descriptors))
	for index := range descriptors {
		if route, ok := routes[descriptors[index].Kind]; ok {
			descriptors[index].Route = route
			switch route {
			case "shadow":
				descriptors[index].MigrationState = "shadow"
			case "river_canary":
				descriptors[index].MigrationState = "canary"
			case "river":
				descriptors[index].MigrationState = "go_default"
			case "celery":
				descriptors[index].MigrationState = "go_implemented"
				// CHAOS-5320: production's checked-in RollbackRoute for a kind
				// this override targets may itself now be "none" (celery
				// promoted off the rollback route fleet-wide) -- a caller
				// simulating the pre-cutover celery-routed shape needs a
				// self-consistent descriptor, not one carrying today's
				// RollbackRoute value.
				descriptors[index].RollbackRoute = "celery"
			}
		}
		byKind[descriptors[index].Kind] = descriptors[index]
	}
	return enumerableRegistry{descriptors: descriptors, byKind: byKind}
}

func injectedFault() error { return errors.New("simulated process crash") }

func resetOutboxTables(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(ctx, "TRUNCATE public.worker_job_outbox, public.worker_job_delivery_abandonments, public.worker_job_completion_fences, public.sync_run_units, public.sync_runs, public.integration_sources, public.integrations, river.river_job RESTART IDENTITY CASCADE"); err != nil {
		t.Fatal(err)
	}
}

func createOutboxRoles(t *testing.T, ctx context.Context, pool *pgxpool.Pool, domainRole, queueRole string) {
	t.Helper()
	statements := []string{
		"CREATE ROLE " + domainRole + " LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '" + outboxDomainPassword + "'",
		"CREATE ROLE " + queueRole + " LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD '" + outboxQueuePassword + "'",
	}
	for _, statement := range statements {
		if _, err := pool.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
}

func createOutboxSchema(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	// The migrated schema: the outbox with its real CHECK constraints, the completion fences and
	// delivery abandonments, and the run/unit/integration tables the domain liveness reads.
	pgschema.Apply(ctx, t, pool)
}

func openIntegrationPool(t *testing.T, ctx context.Context, uri string) *pgxpool.Pool {
	t.Helper()
	config, err := pgxpool.ParseConfig(uri)
	if err != nil {
		t.Fatal(err)
	}
	config.MaxConns = 8
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatal(err)
	}
	return pool
}

func integrationRoleURI(t *testing.T, raw, role, password string) string {
	t.Helper()
	parsed, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	parsed.User = url.UserPassword(role, password)
	return parsed.String()
}
