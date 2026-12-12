package nodehost

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sparkwing-dev/sparkwing/internal/capability"
	"github.com/sparkwing-dev/sparkwing/internal/runspec"
	"github.com/sparkwing-dev/sparkwing/internal/runstate"
	"github.com/sparkwing-dev/sparkwing/internal/store"
	"github.com/sparkwing-dev/sparkwing/internal/store/teststore"
)

// CheckBoxGroupHandoff exercises the store and start gate with contexts supplied by the runner loop.
func CheckBoxGroupHandoff(t *testing.T, host func(context.Context, func(context.Context) error, func(context.Context) error) error) {
	t.Helper()
	plan := capacityPlan("queue", 0, "job")
	plan.Jobs[0].Concurrency[0].Scope = new("box")
	now := time.Now()
	first := newStoreHostFixture(t, plan, teststore.WithClock(func() time.Time { return now }))
	plan = capacityPlan("queue", 0, "previous", "next")
	for i := range plan.Jobs {
		plan.Jobs[i].Concurrency[0].Scope = new("box")
	}
	second := newStoreHostFixtureOn(t, first.Store, plan, runspec.Options{})
	releaseRemote(t, first, "job")
	releaseRemote(t, second, "previous")
	releaseRemote(t, second, "next")
	_, job := claimRemote(t, first, "job")
	_, previous := claimRemote(t, second, "previous")
	gate := ComposeStartGate(first.Tenant, nil, false)
	if permit, err := gate.claimPermit(t.Context(), previous, nil); err != nil || permit.Kind != runstate.AcquireGranted {
		t.Fatalf("initial holder: permit=%+v error=%v", permit, err)
	}
	previousRef := runspec.NodeRef{RunID: runspec.RunID(second.Input.RunID), NodeID: "previous"}
	actor := executorActor(previous)
	started, err := second.State.TransitionNode(t.Context(), store.StartNode{Ref: previousRef, Actor: actor, SourceAttempt: &previous.Attempt})
	if err != nil {
		t.Fatal(err)
	}
	nextRef := runspec.NodeRef{RunID: runspec.RunID(second.Input.RunID), NodeID: "next"}
	demand := store.UnitDemand{CapabilityPrefix: second.Control.CapabilityPrefix, Target: &store.UnitRef{Kind: capability.UnitNode, RunID: nextRef.RunID, NodeID: nextRef.NodeID}}
	if _, err := second.Store.AsOperator().ClaimUnit(t.Context(), demand); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("claim next job while previous holds the group: got %v, want ErrNotFound", err)
	}
	ready := capacityRow(t, first, "job").ReadyAt
	resumeFirst := func(ctx context.Context) error {
		return gate.claimedNode(ctx, job, nil, func(ctx context.Context) error {
			return first.report(ctx, job, runstate.NodeSuccess)
		})
	}
	runSecond := func(ctx context.Context) error {
		_, err := second.State.TransitionNode(ctx, store.ReportNode{Ref: previousRef, Actor: actor, SourceAttempt: &started.Attempt, Outcome: runstate.NodeSuccess, Result: &runstate.NodeResult{Outcome: runstate.NodeSuccess}})
		if err != nil {
			return err
		}
		for {
			watch := first.Store.WatchRun(first.Tenant.Team(), first.Input.RunID)
			_, err := second.Store.AsOperator().ClaimUnit(ctx, demand)
			if errors.Is(err, store.ErrNotFound) {
				select {
				case <-watch.Run:
					watch.Release()
					continue
				case <-ctx.Done():
					err = context.Cause(ctx)
				}
			}
			watch.Release()
			if err != nil {
				return err
			}
			break
		}
		row, err := second.Tenant.ReadNode(ctx, nextRef)
		if err != nil {
			return err
		}
		next, err := NewNodeInput(second.Accepted, row, previous.Engine, second.Input.GrantedRunner)
		if err != nil {
			return err
		}
		return second.report(ctx, next, runstate.NodeSuccess)
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		if err := host(ctx, resumeFirst, runSecond); err != nil {
			group, readErr := first.Tenant.GetConcurrencyState(t.Context(), fixtureJobCapacityKey("db", "box", "", first.Input.GrantedRunner.Name))
			if readErr != nil {
				t.Fatal(readErr)
			}
			t.Fatalf("previous=%s, first holds group=%t attempt=%d, next attempt=%d, runner: %v",
				capacityRow(t, second, "previous").Outcome, len(group.Holders) == 1 && group.Holders[0].RunID == first.Input.RunID,
				capacityRow(t, first, "job").Attempt, capacityRow(t, second, "next").Attempt, err)
		}
	})
	returned := capacityRow(t, first, "job")
	if returned.Attempt != 0 || returned.ClaimedBy != "" || returned.Outcome != "" || returned.ReadyAt == nil || ready == nil || !returned.ReadyAt.Equal(*ready) {
		t.Fatalf("unstarted job lost its readiness or retained its claim: %+v", returned)
	}
	_, retry := claimRemote(t, first, "job")
	if retry.Generation <= job.Generation {
		t.Fatalf("reclaimed generation %d, previous %d", retry.Generation, job.Generation)
	}
	if err := first.report(t.Context(), retry, runstate.NodeSuccess); err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		f  *storeHostFixture
		id string
	}{{first, "job"}, {second, "previous"}, {second, "next"}} {
		row := capacityRow(t, item.f, item.id)
		if row.Attempt != 1 || row.Outcome != runstate.NodeSuccess {
			t.Errorf("%s: attempt=%d outcome=%s", item.id, row.Attempt, row.Outcome)
		}
	}
}
