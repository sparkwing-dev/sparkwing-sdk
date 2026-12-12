package nodehost

import (
	"context"
	"errors"
	"testing"

	"github.com/sparkwing-dev/sparkwing/internal/capability"
	"github.com/sparkwing-dev/sparkwing/internal/limits"
	"github.com/sparkwing-dev/sparkwing/internal/runspec"
	"github.com/sparkwing-dev/sparkwing/internal/runstate"
	"github.com/sparkwing-dev/sparkwing/internal/store"
	nodewire "github.com/sparkwing-dev/sparkwing/sparkwing/protocol"
)

func (f *storeHostFixture) report(ctx context.Context, input NodeInput, outcome runstate.NodeState) error {
	actor := runstate.Actor{Kind: runstate.ActorHolder, CapabilityPrefix: input.Authority.CapabilityPrefix, Authority: capability.AuthorityRef{Kind: capability.AuthorityCapability, ID: input.Authority.CapabilityPrefix}, NodeFence: runspec.NodeFence{RunID: runspec.RunID(input.Accepted.RunID), NodeID: runspec.NodeID(input.NodeID), Holder: input.Authority.Holder, Generation: input.Generation}}
	if outcome == runstate.NodeCancelled {
		_, err := f.State.TransitionNode(ctx, store.ReportNode{Ref: runspec.NodeRef{RunID: runspec.RunID(input.Accepted.RunID), NodeID: runspec.NodeID(input.NodeID)}, Actor: actor, SourceAttempt: new(input.Attempt), Outcome: outcome, Result: &runstate.NodeResult{Outcome: outcome}})
		return err
	}
	granted, _, err := awaitStart(ctx, f.Tenant, runstate.CapacityBinding{RunID: input.Accepted.RunID, NodeID: input.NodeID, Generation: int64(input.Generation)}, actor, nil)
	if err != nil {
		return err
	}
	if granted.Kind != runstate.AcquireGranted && granted.Kind != runstate.AcquireCancellingOthers {
		return errors.New("test report did not receive admission")
	}
	started, err := f.State.TransitionNode(ctx, store.StartNode{Ref: runspec.NodeRef{RunID: runspec.RunID(input.Accepted.RunID), NodeID: runspec.NodeID(input.NodeID)}, Actor: actor, SourceAttempt: new(input.Attempt)})
	if err != nil {
		return err
	}
	_, err = f.State.TransitionNode(ctx, store.ReportNode{Ref: runspec.NodeRef{RunID: runspec.RunID(input.Accepted.RunID), NodeID: runspec.NodeID(input.NodeID)}, Actor: actor, SourceAttempt: new(started.Attempt), Outcome: outcome, Result: &runstate.NodeResult{Outcome: outcome}})
	return err
}

func TestHostedRunEmitsTheDispatchersEvents(t *testing.T) {
	f := newStoreHostFixture(t, nodewire.PlanDoc{Jobs: []nodewire.JobSpec{
		{ID: "ok", Steps: []nodewire.StepSpec{{ID: "body"}}},
		{ID: "boom", Steps: []nodewire.StepSpec{{ID: "body"}}},
		{ID: "after-boom", Needs: []string{"boom"}, Steps: []nodewire.StepSpec{{ID: "body"}}},
		{ID: "skipper", Steps: []nodewire.StepSpec{{ID: "body"}}},
		{ID: "superseded", Steps: []nodewire.StepSpec{{ID: "body"}}},
	}})
	f.Host.Executor = ownerNodeFunc(func(ctx context.Context, input NodeInput) error {
		outcome := runstate.NodeSuccess
		switch input.NodeID {
		case "boom":
			outcome = runstate.NodeFailed
		case "skipper":
			outcome = runstate.NodeSkipped
		case "superseded":
			outcome = runstate.NodeSuperseded
		}
		return f.report(ctx, input, outcome)
	})
	ctx, cancel := context.WithTimeout(t.Context(), limits.DefaultLease)
	defer cancel()
	completion, err := f.Host.Run(ctx, f.Input)
	if err != nil || completion.Outcome != "failed" {
		t.Fatalf("completion=%+v error=%v", completion, err)
	}
	events, err := f.Tenant.ListEventsAfter(t.Context(), f.Accepted.RunID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	for id, outcome := range map[string]string{"ok": "succeeded", "boom": "failed", "after-boom": "cancelled", "skipper": "skipped", "superseded": "superseded"} {
		starts, ends := 0, 0
		for _, event := range events {
			if event.NodeID != id {
				continue
			}
			if event.Kind == "job_started" {
				starts++
			}
			if event.Kind == "job_"+outcome {
				ends++
			}
		}
		wantStarts := 1
		if id == "after-boom" {
			wantStarts = 0
		}
		if starts != wantStarts || ends != 1 {
			t.Errorf("%s starts=%d ends=%d, want %d and 1", id, starts, ends, wantStarts)
		}
	}
}
