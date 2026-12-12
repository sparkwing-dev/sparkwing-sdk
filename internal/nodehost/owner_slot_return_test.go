package nodehost

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sparkwing-dev/sparkwing/internal/runspec"
	"github.com/sparkwing-dev/sparkwing/internal/runstate"
)

type queueFirstPermit struct {
	CapacityStore
	queued bool
}

func (s *queueFirstPermit) MayStart(ctx context.Context, binding runstate.CapacityBinding, actor runstate.Actor) (runstate.AcquireSlotResponse, error) {
	if !s.queued {
		s.queued = true
		return runstate.AcquireSlotResponse{Kind: runstate.AcquireQueued}, nil
	}
	return s.CapacityStore.MayStart(ctx, binding, actor)
}

func TestOwnerSlotWaitSurvivesClaimReturnAndEndsOnRunCancellation(t *testing.T) {
	f := newStoreHostFixture(t, capacityPlan("queue", 0, "job"))
	f.Host.Lease.Interval = time.Second
	f.Host.Lease.Lease = 4 * time.Second
	f.Host.executionAdmission = ComposeStartGate(&queueFirstPermit{CapacityStore: f.Tenant}, nil, false)
	f.Host.Executor = ownerNodeFunc(func(context.Context, NodeInput) error {
		t.Error("returned job executed before inventory became available")
		return nil
	})
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithTimeout(t.Context(), 30*time.Second)
		defer stop()
		claimEnded := make(chan (<-chan struct{}), 1)
		waitEnded := make(chan struct{})
		ctx = WithAdmissionWait(ctx, func() (ResumeAdmission, func()) {
			return func(claim context.Context) (bool, func(context.Context)) {
				return false, func(wait context.Context) {
					claimEnded <- claim.Done()
					<-wait.Done()
					close(waitEnded)
				}
			}, func() {}
		})
		done := make(chan error, 1)
		go func() { _, err := f.Host.Run(ctx, f.Input); done <- err }()
		select {
		case claim := <-claimEnded:
			select {
			case <-claim:
			case <-ctx.Done():
				t.Fatal("returned node lease stayed live")
			}
		case err := <-done:
			t.Fatalf("owner exited before returning the job: %v", err)
		case <-ctx.Done():
			t.Fatal("owner never returned the job")
		}
		synctest.Wait()
		select {
		case <-waitEnded:
			t.Fatal("returning the node lease ended the live owner's slot wait")
		default:
		}
		_, err := f.Tenant.TransitionRun(ctx, runstate.RunTransition{RunID: runspec.RunID(f.Input.RunID), Actor: f.Control, To: runstate.RunCancelled, Cause: runstate.RunCancel})
		if err != nil {
			t.Fatal(err)
		}
		f.State.notify()
		if err := <-done; err != nil {
			t.Fatalf("cancelled owner failed to finish while inventory was occupied: %v", err)
		}
		row := capacityRow(t, f, "job")
		run, err := f.Tenant.ReadRun(ctx, f.Input.RunID)
		if err != nil || row.Attempt != 0 || row.Outcome != runstate.NodeCancelled || run.State != runstate.RunCancelled || run.FinishedAt == nil {
			t.Fatalf("job attempt=%d outcome=%s, run=%s finished=%t, error=%v", row.Attempt, row.Outcome, run.State, run.FinishedAt != nil, err)
		}
	})
}
