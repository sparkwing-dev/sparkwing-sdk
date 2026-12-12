package runners

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sparkwing-dev/sparkwing/internal/capability"
	"github.com/sparkwing-dev/sparkwing/internal/controllerwire"
	"github.com/sparkwing-dev/sparkwing/internal/nodehost"
)

type heldRunnerUnit struct {
	ctx     context.Context
	release chan struct{}
}

func holdRunnerUnits(t *testing.T, kind capability.UnitKind, count int) <-chan heldRunnerUnit {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	units := make(chan heldRunnerUnit, count)
	claimed := 0
	loop := Loop{
		Config:       LoopConfig{Version: "v1.0.0", MaxConcurrent: 1, MaxClaims: count, Kinds: []capability.UnitKind{kind}},
		CheckVersion: func(context.Context, string) error { return nil },
		Controller: claimFunc(func(context.Context, controllerwire.ClaimRequest) (controllerwire.ClaimResponse, error) {
			claimed++
			id := fmt.Sprint(claimed)
			return controllerwire.ClaimResponse{Claim: &controllerwire.ClaimedUnit{Unit: kind, UnitID: id, RunID: id, Capability: "private"}}, nil
		}),
		Host: hostFunc(func(ctx context.Context, unit controllerwire.ClaimedUnit) error {
			release := make(chan struct{})
			units <- heldRunnerUnit{ctx, release}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}),
	}
	done := make(chan error, 1)
	go func() { done <- loop.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("runner failed: %v", err)
		}
	})
	return units
}

func TestAdmissionResumeWithAvailableInventory(t *testing.T) {
	for _, mode := range []string{"free", "sibling holds slot", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				unit := <-holdRunnerUnits(t, capability.UnitTrigger, 1)
				resume, stop := nodehost.AdmissionWait(unit.ctx)
				defer stop()
				if mode == "sibling holds slot" {
					nodehost.AwaitSlot(unit.ctx)()(unit.ctx)
				}
				ctx, cancel := context.WithCancel(unit.ctx)
				defer cancel()
				if mode == "cancelled" {
					cancel()
				}
				acquired, wait := resume(ctx)
				if acquired != (mode != "cancelled") || wait != nil {
					t.Errorf("acquired=%t, waiting=%t", acquired, wait != nil)
				}
				close(unit.release)
			})
		})
	}
}

func TestBackfilledSlotAfterAdmissionGrant(t *testing.T) {
	for _, kind := range []capability.UnitKind{capability.UnitTrigger, capability.UnitNode} {
		t.Run(string(kind), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				units := holdRunnerUnits(t, kind, 2)
				first := <-units
				resume, stop := nodehost.AdmissionWait(first.ctx)
				second := <-units
				if kind == capability.UnitTrigger {
					sibling := nodehost.AwaitSlot(first.ctx)()
					go sibling(first.ctx)
					synctest.Wait()
				}
				acquired, wait := resume(first.ctx)
				if acquired || (wait != nil) != (kind == capability.UnitTrigger) {
					t.Fatalf("with the only slot occupied: acquired=%t, waiting=%t", acquired, wait != nil)
				}
				if extra, stopExtra := nodehost.AdmissionWait(second.ctx); extra != nil {
					stopExtra()
					t.Fatal("second unit suspended before the first returned its claim")
				}
				stop()
				if wait != nil {
					waitCtx, cancelWait := context.WithCancel(first.ctx)
					cancelled := make(chan struct{})
					go func() { wait(waitCtx); close(cancelled) }()
					synctest.Wait()
					cancelWait()
					<-cancelled
					resumed := make(chan struct{})
					go func() { wait(first.ctx); close(resumed) }()
					synctest.Wait()
					select {
					case <-resumed:
						t.Fatal("first owner resumed while the second held its slot")
					default:
					}
					close(second.release)
					<-resumed
				} else {
					close(second.release)
				}
				close(first.release)
			})
		})
	}
}
