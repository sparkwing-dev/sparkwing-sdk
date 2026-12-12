package nodehost

import (
	"context"
	"errors"
	"time"

	"github.com/sparkwing-dev/sparkwing/internal/runstate"
	"github.com/sparkwing-dev/sparkwing/internal/store"
)

const waiterPoll = 100 * time.Millisecond

type admissionWaitKey struct{}

type ownerSlotLifetimeKey struct{}

// ResumeAdmission reports whether the job reacquired its runner slot. On a miss,
// return the unstarted claim before calling afterRelease with the owner's context, if provided.
type ResumeAdmission func(context.Context) (acquired bool, afterRelease func(context.Context))

// WithAdmissionWait installs runner inventory accounting for queued admission.
func WithAdmissionWait(ctx context.Context, suspend func() (resume ResumeAdmission, stop func())) context.Context {
	return context.WithValue(ctx, admissionWaitKey{}, suspend)
}

// AdmissionWait suspends inventory until admission succeeds or the wait ends.
// A nil resume means the host must return its unstarted claim instead of waiting.
func AdmissionWait(ctx context.Context) (resume ResumeAdmission, stop func()) {
	if suspend, ok := ctx.Value(admissionWaitKey{}).(func() (ResumeAdmission, func())); ok {
		return suspend()
	}
	resumeSlot := AwaitSlot(ctx)()
	return func(ctx context.Context) (bool, func(context.Context)) {
		resumeSlot(ctx)
		return true, nil
	}, func() {}
}

var errQueueTimeout = errors.New("queue timeout")

// CapacityStore returns durable start decisions for authenticated job awards.
type CapacityStore interface {
	MayStart(context.Context, runstate.CapacityBinding, runstate.Actor) (runstate.AcquireSlotResponse, error)
	RelinquishStart(context.Context, runstate.CapacityBinding, runstate.Actor) error
}

// admissionFailure carries a refusal committed by the store before execution.
type admissionFailure struct {
	Outcome   runstate.NodeState
	Reason    string
	Err       error
	committed bool
}

func (e *admissionFailure) Error() string { return e.Err.Error() }
func (e *admissionFailure) Unwrap() error { return e.Err }

func awaitStart(ctx context.Context, state CapacityStore, binding runstate.CapacityBinding, actor runstate.Actor, queued func(runstate.AcquireSlotResponse) error) (runstate.AcquireSlotResponse, error) {
	tick := time.NewTimer(waiterPoll)
	defer tick.Stop()
	delay := waiterPoll
	var resume ResumeAdmission
	stop := func() {}
	defer func() { stop() }()
	for {
		if err := context.Cause(ctx); err != nil {
			return runstate.AcquireSlotResponse{}, err
		}
		response, err := state.MayStart(ctx, binding, actor)
		if err != nil {
			return runstate.AcquireSlotResponse{}, err
		}
		switch response.Kind {
		case runstate.AcquireGranted, runstate.AcquireCancellingOthers:
			if resume != nil {
				acquired, afterRelease := resume(ctx)
				if err := context.Cause(ctx); err != nil {
					return runstate.AcquireSlotResponse{}, err
				}
				if !acquired {
					err := state.RelinquishStart(ctx, binding, actor)
					if err == nil && afterRelease != nil {
						owner, ok := ctx.Value(ownerSlotLifetimeKey{}).(context.Context)
						if !ok {
							owner = ctx
						}
						afterRelease(owner)
					}
					return runstate.AcquireSlotResponse{}, err
				}
			}
			return response, context.Cause(ctx)
		case runstate.AcquireSkipped:
			return runstate.AcquireSlotResponse{}, &admissionFailure{Outcome: runstate.NodeSkipped, Err: errors.New("concurrency capacity is full"), committed: true}
		case runstate.AcquireFailed:
			failure := errors.New("concurrency capacity is full")
			if response.FailureReason == store.FailureQueueTimeout {
				failure = errQueueTimeout
			}
			return runstate.AcquireSlotResponse{}, &admissionFailure{Outcome: runstate.NodeFailed, Reason: response.FailureReason, Err: failure, committed: true}
		case runstate.AcquireQueued:
			if resume == nil {
				resume, stop = AdmissionWait(ctx)
				if resume == nil {
					return runstate.AcquireSlotResponse{}, state.RelinquishStart(ctx, binding, actor)
				}
			}
			if queued != nil {
				if err := queued(response); err != nil {
					return runstate.AcquireSlotResponse{}, err
				}
				queued = nil
			}
		default:
			return runstate.AcquireSlotResponse{}, errors.New("start decision is unknown")
		}
		tick.Reset(delay)
		select {
		case <-ctx.Done():
			return runstate.AcquireSlotResponse{}, context.Cause(ctx)
		case <-tick.C:
		}
		delay = min(2*delay, time.Second)
	}
}

var _ CapacityStore = (*store.Tenant)(nil)
