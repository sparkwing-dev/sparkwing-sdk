package nodehost

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	hosterr "github.com/sparkwing-dev/sparkwing/internal/apierr"
	"github.com/sparkwing-dev/sparkwing/internal/lease"
	"github.com/sparkwing-dev/sparkwing/internal/runspec"
	"github.com/sparkwing-dev/sparkwing/internal/runstate"
	"github.com/sparkwing-dev/sparkwing/internal/source"
	"github.com/sparkwing-dev/sparkwing/internal/store"
	nodewire "github.com/sparkwing-dev/sparkwing/sparkwing/protocol"
	"github.com/sparkwing-dev/sparkwing/sparkwing/protocol/apierr"
)

type ownerExecution struct {
	nodeID string
	err    error
}

func (h *OwnerHost) schedule(parent context.Context, input RunInput, accepted AcceptedRun, entry *source.Entry, heldSnapshot store.RunSnapshot) (_ RunCompletion, err error) {
	// safety: a cancelled job's own failures (a lost report, an unreleased admission) must not stop its siblings
	// settling, so they are logged as they happen and returned with the run's result.
	var settleFailures []error
	queued := make(map[string]queuedRelease)
	var stopPlanCheck context.CancelFunc
	var checking runspec.NodeRef
	defer func() { err = errors.Join(err, errors.Join(settleFailures...)) }()
	finished := func(result ownerExecution) error {
		if result.nodeID == "" {
			stopPlanCheck()
			stopPlanCheck = nil
			if errors.Is(result.err, context.Canceled) {
				return nil
			}
			clear(queued)
			return result.err
		}
		var wait queuedRelease
		if errors.As(result.err, &wait) {
			queued[result.nodeID] = wait
			return nil
		}
		var failure *settleFailure
		if !errors.As(result.err, &failure) {
			return result.err
		}
		// safety: a job's failure can carry its secrets, so it is masked before it is logged or returned.
		masked := maskHostError(failure.err, h.Masker)
		slog.WarnContext(parent, "cancelled job did not settle cleanly", "run", input.RunID, "job", result.nodeID, "err", masked)
		settleFailures = append(settleFailures, fmt.Errorf("job %s: %w", result.nodeID, masked))
		return nil
	}
	var spec runspec.Spec
	if err := json.Unmarshal(accepted.Spec, &spec); err != nil {
		return RunCompletion{}, err
	}
	ctx, cancel := context.WithCancelCause(parent)
	// safety: returning a job can end its node lease while the run is still waiting for its slot.
	slotCtx, stopSlotWait := context.WithCancel(ctx)
	defer stopSlotWait()
	h.executionAdmission.waitForOwnerSlot = func(resume func(context.Context)) { resume(slotCtx) }
	var workers sync.WaitGroup
	defer func() { cancel(context.Canceled); workers.Wait() }()
	holders := ownerJobChanges{changed: make(chan struct{})}
	completed := make(chan ownerExecution)
	limit := spec.Resolved.Settings.Options.Workers.Value
	// perf: the controller commits each release on its own, so releasing every ready job at once only queues them
	// there; releases share the run's workers bound, and each still publishes its job for every executor.
	var slots, releases, claims chan struct{}
	if limit > 0 {
		slots, releases = make(chan struct{}, limit), make(chan struct{}, limit)
	}
	// perf: a claim waiting for this machine's admission costs the controller a lease renewal and cancellation reads,
	// so a run keeps no more of them than the machine can admit at once. Every run keeps its own, so the machine's
	// admission order still decides between runs. A burst job claims only once the machine fits it and never
	// queues for admission, so a burst run needs no such bound.
	if spec.Request.Request.Burst == nil {
		if width := h.executionAdmission.claimWidth(ctx, limit); width > 0 {
			claims = make(chan struct{}, width)
		}
	}
	execute := func(ctx context.Context, request store.ReconcileRequest, cores float64, leftReady <-chan struct{}) error {
		return h.execute(ctx, input, accepted, entry, request, localTurn{cores: cores, leftReady: leftReady, wait: holders.wait, slot: &workerSlot{slots: slots}, claim: &workerSlot{slots: claims}})
	}
	active := map[string]context.CancelCauseFunc{}
	releasing := map[string]*atomic.Bool{}
	// safety: a worker waiting for machine capacity keeps its job reported as running, so it must stop waiting once
	// another executor holds or finishes the job and leave the outcome to reconciliation.
	waiting := map[string]context.CancelFunc{}
	awaitLocal := func(row runstate.NodeRow) <-chan struct{} {
		waitCtx, stop := context.WithCancel(ctx)
		waiting[string(row.Ref.NodeID)] = stop
		if row.ClaimedBy != "" {
			stop()
		}
		return waitCtx.Done()
	}
	retire := func(nodeID string) {
		delete(active, nodeID)
		delete(releasing, nodeID)
		if stop := waiting[nodeID]; stop != nil {
			stop()
			delete(waiting, nodeID)
		}
	}
	debugged := map[string]int64{}
	project, decide := h.Project, h.Decide
	if project == nil {
		project = store.RunSnapshot.Scheduling
	}
	if decide == nil {
		decide = store.Decide
	}
	launch := func(nodeID string, work func(context.Context) error) {
		workCtx, stop := context.WithCancelCause(ctx)
		active[nodeID] = stop
		workers.Add(1)
		isRelease := releasing[nodeID] != nil
		go func() {
			defer workers.Done()
			defer stop(nil)
			err := work(workCtx)
			if isRelease && context.Cause(workCtx) == context.Canceled && waitFailure(err, context.Canceled) == nil {
				err = nil
			}
			// safety: machine admission and claim renewal cancel only the job's inner context, so their cancellation
			// arrives in the job's error rather than in workCtx.
			var cancelled *lease.CancelError
			if errors.As(context.Cause(workCtx), &cancelled) || errors.As(err, &cancelled) {
				err = h.executionError(ctx, input.RunID, ownerExecution{nodeID, err}, input.Owner)
			}
			select {
			case completed <- ownerExecution{nodeID, err}:
			case <-ctx.Done():
			}
		}()
	}
schedule:
	for {
		if err := context.Cause(ctx); err != nil {
			return RunCompletion{}, err
		}
		select {
		case result := <-completed:
			retire(result.nodeID)
			if err := finished(result); err != nil {
				return RunCompletion{}, err
			}
			continue
		default:
		}
		if err := refreshOwnerSnapshot(ctx, h.Store, input.RunID, &heldSnapshot); err != nil {
			return RunCompletion{}, err
		}
		snapshot := heldSnapshot
		if snapshot.Run.CancelRequestedAt != nil {
			stopSlotWait()
		}
		if snapshot.Run.ID != input.RunID {
			return RunCompletion{}, errors.New("scheduling changed the run identity")
		}
		holders.observe(snapshot.Nodes)
		if len(queued) != 0 {
			queued = currentQueuedReleases(snapshot, queued)
		}
		for _, row := range snapshot.Nodes {
			stop := active[string(row.Ref.NodeID)]
			if stop != nil && releasing[string(row.Ref.NodeID)] != nil && releasing[string(row.Ref.NodeID)].Load() && row.Status == runstate.StatusDone {
				stop(context.Canceled)
			}
			if stopWaiting := waiting[string(row.Ref.NodeID)]; stopWaiting != nil && (row.ClaimedBy != "" || row.Status == runstate.StatusDone || row.ReadyAt != nil && h.Local != nil && !h.Local(row)) {
				stopWaiting()
			}
			if row.CancelRequestedAt == nil || row.Status == runstate.StatusDone {
				continue
			}
			if row.ClaimedBy != "" && row.OwnerCapabilityPrefix != input.Owner.CapabilityPrefix {
				continue
			}
			// safety: an unstarted self-claim with no job here has no holder left to report it, as when the
			// cancellation lost a reconcile's response, so the owner settles it; the store refuses any other claim.
			ownUnstarted := row.ClaimedBy == input.Owner.Owner.Holder && row.OwnerCapabilityPrefix != "" && row.Status == runstate.StatusPending && row.Attempt == 0
			if row.ClaimedBy == "" || stop == nil && ownUnstarted {
				applied, err := h.Store.TransitionNode(ctx, store.CancelNode{Ref: row.Ref, Actor: input.Owner, Result: &runstate.NodeResult{Outcome: runstate.NodeCancelled, Reason: row.CancelReason}})
				if err != nil {
					// safety: the reaper or the holder can settle the node between this snapshot and the cancel.
					fresh, readErr := h.Store.ReadSnapshot(ctx, input.RunID)
					if current, ok := ownerNode(fresh, string(row.Ref.NodeID)); readErr != nil || !ok || current.Status != runstate.StatusDone {
						return RunCompletion{}, errors.Join(err, readErr)
					}
					continue
				}
				if applied.CancelRequested {
					continue
				}
			}
			if stop != nil {
				stop(&lease.CancelError{Reason: row.CancelReason})
			}
		}
		for _, row := range snapshot.Nodes {
			if row.Status != runstate.StatusDone || active[string(row.Ref.NodeID)] != nil {
				continue
			}
			if generation, ok := debugged[string(row.Ref.NodeID)]; ok && runspec.ClaimGeneration(generation) == row.Generation {
				continue
			}
			debugged[string(row.Ref.NodeID)] = int64(row.Generation)
			boundary, err := debugBoundary(input, accepted, row, false)
			if err != nil {
				return RunCompletion{}, err
			}
			if boundary != nil {
				launch(string(row.Ref.NodeID), func(ctx context.Context) error { return h.debugBoundary(ctx, input, accepted, row, false) })
			}
		}
		graph, err := project(snapshot)
		if err != nil {
			return RunCompletion{}, err
		}
		if spec.Resolved.Settings.Options.Only.Value != "" && graph.SelectionSkips == nil {
			return RunCompletion{}, errors.New("controller does not support --only (missing selection_skips); update the controller before retrying")
		}
		for i := range graph.Nodes {
			if !graph.CancelRequested && active[graph.Nodes[i].ID] != nil && graph.Nodes[i].Status == string(runstate.StatusDone) {
				graph.Nodes[i].Status, graph.Nodes[i].Outcome = string(runstate.StatusRunning), ""
			}
		}
		decision := decide(graph)
		if decision.Outcome != "" && len(active) == 0 && len(decision.Nodes) == 0 {
			return h.finish(ctx, input, decision)
		}
		changed := false
		var candidate runspec.NodeRef
		for _, action := range decision.Nodes {
			if active[action.NodeID] != nil {
				continue
			}
			if wait, ok := queued[action.NodeID]; ok {
				if wait.kind == action.Kind && wait.generation == runspec.ClaimGeneration(action.Generation) {
					ref := runspec.NodeRef{RunID: runspec.RunID(input.RunID), NodeID: runspec.NodeID(action.NodeID)}
					if candidate.NodeID == "" || checking == ref {
						candidate = ref
					}
					continue
				}
				delete(queued, action.NodeID)
			}
			row, ok := ownerNode(snapshot, action.NodeID)
			if !ok || row.Generation != runspec.ClaimGeneration(action.Generation) {
				return RunCompletion{}, errors.New("decision does not match its persisted node")
			}
			if action.Kind == store.DecisionCancelHolder && row.CancelRequestedAt != nil {
				continue
			}
			if action.Kind == store.DecisionReady || action.Kind == store.DecisionApproval {
				releasePending := &atomic.Bool{}
				releasePending.Store(true)
				releasing[action.NodeID] = releasePending
				leftReady := awaitLocal(row)
				launch(action.NodeID, func(ctx context.Context) error {
					return h.release(ctx, input, accepted, entry, snapshot.Run, row, action.Kind, holders.wait, &workerSlot{slots: releases}, func(ctx context.Context, request store.ReconcileRequest) error {
						releasePending.Store(false)
						return execute(ctx, request, row.Execution.Cores, leftReady)
					})
				})
				continue
			}
			if action.Kind == store.DecisionExpand {
				launch(action.NodeID, func(ctx context.Context) error {
					applied, err := h.Store.ReleaseEvaluation(ctx, row.Ref, input.Owner)
					if err != nil {
						return err
					}
					if applied.Waiting {
						return queuedRelease{action.Kind, row.Generation, row.StateSeq, nil}
					}
					return h.expand(ctx, input, accepted, entry, row)
				})
				continue
			}
			if err := h.apply(ctx, input, accepted, entry, row, action); err != nil {
				if !settledElsewhere(err) {
					return RunCompletion{}, err
				}
				// safety: the rest of the batch was decided from a snapshot another writer has
				// overtaken, so scheduling starts again from a fresh one.
				continue schedule
			}
			changed = true
		}
		if candidate.NodeID != "" && stopPlanCheck == nil {
			checking = candidate
			release := queued[string(candidate.NodeID)]
			checkCtx, stop := context.WithCancel(ctx)
			stopPlanCheck = stop
			workers.Go(func() {
				err := h.retryPlanRelease(checkCtx, input, candidate, release, &workerSlot{slots: releases})
				select {
				case completed <- ownerExecution{err: err}:
				case <-ctx.Done():
				}
			})
		} else if stopPlanCheck != nil && checking != candidate {
			stopPlanCheck()
		}
		// safety: ready work and live holders can predate this owner; neither needs a second release event.
		for _, row := range snapshot.Nodes {
			if active[string(row.Ref.NodeID)] != nil || row.Status == runstate.StatusDone || row.CancelRequestedAt != nil {
				continue
			}
			if h.Local == nil || !h.Local(row) {
				continue
			}
			if row.ReadyAt != nil || row.ClaimedBy != "" {
				leftReady := awaitLocal(row)
				launch(string(row.Ref.NodeID), func(ctx context.Context) error {
					return execute(ctx, store.ReconcileRequest{Ref: row.Ref, Actor: input.Owner, Policy: runstate.SourceNone}, row.Execution.Cores, leftReady)
				})
			}
		}
		select {
		case result := <-completed:
			retire(result.nodeID)
			if err := finished(result); err != nil {
				return RunCompletion{}, err
			}
			continue
		default:
		}
		if changed {
			continue
		}
		result, err := h.wait(ctx, snapshot, completed)
		if err != nil {
			return RunCompletion{}, err
		}
		if result != nil {
			retire(result.nodeID)
			if err := finished(*result); err != nil {
				return RunCompletion{}, err
			}
		}
	}
}

// safety: a job that ended once its run's cancellation persisted is not a host failure. When it ended before its
// holder could report, the owner keeps waiting: only the holder settles a claimed node, or the store once it lapses.
func (h *OwnerHost) executionError(ctx context.Context, runID string, result ownerExecution, owner runstate.Actor) error {
	if result.err == nil {
		return nil
	}
	if cause := context.Cause(ctx); cause != nil {
		return errors.Join(cause, waitFailure(result.err, cause))
	}
	snapshot, err := h.Store.ReadSnapshot(ctx, runID)
	if err != nil {
		return errors.Join(result.err, err)
	}
	row, ok := ownerNode(snapshot, result.nodeID)
	cancelled := ok && row.CancelRequestedAt != nil
	if ok && row.Status == runstate.StatusDone && row.Outcome != "" && !cancelled {
		return nil
	}
	if cancelled && (row.Status == runstate.StatusDone || row.ClaimedBy == "" || row.OwnerCapabilityPrefix == owner.CapabilityPrefix) {
		var failure *settleFailure
		if errors.As(result.err, &failure) {
			return result.err
		}
		if independent := independentFailure(result.err); independent != nil {
			return &settleFailure{err: independent}
		}
		return nil
	}
	return result.err
}

type settleFailure struct{ err error }

func (f *settleFailure) Error() string { return f.err.Error() }
func (f *settleFailure) Unwrap() error { return f.err }

// safety: only what failed besides the cancellation, such as a lost report or an unreleased admission, survives.
func independentFailure(err error) error {
	if err == nil {
		return nil
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		var kept []error
		for _, part := range joined.Unwrap() {
			kept = append(kept, independentFailure(part))
		}
		return errors.Join(kept...)
	}
	if inner := errors.Unwrap(err); inner != nil {
		if independentFailure(inner) == nil {
			return nil
		}
		return err
	}
	var cancelled *lease.CancelError
	var admission *admissionFailure
	if errors.As(err, &cancelled) || errors.Is(err, context.Canceled) || errors.As(err, &admission) && admission.Outcome == runstate.NodeCancelled {
		return nil
	}
	// safety: once a cancellation persists the store refuses the job's authority, so those refusals are its effect.
	var refused *apierr.Error
	if errors.As(err, &refused) && (refused.Code == hosterr.Unauthenticated || refused.Code == hosterr.LockHeld || refused.Code == hosterr.Forbidden) {
		return nil
	}
	var withdrawn *store.ErrIllegalTransition
	if errors.As(err, &withdrawn) && withdrawn.Reason == store.ReasonHolderRights {
		return nil
	}
	return err
}

func ownerNode(snapshot store.RunSnapshot, id string) (runstate.NodeRow, bool) {
	for _, row := range snapshot.Nodes {
		if row.Ref.NodeID == runspec.NodeID(id) && row.Ref.RunID == runspec.RunID(snapshot.Run.ID) {
			return row, true
		}
	}
	return runstate.NodeRow{}, false
}

func (h *OwnerHost) apply(ctx context.Context, input RunInput, accepted AcceptedRun, entry *source.Entry, row runstate.NodeRow, action store.NodeDecision) error {
	var change store.NodeCommand
	switch action.Kind {
	case store.DecisionTerminal:
		change = store.DependencyNode{Ref: row.Ref, Actor: input.Owner, Outcome: runstate.NodeState(action.Outcome), Result: &runstate.NodeResult{Outcome: runstate.NodeState(action.Outcome), Reason: action.Reason}}
	case store.DecisionCancelHolder:
		change = store.CancelNode{Ref: row.Ref, Actor: input.Owner, Result: &runstate.NodeResult{Outcome: runstate.NodeCancelled, Reason: action.Reason}}
	default:
		return fmt.Errorf("unknown scheduling decision %q", action.Kind)
	}

	_, err := h.Store.TransitionNode(ctx, change)
	return err
}

func (h *OwnerHost) release(ctx context.Context, input RunInput, accepted AcceptedRun, entry *source.Entry, run store.RunRow, row runstate.NodeRow, kind store.DecisionKind, wait WaitNodeChange, publishing *workerSlot, next func(context.Context, store.ReconcileRequest) error) error {
	if h.DebugPolicy == nil || h.SkipPolicy == nil {
		return errors.New("run host requires owner layer policies before dispatch")
	}
	// safety: any of the release's own writes refused because the job is already terminal means
	// another writer, such as the run's cancellation, settled it; the release ends and the next pass
	// reads afresh. Local execution, which starts after these writes, reports for itself.
	settled := func(err error) error {
		if settledElsewhere(err) {
			return nil
		}
		return err
	}
	boundary, err := debugBoundary(input, accepted, row, true)
	if err != nil {
		return err
	}
	if boundary != nil {
		if err := h.debugBoundary(ctx, input, accepted, row, true); err != nil {
			return settled(err)
		}
		snapshot, err := h.Store.ReadSnapshot(ctx, input.RunID)
		if err != nil {
			return err
		}
		run = snapshot.Run
	}
	if run.CancelRequestedAt != nil || run.FinishedAt != nil {
		return nil
	}
	request := store.ReconcileRequest{Ref: row.Ref, Actor: input.Owner, Policy: runstate.SourceNone}
	if selection := run.Retry; selection != nil {
		if selected, ok := selection.Results[string(row.Ref.NodeID)]; ok {
			probe := request
			probe.Policy, probe.MaterializeOnly = runstate.SourceManualRetry, true
			probe.Source = &runstate.MaterializeSource{Kind: runstate.SourceManualRetry, Result: &selected}
			reused, err := followReconciliation(ctx, h.Store, probe, wait)
			if err != nil {
				return settled(err)
			}
			if reused.Kind != runstate.Dispatch {
				return nil
			}
		}
	}
	if kind == store.DecisionApproval {
		permission, err := h.Store.ReleaseEvaluation(ctx, row.Ref, input.Owner)
		if err != nil {
			return settled(err)
		}
		if permission.Waiting {
			return queuedRelease{kind, row.Generation, row.StateSeq, nil}
		}
	}
	apply := func(policy OwnerPolicy) (bool, error) {
		result, err := policy(ctx, ownerEvaluation(input, accepted, entry, row), row, input.Storage)
		if err != nil {
			return true, err
		}
		if result.Transition != nil {
			change := store.BindNodeCommand(result.Transition, row.Ref, input.Owner)
			_, err = h.Store.TransitionNode(ctx, change)
			return true, err
		}

		return false, nil
	}
	if done, err := apply(h.DebugPolicy); done || err != nil {
		return settled(err)
	}
	if done, err := apply(h.SkipPolicy); done || err != nil {
		return settled(err)
	}

	local := kind != store.DecisionApproval && h.Local != nil && h.Local(row)

	work := func(ctx context.Context) error {
		var change store.NodeCommand = store.ReadyNode{Ref: row.Ref, Actor: input.Owner}
		if kind == store.DecisionApproval {
			change = store.OpenApprovalNode{Ref: row.Ref, Actor: input.Owner}
		}
		// safety: the publishing slot covers only this write, so a release that waits on a pause, an approval or
		// another executor never keeps an independent job from being published.
		if err := publishing.take(ctx); err != nil {
			return err
		}
		applied, err := h.Store.TransitionNode(ctx, change)
		publishing.give()
		if err != nil {
			return settled(err)
		}
		if applied.Waiting {
			return queuedRelease{kind, row.Generation, row.StateSeq, change}
		}
		if local {
			if err := next(ctx, request); err != nil {
				return err
			}
		}
		return nil
	}

	return work(ctx)
}

type localTurn struct {
	wait      WaitNodeChange
	cores     float64
	leftReady <-chan struct{}
	slot      *workerSlot
	// safety: claim is held from reconciliation until this machine admits the job or the store queues it for capacity.
	claim *workerSlot
}

// safety: a --workers slot is held only while its job reconciles or executes, so a job waiting for machine capacity
// or following another holder never keeps an independent job from starting.
type workerSlot struct {
	slots chan struct{}
	held  bool
}

func (s *workerSlot) take(ctx context.Context) error {
	if s == nil || s.slots == nil || s.held {
		return nil
	}
	select {
	case s.slots <- struct{}{}:
		s.held = true
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (s *workerSlot) give() {
	if s != nil && s.held {
		<-s.slots
		s.held = false
	}
}

func (s *workerSlot) whileFollowing(wait WaitNodeChange) WaitNodeChange {
	if wait == nil {
		return nil
	}
	return func(ctx context.Context, ref runspec.NodeRef, after int64) error {
		s.give()
		if err := wait(ctx, ref, after); err != nil {
			return err
		}
		return s.take(ctx)
	}
}

func (h *OwnerHost) execute(ctx context.Context, run RunInput, accepted AcceptedRun, entry *source.Entry, request store.ReconcileRequest, turn localTurn) error {
	if h.Executor == nil || entry == nil {
		return errors.New("self execution requires a node host and acquired entry")
	}

	var spec runspec.Spec
	if err := json.Unmarshal(accepted.Spec, &spec); err != nil {
		return err
	}
	defer turn.slot.give()
	defer turn.claim.give()
	result, err := h.reconcileLocal(ctx, request, turn, spec.Request.Request.Burst != nil)
	if err != nil {
		// safety: completion or cancellation can commit while reconciliation is in flight, and a cancellation can
		// also end this job's context, so the persisted state is read under a settle context.
		readCtx, cancelRead := settleContext(ctx)
		defer cancelRead()
		snapshot, readErr := h.Store.ReadSnapshot(readCtx, run.RunID)
		row, ok := ownerNode(snapshot, string(request.Ref.NodeID))
		if readErr == nil && ok && (row.CancelRequestedAt != nil || row.Status == runstate.StatusDone) {
			return nil
		}
		return errors.Join(err, readErr)
	}
	if result.Kind != runstate.Execute {
		return nil
	}
	return h.executeAward(ctx, run, accepted, entry, result, turn.claim.give)
}

func (h *OwnerHost) reconcileLocal(ctx context.Context, request store.ReconcileRequest, turn localTurn, burst bool) (runstate.ReconciledNode, error) {
	wait := turn.claim.whileFollowing(turn.slot.whileFollowing(turn.wait))
	for {
		if burst {
			if err := h.executionAdmission.compute.awaitJobFits(ctx, turn.cores, turn.leftReady); err != nil {
				return runstate.ReconciledNode{}, err
			}
		}
		if err := turn.slot.take(ctx); err != nil {
			return runstate.ReconciledNode{}, err
		}
		if err := turn.claim.take(ctx); err != nil {
			return runstate.ReconciledNode{}, err
		}
		result, err := followReconciliation(ctx, h.Store, request, wait)
		if err != nil || result.Kind != runstate.Dispatch {
			return result, err
		}
		turn.claim.give()
		turn.slot.give()
		if err := waitForDispatch(ctx, turn.wait, request.Ref, result.Node.StateSeq); err != nil {
			return runstate.ReconciledNode{}, err
		}
		select {
		case <-turn.leftReady:
			return result, nil
		default:
		}
	}
}

// perf: Eligibility can change without advancing the node sequence.
func waitForDispatch(ctx context.Context, wait WaitNodeChange, ref runspec.NodeRef, after int64) error {
	window, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if wait == nil {
		<-window.Done()
	} else if err := wait(window, ref, after); !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return context.Cause(ctx)
}

func (h *OwnerHost) executeAward(ctx context.Context, run RunInput, accepted AcceptedRun, entry *source.Entry, result runstate.ReconciledNode, admitted func()) error {
	input, err := NewNodeInput(accepted, result.Node, entry.Engine, run.GrantedRunner)
	if err != nil {
		return err
	}
	if len(result.Bearer) != 0 && h.AdoptClaim == nil {
		return errors.New("self execution requires private award adoption")
	}
	if h.AdoptClaim != nil {
		if err := h.AdoptClaim(ctx, result); err != nil {
			// safety: once its run's cancellation commits, the award is no longer authorized to execute, but the
			// reporting bearer adoption retained first still settles its claim through the fenced report.
			if cancelled := persistedNodeCancellation(ctx, h.Store.ReadSnapshot, input, err); cancelled != nil {
				return reportClaimSetup(ctx, input, cancelled, cancelled, h.Masker.Mask, h.Store.TransitionNode)
			}
			return err
		}
	}
	input.Entry, input.Storage = entry, run.Storage
	workCtx, stop := keepNode(ctx, h.Lease, h.Store, result.Node.Ref, executorActor(input))
	defer stop()
	if err := context.Cause(workCtx); err != nil {
		err = claimSetupFailure(workCtx, input, err, h.Masker.Mask, h.Store.TransitionNode, h.Store.ReadSnapshot)
		return h.executionError(ctx, accepted.RunID, ownerExecution{nodeID: input.NodeID, err: err}, run.Owner)
	}
	started := false
	err = h.executionAdmission.executeClaim(workCtx, input, admitted, h.Executor, func(ctx context.Context, execute func(context.Context, NodeInput) error) error {
		started = true
		return execute(ctx, input)
	})
	if err != nil && !started {
		err = claimSetupFailure(workCtx, input, err, h.Masker.Mask, h.Store.TransitionNode, h.Store.ReadSnapshot)
	}
	if err == nil && !started {
		return deferRelease(ctx)
	}
	return h.executionError(ctx, accepted.RunID, ownerExecution{nodeID: input.NodeID, err: errors.Join(err, context.Cause(workCtx))}, run.Owner)
}

func ownerEvaluation(input RunInput, accepted AcceptedRun, entry *source.Entry, row runstate.NodeRow) EvaluationInput {
	return EvaluationInput{
		Engine: entry.Engine, Accepted: accepted, Entry: entry, GrantedRunner: input.GrantedRunner,
		NodeID: string(row.Ref.NodeID), Generation: int64(row.Generation), SpecHash: row.SpecHash,
		Storage:      input.Storage,
		RouteBinding: nodewire.ProcessBinding{RunID: accepted.RunID, JobID: string(row.Ref.NodeID)},
	}
}

func (h *OwnerHost) expand(ctx context.Context, input RunInput, accepted AcceptedRun, entry *source.Entry, row runstate.NodeRow) error {
	if h.Expand == nil {
		return errors.New("run host requires a generator evaluator")
	}
	body, registration, failure, err := h.Expand(ctx, ownerEvaluation(input, accepted, entry, row), row, input.Storage)
	if err != nil {
		return err
	}
	if (len(body) == 0) == (failure == nil) {
		return errors.New("generator must return declarations or a structured failure")
	}
	actor, err := h.expansionActor(ctx, input, row)
	if err != nil {
		return err
	}
	return h.commitExpansion(ctx, row, actor, body, registration, failure)
}

func (h *OwnerHost) finish(ctx context.Context, input RunInput, decision store.ScheduleDecision) (RunCompletion, error) {
	if err := context.Cause(ctx); err != nil {
		return RunCompletion{}, err
	}
	switch runstate.RunState(decision.Outcome) {
	case runstate.RunSuccess, runstate.RunDryRun, runstate.RunFailed, runstate.RunCancelled:
	default:
		return RunCompletion{}, errors.New("schedule returned an invalid run verdict")
	}
	applied, err := h.Store.FinishRunAndUnit(ctx, runstate.FinishRunRequest{Unit: input.Owner.Owner, Transition: runstate.RunCompletion{RunID: runspec.RunID(input.RunID), Actor: input.Owner, Cause: runstate.RunFinish, Reason: decision.Reason}})
	if err != nil {
		return RunCompletion{}, err
	}
	return RunCompletion{Outcome: string(applied.Outcome), Reason: applied.Reason}, nil
}

func (h *OwnerHost) wait(ctx context.Context, snapshot store.RunSnapshot, completed <-chan ownerExecution) (*ownerExecution, error) {
	waitCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- h.Wait(waitCtx, snapshot) }()
	select {
	case err := <-done:
		cancel()
		return nil, errors.Join(err, context.Cause(ctx))
	case result := <-completed:
		cancel()
		return &result, waitFailure(<-done)
	case <-ctx.Done():
		cancel()
		return nil, errors.Join(context.Cause(ctx), waitFailure(<-done))
	}
}

func waitFailure(err error, ignored ...error) error {
	if err == nil || err == context.Canceled {
		return nil
	}
	for _, cause := range ignored {
		if cause != nil && reflect.TypeOf(cause).Comparable() && err == cause {
			return nil
		}
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		var failures []error
		for _, cause := range joined.Unwrap() {
			failures = append(failures, waitFailure(cause, ignored...))
		}
		return errors.Join(failures...)
	}
	// safety: the requested stop may wrap cancellation together with an independent subscription failure.
	if cause := errors.Unwrap(err); cause != nil && waitFailure(cause, ignored...) == nil {
		return nil
	}
	return err
}

func deferRelease(ctx context.Context) error {
	timer := time.NewTimer(waiterPoll)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-timer.C:
		return nil
	}
}

// safety: a refusal because the job is already terminal means another writer, such as a run's
// cancellation, settled it after the snapshot was read; the owner reads again and reschedules
// rather than failing the run, in process and through a controller alike.
func settledElsewhere(err error) bool {
	return transitionRefused(err, store.ReasonTerminal)
}

func transitionRefused(err error, reason store.IllegalTransitionReason) bool {
	var transition *store.ErrIllegalTransition
	if errors.As(err, &transition) {
		return transition.Reason == reason
	}
	var refused *apierr.Error
	return errors.As(err, &refused) && refused.Code == hosterr.IllegalTransition && refused.Details["reason"] == string(reason)
}
