package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"time"

	hosterr "github.com/sparkwing-dev/sparkwing/internal/apierr"
	"github.com/sparkwing-dev/sparkwing/internal/capability"
	"github.com/sparkwing-dev/sparkwing/internal/runspec"
	"github.com/sparkwing-dev/sparkwing/internal/runstate"
	nodewire "github.com/sparkwing-dev/sparkwing/sparkwing/protocol"
)

var (
	errLauncherHostPending   = errors.New("launcher execution host awaits activation")
	errCapacityAdmissionBusy = errors.New("capacity admission transaction is busy")
)

// MayStart commits an award-bound permit, or a durable wait or terminal outcome.
// Job admission never reacquires the parent plan: plan capacity gates releases.
func (t *Tenant) MayStart(ctx context.Context, binding runstate.CapacityBinding, actor runstate.Actor) (runstate.AcquireSlotResponse, error) {
	var result runstate.AcquireSlotResponse
	err := t.s.inBlobTx(ctx, func(tx *storeTx) error {
		var err error
		result, err = t.admitWorkTx(ctx, tx, binding, actor, claimSpecLoader(ctx, tx, t.team, binding.RunID))
		if err != nil {
			return err
		}
		if result.Kind == runstate.AcquireSkipped || result.Kind == runstate.AcquireFailed {
			return settleAdmissionTx(ctx, tx, t.team, binding, actor, result)
		}
		return nil
	})
	return result, err
}

func (t *Tenant) admitWorkTx(ctx context.Context, tx *storeTx, binding runstate.CapacityBinding, actor runstate.Actor, loadSpec func() (*claimSpec, error)) (runstate.AcquireSlotResponse, error) {
	if binding.NodeID != "" && actor.Kind != runstate.ActorHolder {
		return runstate.AcquireSlotResponse{}, holderRefusal()
	}
	pass := quiescencePassFrom(ctx)
	fence := capacityFence{binding: binding, actor: actor}
	if err := checkCapacityOwnerTx(ctx, tx, t.team, fence); err != nil {
		return runstate.AcquireSlotResponse{}, err
	}
	var sealed bool
	if binding.NodeID != "" {
		var err error
		sealed, err = hasAcceptedSpecTx(ctx, tx, t.team, binding.RunID)
		if err != nil {
			return runstate.AcquireSlotResponse{}, err
		}
	} else {
		spec, err := loadSpec()
		if err != nil {
			return runstate.AcquireSlotResponse{}, err
		}
		sealed = spec != nil
	}
	if !sealed {
		return runstate.AcquireSlotResponse{}, bindingRefusal()
	}
	keys, declarations, err := capacityDeclarationsTx(ctx, tx, t.team, binding, actor, loadSpec)
	if errors.Is(err, errLauncherHostPending) {
		pass.retryNextTick()
		return runstate.AcquireSlotResponse{Kind: runstate.AcquireQueued}, nil
	}
	if err != nil {
		return runstate.AcquireSlotResponse{}, err
	}
	lockKeys := slices.Clone(keys)
	rows, err := tx.queryContext(ctx, `SELECT key FROM concurrency_holders WHERE team=? AND run_id=? AND node_id=? UNION SELECT key FROM concurrency_waiters WHERE team=? AND run_id=? AND node_id=?`, t.team, binding.RunID, binding.NodeID, t.team, binding.RunID, binding.NodeID)
	if err != nil {
		return runstate.AcquireSlotResponse{}, err
	}
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return runstate.AcquireSlotResponse{}, errors.Join(err, rows.Close())
		}
		lockKeys = append(lockKeys, key)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return runstate.AcquireSlotResponse{}, err
	}
	slices.Sort(lockKeys)
	lockKeys = slices.Compact(lockKeys)
	if len(lockKeys) > 0 {
		pass.retryNextTick()
	}
	if err := prepareCapacityAcquisitionTx(ctx, tx, t.team, lockKeys, fence); err != nil {
		if errors.Is(err, errCapacityAdmissionBusy) {
			pass.retryNextTick()
			return runstate.AcquireSlotResponse{Kind: runstate.AcquireQueued}, nil
		}
		return runstate.AcquireSlotResponse{}, err
	}
	var jobRow runstate.NodeRow
	var now time.Time
	// An approval has no execution award and never participates in job groups.
	if binding.NodeID != "" {
		var spec, execution []byte
		var wait sql.NullInt64
		query := `SELECT ` + lifecycleNodeColumns + `,spec_json,execution_json,group_wait_started_at FROM nodes WHERE team=? AND run_id=? AND node_id=?`
		var facts rowScanner
		if tx.store.usesPostgresClock() {
			facts = tx.queryRowWithClock(ctx, &now, query, t.team, binding.RunID, binding.NodeID)
		} else {
			facts = tx.QueryRowContext(ctx, query, t.team, binding.RunID, binding.NodeID)
		}
		row, err := scanLifecycleNode(facts, runspec.RunID(binding.RunID), &spec, &execution, &wait)
		if errors.Is(err, sql.ErrNoRows) {
			return runstate.AcquireSlotResponse{}, notFound("job", binding.NodeID)
		}
		if err != nil {
			return runstate.AcquireSlotResponse{}, err
		}
		spec, err = decodeNodeSpec(tx.store, t.team, binding.RunID, binding.NodeID, spec)
		if err != nil {
			return runstate.AcquireSlotResponse{}, err
		}
		if err := json.Unmarshal(execution, &row.Execution); err != nil {
			return runstate.AcquireSlotResponse{}, authorityError(hosterr.IntegrityFailure, "invalid persisted execution: "+err.Error())
		}
		var job nodewire.JobSpec
		if err := json.Unmarshal(spec, &job); err != nil {
			return runstate.AcquireSlotResponse{}, err
		}
		if job.Approval != nil {
			return runstate.AcquireSlotResponse{}, bindingRefusal()
		}
		row.GroupWaitStartedAt = stateTime(wait)
		jobRow = row
	}
	if now.IsZero() {
		now = tx.now(ctx)
	}
	expires, err := capacityLeaseCeilingTx(ctx, tx, t.team, binding.RunID, binding.NodeID, now.Add(defaultConcurrencyLease).UnixNano())
	if err != nil {
		return runstate.AcquireSlotResponse{}, err
	}
	id := binding.RunID + "/" + nodeIDOrDash(binding.NodeID)
	var arrival, previousExpiry int64
	var retainedGrant bool
	admissionColumns := "arrived_at,lease_expires_at,granted=1"
	admissionRow := []any{&arrival, &previousExpiry, &retainedGrant}
	var previousGeneration int64
	var previousHolder string
	if pass != nil {
		admissionColumns += ",generation,holder"
		admissionRow = append(admissionRow, &previousGeneration, &previousHolder)
	}
	err = tx.QueryRowContext(ctx, `SELECT `+admissionColumns+` FROM admission_work WHERE team=? AND run_id=? AND node_id=?`, t.team, binding.RunID, binding.NodeID).Scan(admissionRow...)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return runstate.AcquireSlotResponse{}, err
	}
	if err == nil && len(keys) > 0 {
		var count int
		var earliest sql.NullInt64
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*),MIN(lease_expires_at) FROM (SELECT lease_expires_at FROM concurrency_holders WHERE team=? AND run_id=? AND node_id=? UNION ALL SELECT lease_expires_at FROM concurrency_waiters WHERE team=? AND run_id=? AND node_id=?) reservations`, t.team, binding.RunID, binding.NodeID, t.team, binding.RunID, binding.NodeID).Scan(&count, &earliest); err != nil {
			return runstate.AcquireSlotResponse{}, err
		}
		if count != len(keys) || !earliest.Valid || earliest.Int64 <= now.UnixNano() {
			previousExpiry = 0
		}
	}
	if err != nil || previousExpiry <= now.UnixNano() {
		retainedGrant = false
		if err := clearAdmissionLevelTx(ctx, tx, t.team, binding.RunID, binding.NodeID); err != nil {
			return runstate.AcquireSlotResponse{}, err
		}
		var latest sql.NullInt64
		if err := tx.QueryRowContext(ctx, `SELECT MAX(arrived_at) FROM admission_work WHERE team=?`, t.team).Scan(&latest); err != nil {
			return runstate.AcquireSlotResponse{}, err
		}
		arrival = max(now.UnixNano(), latest.Int64+1)
	}
	if pass != nil {
		// safety: only refreshing the same live, ungrouped plan grant can close the gate.
		tx.renewedControllerPlan = binding.NodeID == "" && len(lockKeys) == 0 && retainedGrant &&
			previousGeneration == binding.Generation && previousHolder == actor.Holder
	}
	if _, err := tx.execContext(ctx, `INSERT INTO admission_work(team,run_id,node_id,arrived_at,lease_expires_at,generation,holder) VALUES(?,?,?,?,?,?,?) ON CONFLICT(team,run_id,node_id) DO UPDATE SET arrived_at=excluded.arrived_at,lease_expires_at=excluded.lease_expires_at,granted=0,generation=excluded.generation,holder=excluded.holder`, t.team, binding.RunID, binding.NodeID, arrival, expires, binding.Generation, actor.Holder); err != nil {
		return runstate.AcquireSlotResponse{}, err
	}
	reservations, err := tx.queryContext(ctx, `SELECT 0,key FROM concurrency_holders WHERE team=? AND run_id=? AND node_id=?
 UNION ALL SELECT 1,key FROM concurrency_waiters WHERE team=? AND run_id=? AND node_id=?`,
		t.team, binding.RunID, binding.NodeID, t.team, binding.RunID, binding.NodeID)
	if err != nil {
		return runstate.AcquireSlotResponse{}, err
	}
	var obsolete [2][]string
	for reservations.Next() {
		var kind int
		var key string
		if err := reservations.Scan(&kind, &key); err != nil {
			return runstate.AcquireSlotResponse{}, errors.Join(err, reservations.Close())
		}
		if !slices.Contains(keys, key) {
			obsolete[kind] = append(obsolete[kind], key)
		}
	}
	if err := errors.Join(reservations.Err(), reservations.Close()); err != nil {
		return runstate.AcquireSlotResponse{}, err
	}
	for kind, table := range []string{"concurrency_holders", "concurrency_waiters"} {
		for _, k := range obsolete[kind] {
			if _, err := tx.execContext(ctx, `DELETE FROM `+table+` WHERE team=? AND run_id=? AND node_id=? AND key=?`, t.team, binding.RunID, binding.NodeID, k); err != nil {
				return runstate.AcquireSlotResponse{}, err
			}
		}
	}
	// Trial policy effects commit only if every group grants. A wait retains no
	// earlier group, and cancel_others cannot preempt before a later group waits.
	trial, err := savepointTx(ctx, tx, "admission_set")
	if err != nil {
		return runstate.AcquireSlotResponse{}, err
	}
	result := runstate.AcquireSlotResponse{Kind: runstate.AcquireGranted, HolderID: id, LeaseExpiresAt: time.Unix(0, expires)}
	if !retainedGrant && groupWaitExpired(jobRow, tx.now(ctx)) {
		result = runstate.AcquireSlotResponse{Kind: runstate.AcquireFailed, FailureReason: FailureQueueTimeout}
	} else {
		for _, key := range keys {
			group := declarations[key]
			if !retainedGrant && group.QueueTimeoutMS != nil && *group.QueueTimeoutMS > 0 && !time.Unix(0, arrival).Add(time.Duration(*group.QueueTimeoutMS)*time.Millisecond).After(tx.now(ctx)) {
				result = runstate.AcquireSlotResponse{Kind: runstate.AcquireFailed, FailureReason: FailureQueueTimeout}
				break
			}
			result, err = t.acquireConcurrencySlotTx(ctx, tx, acquireSlotRequest{Key: key, HolderID: id, RunID: binding.RunID, NodeID: binding.NodeID}, &fence, time.Time{})
			if err != nil {
				return runstate.AcquireSlotResponse{}, err
			}
			if result.Kind != runstate.AcquireGranted && result.Kind != runstate.AcquireCancellingOthers {
				break
			}
		}
	}
	if result.Kind != runstate.AcquireGranted && result.Kind != runstate.AcquireCancellingOthers {
		if err := trial.rollback(ctx, tx); err != nil {
			return runstate.AcquireSlotResponse{}, err
		}
	}
	if err := trial.release(ctx, tx); err != nil {
		return runstate.AcquireSlotResponse{}, err
	}
	if result.Kind == runstate.AcquireQueued {
		if binding.NodeID != "" {
			for _, group := range declarations {
				if group.QueueTimeoutMS != nil && *group.QueueTimeoutMS > 0 {
					tx.noteRunChange(t.team, binding.RunID)
					if _, err := tx.execContext(ctx, `UPDATE nodes SET group_wait_started_at=COALESCE(group_wait_started_at,?) WHERE team=? AND run_id=? AND node_id=?`, now.UnixNano(), t.team, binding.RunID, binding.NodeID); err != nil {
						return result, err
					}
					break
				}
			}
		}
		if err := clearAdmissionLevelTx(ctx, tx, t.team, binding.RunID, binding.NodeID); err != nil {
			return result, err
		}
		for _, key := range keys {
			group := declarations[key]
			if _, err := tx.execContext(ctx, `INSERT INTO concurrency_entries(team,key,capacity,last_write_run_id,last_write_node_id,updated_at) VALUES(?,?,?,?,?,?) ON CONFLICT(team,key) DO NOTHING`, t.team, key, max(group.Capacity, 1), binding.RunID, binding.NodeID, now.UnixNano()); err != nil {
				return result, err
			}
			if err := txPark(ctx, tx, t.team, ConcurrencyWaiter{Key: key, RunID: binding.RunID, NodeID: binding.NodeID, HolderID: id, Policy: onLimitQueue, Cost: max(group.Cost, 1), DeclaredCapacity: max(group.Capacity, 1)}, arrival, expires); err != nil {
				return result, err
			}
		}
	} else if result.Kind == runstate.AcquireGranted || result.Kind == runstate.AcquireCancellingOthers {
		if binding.NodeID != "" {
			tx.noteRunChange(t.team, binding.RunID)
		}
		if _, err := tx.execContext(ctx, `UPDATE admission_work SET granted=1 WHERE team=? AND run_id=? AND node_id=?`, t.team, binding.RunID, binding.NodeID); err != nil {
			return result, err
		}
		if _, err := tx.execContext(ctx, `UPDATE concurrency_holders SET queue_arrived_at=? WHERE team=? AND run_id=? AND node_id=? AND holder_id=?`, arrival, t.team, binding.RunID, binding.NodeID, id); err != nil {
			return result, err
		}
		result.Kind, result.HolderID, result.LeaseExpiresAt = runstate.AcquireGranted, id, time.Unix(0, expires)
	}
	if err := checkCapacityOwnerTx(ctx, tx, t.team, fence); err != nil {
		return result, err
	}
	for _, key := range lockKeys {
		if err := txCheckConcurrencyInvariants(ctx, tx, t.team, key, tx.now(ctx).UnixNano()); err != nil {
			return result, err
		}
	}
	return result, nil
}

func capacityDeclarationsTx(ctx context.Context, tx *storeTx, team Team, binding runstate.CapacityBinding, actor runstate.Actor, loadSpec func() (*claimSpec, error)) ([]string, map[string]runspec.Concurrency, error) {
	var groups []runspec.Concurrency
	var err error
	if binding.NodeID != "" {
		groups, err = capacityGroupsTx(ctx, tx, team, binding.RunID, binding.NodeID)
	} else {
		groups, err = planCapacityGroupsTx(ctx, tx, team, binding.RunID, loadSpec)
	}
	if err != nil {
		return nil, nil, err
	}
	keys := make([]string, 0, len(groups))
	declarations := make(map[string]runspec.Concurrency, len(groups))
	for _, group := range groups {
		key, err := capacityKeyTx(ctx, tx, actor.Authority, binding.RunID, binding.NodeID, group.Scope, group.Group)
		if err != nil {
			return nil, nil, err
		}
		keys = append(keys, key)
		declarations[key] = group
	}
	slices.Sort(keys)
	return slices.Compact(keys), declarations, nil
}

func settleAdmissionTx(ctx context.Context, tx *storeTx, team Team, b runstate.CapacityBinding, actor runstate.Actor, result runstate.AcquireSlotResponse) error {
	if b.NodeID == "" {
		snapshot, err := readSnapshotTx(ctx, tx, team, b.RunID)
		if err != nil {
			return err
		}
		outcome := runstate.NodeFailed
		if result.Kind == runstate.AcquireSkipped {
			outcome = runstate.NodeSkipped
		}
		for _, node := range snapshot.Nodes {
			if node.Status == runstate.StatusDone {
				continue
			}
			if _, err := transitionNodeStateTx(ctx, tx, team, nodeTransition{Ref: node.Ref, Actor: actor, To: outcome, Cause: causeAdmissionRefused, Extra: transitionExtra{Result: &runstate.NodeResult{Outcome: outcome, Reason: result.FailureReason}}}); err != nil {
				return err
			}
		}
		tx.noteRunChange(team, b.RunID)
		if _, err := tx.execContext(ctx, `UPDATE nodes SET expansion=CASE WHEN outcome IN ('success','memoized') THEN 'failed' ELSE 'none' END WHERE team=? AND run_id=? AND expansion='expected'`, team, b.RunID); err != nil {
			return err
		}
		_, err = transitionRunTx(ctx, tx, team, runstate.RunTransition{RunID: runspec.RunID(b.RunID), Actor: actor, Cause: runstate.RunFinish, Reason: result.FailureReason})
		return err
	}
	row, err := readNodeTx(ctx, tx, team, runspec.NodeRef{RunID: runspec.RunID(b.RunID), NodeID: runspec.NodeID(b.NodeID)})
	if err != nil {
		return err
	}
	outcome := runstate.NodeFailed
	if result.Kind == runstate.AcquireSkipped {
		outcome = runstate.NodeSkipped
	}
	attempt := row.Attempt
	_, err = transitionNodeTx(ctx, tx, team, nodeTransition{Ref: row.Ref, Actor: actor, To: outcome, Cause: runstate.CauseReport, SourceAttempt: &attempt, Extra: transitionExtra{Result: &runstate.NodeResult{Outcome: outcome, Reason: result.FailureReason}}})
	return err
}

func checkStartPermitTx(ctx context.Context, tx *storeTx, team Team, row runstate.NodeRow) error {
	if row.CancelRequestedAt != nil {
		return holderRefusal()
	}
	var granted bool
	err := tx.QueryRowContext(ctx, `SELECT granted=1 FROM admission_work WHERE team=? AND run_id=? AND node_id=? AND generation=? AND holder=? AND lease_expires_at>?`, team, row.Ref.RunID, row.Ref.NodeID, row.Generation, row.ClaimedBy, tx.now(ctx).UnixNano()).Scan(&granted)
	if errors.Is(err, sql.ErrNoRows) || err == nil && !granted {
		return holderRefusal()
	}
	return err
}

// RelinquishStart returns an unstarted award when the host cannot start or queue it.
// Readiness keeps its original timestamp so placement ranking does not restart.
func (t *Tenant) RelinquishStart(ctx context.Context, b runstate.CapacityBinding, actor runstate.Actor) error {
	return t.s.inTx(ctx, func(tx *storeTx) error {
		if err := checkCapacityUnitTx(ctx, tx, t.team, capacityFence{binding: b, actor: actor}); err != nil {
			return err
		}
		ref := runspec.NodeRef{RunID: runspec.RunID(b.RunID), NodeID: runspec.NodeID(b.NodeID)}
		row, err := readNodeTx(ctx, tx, t.team, ref)
		if err != nil {
			return err
		}
		if row.Status != runstate.StatusPending || row.ClaimedBy == "" {
			return holderRefusal()
		}
		ready, queued := row.ReadyAt, row.QueueStartedAt
		_, err = transitionNodeTx(ctx, tx, t.team, nodeTransition{Ref: ref, Actor: actor, To: nodePending, Cause: runstate.CauseRelease, SourceAttempt: &row.Attempt})
		if err != nil {
			return err
		}
		tx.noteRunChange(t.team, b.RunID)
		_, err = tx.execContext(ctx, `UPDATE nodes SET ready_at=?,queue_started_at=? WHERE team=? AND run_id=? AND node_id=?`, nullableTime(ready), nullableTime(queued), t.team, b.RunID, b.NodeID)
		return err
	})
}

func capacityScopeKey(runID, nodeID, scope, group, host string) (string, error) {
	level := "job"
	if nodeID == "" {
		level = "plan"
		if scope == "box" {
			return "", bindingRefusal()
		}
	}
	switch scope {
	case "global":
		return runspec.ConcurrencyKey(level, scope, "", group), nil
	case "run":
		return runspec.ConcurrencyKey(level, scope, runID, group), nil
	case "box":
		if host != "" {
			return runspec.ConcurrencyKey(level, scope, host, group), nil
		}
		return "", errLauncherHostPending
	}
	return "", bindingRefusal()
}

func capacityKeyTx(ctx context.Context, tx *storeTx, authority capability.AuthorityRef, runID, nodeID, scope, group string) (string, error) {
	if scope != "box" || nodeID == "" {
		return capacityScopeKey(runID, nodeID, scope, group, "")
	}
	chain, err := authorityChainTx(ctx, tx, authority, false)
	if err != nil {
		return "", err
	}
	c := chain[0].principal.Capability
	if c.Unit != "" && c.ExecutionHost != "" {
		return capacityScopeKey(runID, nodeID, scope, group, c.ExecutionHost)
	}
	if c.Unit != "" {
		for _, node := range chain {
			if capability.Launcher(node.principal.Capability) {
				return "", errLauncherHostPending
			}
		}
	}
	return "", bindingRefusal()
}

func admitReleaseTx(ctx context.Context, tx *storeTx, team Team, runID string, actor runstate.Actor, loadSpec func() (*claimSpec, error)) (bool, error) {
	t := &Tenant{s: tx.store, team: team}
	result, err := t.admitWorkTx(ctx, tx, runstate.CapacityBinding{RunID: runID, Generation: int64(actor.Owner.Generation)}, actor, loadSpec)
	if err != nil {
		return false, err
	}
	if result.Kind == runstate.AcquireSkipped || result.Kind == runstate.AcquireFailed {
		return false, settleAdmissionTx(ctx, tx, team, runstate.CapacityBinding{RunID: runID}, actor, result)
	}
	return result.Kind == runstate.AcquireGranted, nil
}

func clearAdmissionLevelTx(ctx context.Context, tx *storeTx, team Team, runID, nodeID string) error {
	for _, table := range []string{"concurrency_holders", "concurrency_waiters"} {
		if _, err := tx.execContext(ctx, `DELETE FROM `+table+` WHERE team=? AND run_id=? AND node_id=?`, team, runID, nodeID); err != nil {
			return err
		}
	}
	return nil
}

func discardAdmissionLevelTx(ctx context.Context, tx *storeTx, team Team, runID, nodeID string) error {
	if err := clearAdmissionLevelTx(ctx, tx, team, runID, nodeID); err != nil {
		return err
	}
	_, err := tx.execContext(ctx, `DELETE FROM admission_work WHERE team=? AND run_id=? AND node_id=?`, team, runID, nodeID)
	return err
}

func nullableTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return t.UnixNano()
}

// ReleaseEvaluation commits permission to evaluate an approval or source generators.
// Replays keep following an already released evaluation when plan capacity lapses.
func (t *Tenant) ReleaseEvaluation(ctx context.Context, ref runspec.NodeRef, actor runstate.Actor) (runstate.Applied, error) {
	var result runstate.Applied
	err := t.s.inBlobTx(ctx, func(tx *storeTx) error {
		var err error
		result, err = releaseEvaluationTx(ctx, tx, t.team, ref, actor)
		return err
	})
	return result, err
}

func releaseEvaluationTx(ctx context.Context, tx *storeTx, team Team, ref runspec.NodeRef, actor runstate.Actor) (result runstate.Applied, err error) {
	if err := prepareStateActorTx(ctx, tx, team, string(ref.RunID), actor); err != nil {
		return result, err
	}
	if err := lockStateRunTx(ctx, tx, team, string(ref.RunID)); err != nil {
		return result, err
	}
	if err := checkOwnerTx(ctx, tx, team, actor, string(ref.RunID)); err != nil {
		return result, err
	}
	row, err := readNodeTx(ctx, tx, team, ref)
	if err != nil {
		return result, err
	}
	kind := "job_expansion_ready"
	if row.Status == runstate.StatusPending && row.ReadyAt == nil && row.ClaimedBy == "" {
		var job nodewire.JobSpec
		if err := json.Unmarshal(row.Spec, &job); err != nil {
			return result, err
		}
		if job.Approval == nil {
			return result, holderRefusal()
		}
		kind = "job_approval_ready"
	} else if row.Status != runstate.StatusDone || row.Outcome != runstate.NodeSuccess && row.Outcome != runstate.NodeMemoized || row.Expansion != runstate.ExpansionExpected {
		return result, holderRefusal()
	}

	released, err := evaluationReleasedTx(ctx, tx, team, ref, kind, row.Generation)
	if err != nil {
		return result, err
	}
	if released {
		result.Replayed = true
		return result, nil
	}
	admitted, err := admitReleaseTx(ctx, tx, team, string(ref.RunID), actor, claimSpecLoader(ctx, tx, team, string(ref.RunID)))
	if err != nil {
		return result, err
	}
	if !admitted {
		result.Waiting = true
		return result, nil
	}
	return result, appendStateEventTx(ctx, tx, team, ref, kind, 0, evaluationRelease{Generation: row.Generation}, tx.now(ctx))
}

type evaluationRelease struct {
	Generation runspec.ClaimGeneration `json:"generation"`
}

func evaluationReleasedTx(ctx context.Context, tx *storeTx, team Team, ref runspec.NodeRef, kind string, generation runspec.ClaimGeneration) (bool, error) {
	var payload []byte
	err := tx.QueryRowContext(ctx, `SELECT payload FROM events WHERE team=? AND run_id=? AND node_id=? AND kind=? ORDER BY seq DESC LIMIT 1`, team, ref.RunID, ref.NodeID, kind).Scan(&payload)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var release evaluationRelease
	if err := json.Unmarshal(payload, &release); err != nil {
		return false, err
	}
	return release.Generation == generation, nil
}
