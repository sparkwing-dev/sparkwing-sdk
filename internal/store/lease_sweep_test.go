package store

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sparkwing-dev/sparkwing/internal/capability"
	"github.com/sparkwing-dev/sparkwing/internal/lease"
	"github.com/sparkwing-dev/sparkwing/internal/limits"
	"github.com/sparkwing-dev/sparkwing/internal/runspec"
	"github.com/sparkwing-dev/sparkwing/internal/runstate"
	"github.com/sparkwing-dev/sparkwing/pkg/match"
)

func TestSweepRecoversExpiredRunWhileAnotherJobRenews(t *testing.T) {
	s, demand, claim, now := renewalFixture(t, capability.UnitNode)
	tenant := &Tenant{s: s, team: claim.Team}
	ref := runspec.NodeRef{RunID: runspec.RunID(claim.RunID), NodeID: runspec.NodeID(claim.NodeID)}
	prefix := claim.Award.CapabilityPrefix
	actor := runstate.Actor{
		Kind: runstate.ActorHolder, Authority: capability.AuthorityRef{Kind: capability.AuthorityCapability, ID: prefix},
		CapabilityPrefix: prefix, NodeFence: runspec.NodeFence{RunID: ref.RunID, NodeID: ref.NodeID, Holder: claim.Award.Holder, Generation: claim.Award.Generation},
	}
	admitExecution(t, tenant, actor)
	if _, err := tenant.TransitionNode(t.Context(), StartNode{Ref: ref, Actor: actor, SourceAttempt: sourceAttempt(0)}); err != nil {
		t.Fatal(err)
	}
	operator := s.AsOperator()
	maintenanceRun(t, s, "expiring-run", 2, runstate.RunPending)
	if err := tenant.TestOnlySeedTrigger(t.Context(), Trigger{ID: "expiring-run", Pipeline: "pipeline", CreatedAt: *now}); err != nil {
		t.Fatal(err)
	}
	rewriteSchemaExec(t, s.db, "UPDATE triggers SET expires_at=? WHERE id=?", now.Add(time.Hour).UnixNano(), "expiring-run")
	demand.Target = &UnitRef{Kind: capability.UnitTrigger, RunID: "expiring-run"}
	expiringRun, err := operator.ClaimUnit(t.Context(), demand)
	if err != nil || expiringRun.RunID != "expiring-run" {
		t.Fatalf("claim second run: %q, %v", expiringRun.RunID, err)
	}

	synctest.Test(t, func(t *testing.T) {
		time.Sleep(now.Sub(time.Now()))
		originalClock := s.clock
		s.clock = time.Now
		defer func() { s.clock = originalClock }()
		keeper := lease.Keeper{
			Lease: limits.DefaultLease, Interval: limits.Renew(limits.DefaultLease), Attempt: limits.DefaultLease / 4,
			Renew: func(ctx context.Context) (lease.Beat, error) {
				beat, err := operator.RenewUnit(ctx, prefix, true)
				return lease.Beat{ExpiresAt: beat.ExpiresAt}, err
			},
		}
		ctx, stop := keeper.Run(t.Context())
		defer stop()
		sweep := func() []ReapedUnit {
			t.Helper()
			reaped, err := operator.ReapUnits(t.Context(), 32)
			if err != nil {
				t.Fatal(err)
			}
			return reaped
		}
		time.Sleep(time.Until(expiringRun.Award.LeaseExpiresAt) - time.Nanosecond)
		synctest.Wait()
		if reaped := sweep(); len(reaped) != 0 {
			t.Fatalf("sweep just before owner expiry: %+v", reaped)
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if reaped := sweep(); len(reaped) != 1 || reaped[0].RunID != expiringRun.RunID || !reaped[0].Requeued {
			t.Fatalf("sweep at the unrenewed owner's expiry: %+v", reaped)
		}
		time.Sleep(3 * limits.DefaultLease)
		synctest.Wait()
		if err := context.Cause(ctx); err != nil {
			t.Fatalf("keeper ended while job was active: %v", err)
		}
		if reaped := sweep(); len(reaped) != 0 {
			t.Fatalf("sweep during renewed lease: %+v", reaped)
		}
		row, err := tenant.ReadNode(t.Context(), ref)
		if err != nil || row.Status != runstate.StatusRunning || row.Generation != claim.Award.Generation || row.Disruptions != 0 || row.Attempt != 1 || row.LeaseExpiresAt == nil {
			t.Fatalf("renewed job: %+v, %v", row, err)
		}
		stop()
		time.Sleep(time.Until(*row.LeaseExpiresAt) - time.Nanosecond)
		if reaped := sweep(); len(reaped) != 0 {
			t.Fatalf("sweep just before job expiry: %+v", reaped)
		}
		time.Sleep(time.Nanosecond)
		if reaped := sweep(); len(reaped) != 1 || !reaped[0].Requeued || reaped[0].RunID != claim.RunID || reaped[0].NodeID != claim.NodeID || reaped[0].Generation != int64(claim.Award.Generation) {
			t.Fatalf("sweep at job expiry: %+v", reaped)
		}
	})
}

func TestOwnerRenewalKeepsSelfClaimLiveAfterDirectHeartbeatStops(t *testing.T) {
	s, _, owner, now := renewalFixture(t, capability.UnitTrigger)
	s.claimProfiles = claimProfileFake{profile: match.Profile{Labels: []string{"team-4cpu"}}}
	operator := s.AsOperator()
	tenant := &Tenant{s: s, team: owner.Team}
	ref := runspec.NodeRef{RunID: runspec.RunID(owner.RunID), NodeID: "job"}
	actorFor := func(prefix string) runstate.Actor {
		t.Helper()
		principal, err := operator.ResolveAuthority(t.Context(), capability.AuthorityRef{Kind: capability.AuthorityCapability, ID: prefix})
		if err != nil {
			t.Fatal(err)
		}
		_, actor, err := renewalActor(principal.Capability)
		if err != nil {
			t.Fatal(err)
		}
		return actor
	}
	self, err := tenant.ReconcileNode(t.Context(), ReconcileRequest{Ref: ref, Actor: actorFor(owner.Award.CapabilityPrefix), Policy: runstate.SourceNone})
	if err != nil || self.Kind != runstate.Execute || self.Claim == nil {
		t.Fatalf("self claim: %v, %v", self.Kind, err)
	}
	holder := actorFor(self.Claim.CapabilityPrefix)
	*now = now.Add(time.Second)
	if _, err := operator.RenewUnit(t.Context(), self.Claim.CapabilityPrefix, false); err != nil {
		t.Fatal(err)
	}
	admitExecution(t, tenant, holder)
	if _, err := tenant.TransitionNode(t.Context(), StartNode{Ref: ref, Actor: holder, SourceAttempt: sourceAttempt(0)}); err != nil {
		t.Fatal(err)
	}
	lastDirectRenewal := *now
	for range 12 {
		*now = now.Add(limits.Renew(limits.DefaultLease))
		if _, err := operator.RenewUnit(t.Context(), owner.Award.CapabilityPrefix, false); err != nil {
			t.Fatal(err)
		}
		if reaped, err := operator.ReapUnits(t.Context(), 10); err != nil || len(reaped) != 0 {
			t.Fatalf("live self-claim: %+v, %v", reaped, err)
		}
	}
	lastUsedAt := func(prefix string) time.Time {
		t.Helper()
		var used int64
		if err := s.db.QueryRowContext(t.Context(), "SELECT last_used_at FROM capabilities WHERE prefix=?", prefix).Scan(&used); err != nil {
			t.Fatal(err)
		}
		return time.Unix(0, used)
	}
	if got := lastUsedAt(self.Claim.CapabilityPrefix); !got.Equal(lastDirectRenewal) {
		t.Errorf("last direct job renewal = %v, want %v", got, lastDirectRenewal)
	}
	if got := lastUsedAt(owner.Award.CapabilityPrefix); !got.Equal(*now) {
		t.Errorf("last owner renewal = %v, want %v", got, *now)
	}
	row, err := tenant.ReadNode(t.Context(), ref)
	if err != nil || row.LeaseExpiresAt == nil || !row.LeaseExpiresAt.After(*now) || row.Status != runstate.StatusRunning {
		t.Fatalf("job lease after owner renewal: %+v, %v", row, err)
	}
}
