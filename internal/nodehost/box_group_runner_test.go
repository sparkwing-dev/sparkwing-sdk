package nodehost_test

import (
	"context"
	"testing"

	"github.com/sparkwing-dev/sparkwing/internal/capability"
	"github.com/sparkwing-dev/sparkwing/internal/controllerwire"
	"github.com/sparkwing-dev/sparkwing/internal/nodehost"
	"github.com/sparkwing-dev/sparkwing/internal/runners"
)

type groupOwners struct {
	claimed       int
	first, second func(context.Context) error
}

func (o *groupOwners) Claim(context.Context, controllerwire.ClaimRequest) (controllerwire.ClaimResponse, error) {
	id := "first"
	if o.claimed == 1 {
		id = "second"
	}
	o.claimed++
	return controllerwire.ClaimResponse{Claim: &controllerwire.ClaimedUnit{Unit: capability.UnitTrigger, UnitID: id, RunID: id, Capability: "private"}}, nil
}

func (o *groupOwners) Host(ctx context.Context, unit controllerwire.ClaimedUnit) error {
	if unit.RunID == "first" {
		return o.first(ctx)
	}
	return o.second(ctx)
}

func TestBoxGroupProgressWhenAnotherOwnerTakesTheRunnerSlot(t *testing.T) {
	nodehost.CheckBoxGroupHandoff(t, func(ctx context.Context, first, second func(context.Context) error) error {
		owners := &groupOwners{first: first, second: second}
		loop := runners.Loop{
			Config:     runners.LoopConfig{Version: "v1.0.0", MaxConcurrent: 1, MaxClaims: 2, Kinds: []capability.UnitKind{capability.UnitTrigger}},
			Controller: owners, Host: owners, CheckVersion: func(context.Context, string) error { return nil },
		}
		return loop.Run(ctx)
	})
}
