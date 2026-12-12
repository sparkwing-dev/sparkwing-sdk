package wingd

import (
	"errors"
	"time"

	"github.com/sparkwing-dev/sparkwing/internal/procgroup"

	"github.com/sparkwing-dev/sparkwing/internal/admission"
	"github.com/sparkwing-dev/sparkwing/pkg/wingwire"
)

type connRole int

const (
	roleNone connRole = iota
	roleWaiter
	roleHolder
)

func (r connRole) String() string {
	switch r {
	case roleWaiter:
		return "queued"
	case roleHolder:
		return "holding admission"
	default:
		return "idle"
	}
}

const maxFrame = 8 << 20

type conn struct {
	measurementPID   int
	measurementBirth string
	ticketID         string

	runID        string
	journalRunID string
	ownerRunID   string
	displayRunID string
	pipeline     string
	priority     int
	class        string
	pid          int
	role         connRole
	leaseID      admission.LeaseID
	members      []string
	resources    wingwire.HostResources
	sems         []string
	startAt      time.Time

	costSource         string
	repo               string
	expectedDurationMS int64
	driftWarning       string
	origin             wingwire.Origin

	stalled  bool
	lowSince time.Time

	expectedP99MS int64
	sampleCount   int

	holdSampledMS    int64
	holdSaturatedMS  int64
	contended        bool
	contentionReason string

	finalizable bool
}

func (c *conn) samplePID() int {
	if c.measurementPID == 0 {
		return c.pid
	}
	actual, err := admissionProcessBirth(c.measurementPID)
	if err != nil || actual != c.measurementBirth {
		return 0
	}
	return c.measurementPID
}

func (ticket *admissionTicket) measuredCommands() []int {
	if ticket == nil {
		return nil
	}
	var live []int
	for pid, cmd := range ticket.Commands {
		actual, err := procgroup.ProcessBirth(pid)
		if actual == cmd.Birth && err == nil && !cmd.Finished && admissionProcessRunning(pid) == nil {
			live = append(live, pid)
		}
		if errors.Is(err, procgroup.ErrProcessAbsent) || err == nil && actual != cmd.Birth {
			delete(ticket.Commands, pid)
		}
	}
	return live
}
