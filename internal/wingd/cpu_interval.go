package wingd

import (
	"runtime"
	"time"
)

type commandPhase uint8

const (
	commandEnrolled commandPhase = iota
	commandSampled
	commandFinished
)

func readCommandCPU(pid int, birth string, terminal bool) (commandCPUReading, error) {
	if terminal {
		return inspectCommandCPU(pid, birth, commandFinished)
	}
	return inspectCommandCPU(pid, birth, commandEnrolled)
}

type commandCounters struct {
	At              time.Time `json:"at"`
	Self            float64   `json:"self"`
	Children        float64   `json:"children"`
	FamilyUncertain bool      `json:"family_uncertain,omitempty"`
}

type commandCPUReading struct {
	PID, Owner                 int
	StartTicks                 uint64
	Birth, Finished, HeldSince time.Time
	Seconds, reapedSeconds     float64
	familyUncertain            bool
	registered                 *commandCounters
	parentChain                []processIdentity
}

type processCPUReading struct {
	anchor                          bool
	anchorSince                     time.Time
	token                           string
	birth, earliestBirth            time.Time
	startTicks, parentStartTicks    uint64
	parentPID, owner                int
	ownerSince                      time.Time
	cpuSeconds, reapedSeconds       float64
	pendingReapSeconds              float64
	parentUncertain, reapsUncertain bool
	familyBaseline                  bool
	registrationAt                  time.Time
}

type processCensus struct {
	before, after, rows map[int]processCPUReading
}

// safety: ancestry spans multiple kernel reads. A changing link invalidates its
// subtree's ancestry and its ancestors' reaped-child totals.
func (c processCensus) assign(roots []OwnedRoot, previous map[int]processCPUReading, scanStart time.Time) {
	parents := make(map[int]int, len(c.rows))
	uncertain := make(map[int]bool)
	mark := func(tree map[int]processCPUReading, pid int, visited map[int]bool) {
		for pid > 0 && !visited[pid] {
			visited[pid], uncertain[pid] = true, true
			pid = tree[pid].parentPID
		}
	}
	moved, missing := make(map[int]bool), make(map[int]bool)
	for pid, last := range c.after {
		old := c.before[pid]
		if old.startTicks != last.startTicks || old.parentPID != last.parentPID {
			mark(c.after, last.parentPID, moved)
		}
	}
	for pid, old := range c.before {
		last := c.after[pid]
		if old.startTicks == 0 || old.startTicks != last.startTicks {
			mark(c.before, old.parentPID, missing)
			delete(c.rows, pid)
			continue
		}
		row, ok := c.rows[pid]
		if !ok {
			mark(c.before, old.parentPID, missing)
			continue
		}
		if row.parentUncertain || last.parentUncertain || row.parentPID != last.parentPID || c.before[row.parentPID].startTicks != c.after[row.parentPID].startTicks {
			mark(c.before, old.parentPID, missing)
			row.parentUncertain = true
			row.parentPID = 0
		}
		row.parentStartTicks = c.before[row.parentPID].startTicks
		c.rows[pid] = row
		parents[pid] = row.parentPID
	}
	anchors := make(map[int]struct{})
	destinations := make(map[int]int)
	since := make(map[int]time.Time)
	enrolled := make(map[int]time.Time)
	registrations := make(map[int]*commandCounters)
	valid := func(pid int, token string) bool {
		row, ok := c.rows[pid]
		return ok && (token == "" || row.token == token)
	}
	for _, r := range roots {
		if valid(r.PID, r.Births[r.PID]) {
			anchors[r.PID] = struct{}{}
			destinations[r.PID] = r.PID
			enrolled[r.PID] = r.HeldSince
		}
		since[r.PID] = r.HeldSince
	}
	for _, r := range roots {
		for _, pid := range r.Members {
			if valid(pid, r.Births[pid]) {
				if b := r.registered[pid]; b != nil {
					registrations[pid] = b
				}
				if _, primary := destinations[pid]; !primary {
					anchors[pid] = struct{}{}
					destinations[pid] = r.PID
					enrolled[pid] = r.HeldSince
					if b := r.registered[pid]; b != nil {
						enrolled[pid] = b.At
					}
				}
			}
		}
	}
	owners := ownersByNearestRoot(parents, anchors)
	for pid, row := range c.rows {
		anchor := owners[pid]
		row.anchor = pid == anchor
		row.owner = destinations[anchor]
		row.anchorSince = enrolled[anchor]
		row.ownerSince = since[row.owner]
		row.reapsUncertain = row.reapsUncertain || uncertain[pid]
		if b := registrations[pid]; b != nil {
			row.registrationAt = b.At
			prior := previous[pid]
			row.familyBaseline = prior.startTicks == row.startTicks && prior.registrationAt.Equal(b.At) && prior.familyBaseline ||
				!scanStart.Before(b.At) && !row.reapsUncertain
		}
		c.rows[pid] = row
	}
}

func continuouslyHeld(pid int, before, after map[int]processCPUReading) bool {
	for steps := 0; pid > 0 && steps < len(after); steps++ {
		old, now := before[pid], after[pid]
		if old.startTicks == 0 || old.startTicks != now.startTicks || old.owner == 0 {
			return false
		}
		if old.anchor && now.anchor && old.owner == now.owner && old.ownerSince.Equal(now.ownerSince) && old.anchorSince.Equal(now.anchorSince) {
			return true
		}
		if old.parentUncertain || now.parentUncertain || old.parentPID != now.parentPID || old.parentStartTicks == 0 || old.parentStartTicks != now.parentStartTicks {
			return false
		}
		pid = now.parentPID
	}
	return false
}

func intervalCPU(before, after map[int]processCPUReading, roots []OwnedRoot, exits []commandCPUReading, start, end time.Time, cores float64) map[int]float64 {
	seconds := end.Sub(start).Seconds()
	coresByRoot := make(map[int]float64)
	if start.IsZero() || seconds <= 0 || cores <= 0 {
		return coresByRoot
	}
	c := reapCensus{live: after, final: make(map[processIdentity]commandCPUReading)}
	for _, e := range exits {
		prior := before[e.PID]
		// safety: a receipt for an earlier exit still identifies CPU its parent can inherit on reap.
		sameRegistration := e.registered != nil && prior.startTicks == e.StartTicks && prior.registrationAt.Equal(e.registered.At)
		if !e.Finished.After(end) && (e.Finished.After(start) || sameRegistration) {
			c.final[processIdentity{e.PID, e.StartTicks}] = e
		}
	}
	debits, unlinked := c.transfers(before)
	for pid, row := range after {
		prior := before[pid]
		if prior.startTicks != row.startTicks {
			continue
		}
		id := processIdentity{pid, row.startTicks}
		debit := debits[id]
		debit.seconds += prior.pendingReapSeconds
		if pending := prior.pendingReapSeconds + debit.receiptSeconds; pending > 0 {
			// safety: an exit receipt can precede the parent's wait. Carry its debit
			// forward until the parent's reaped CPU counter grows enough to cover it.
			growth := max(0, row.reapedSeconds-prior.reapedSeconds)
			row.pendingReapSeconds = min(pending, max(0, debit.seconds-growth))
			after[pid] = row
		}
		if prior.pendingReapSeconds > 0 {
			debits[id] = debit
		}
	}
	registrations := make(map[int]*commandCounters)
	for _, r := range roots {
		for pid, registration := range r.registered {
			if row := after[pid]; row.owner == r.PID && row.token == r.Births[pid] {
				registrations[pid] = registration
			}
		}
	}
	credit := func(pid int, row processCPUReading, registration *commandCounters, terminal bool) {
		if row.owner <= 0 {
			return
		}
		prior := before[pid]
		same := prior.startTicks != 0 && prior.startTicks == row.startTicks
		registeredBefore := registration != nil && same && prior.owner == row.owner && prior.registrationAt.Equal(registration.At)
		heldThroughout := prior.ownerSince.Equal(row.ownerSince) || !row.ownerSince.IsZero() && !row.ownerSince.After(start)
		covered := registeredBefore || same && prior.owner == row.owner && heldThroughout && (row.parentPID == prior.parentPID && row.parentStartTicks == prior.parentStartTicks || registration != nil || pid == row.owner)
		enrolled := registration != nil && !registration.At.Before(start) && !registration.At.After(end)
		newborn := !same && !row.earliestBirth.IsZero() && !row.earliestBirth.Before(start) && !row.earliestBirth.Before(row.anchorSince) && !row.earliestBirth.Before(row.ownerSince) && !row.earliestBirth.After(end)
		// safety: a nested enrollment can change the nearest root while a stable ancestor
		// still proves that the entire interval belongs to the workload.
		if !covered && same && enrolled {
			covered = continuouslyHeld(pid, before, after)
		}
		if !covered && !enrolled && !newborn {
			if !terminal || !same || prior.owner != row.owner || !prior.ownerSince.Equal(row.ownerSince) {
				return
			}
		}
		selfFloor, childFloor := 0., 0.
		if same {
			selfFloor, childFloor = prior.cpuSeconds, prior.reapedSeconds
		}
		if registration != nil && !covered {
			selfFloor = max(selfFloor, registration.Self)
			childFloor = max(childFloor, registration.Children)
		}
		self := row.cpuSeconds - selfFloor
		firstSight := !same && registration == nil
		if self < 0 || firstSight && self > seconds*cores {
			return
		}
		ownedSeconds := self
		debit := debits[processIdentity{pid, row.startTicks}]
		children := row.reapedSeconds - childFloor - debit.seconds - (unlinked - debit.unlinked)
		if children > 0 && !debit.uncertain && !row.reapsUncertain && (!same || !prior.reapsUncertain) && (registration == nil || !registration.FamilyUncertain || registeredBefore && prior.familyBaseline) && (!firstSight || children+ownedSeconds <= seconds*cores) {
			ownedSeconds += children
		}
		coresByRoot[row.owner] += ownedSeconds / seconds
	}
	for pid, row := range after {
		if _, final := c.final[processIdentity{pid, row.startTicks}]; !final {
			credit(pid, row, registrations[pid], false)
		}
	}
	for id, e := range c.final {
		row := before[id.pid]
		row.startTicks = e.StartTicks
		row.birth, row.earliestBirth = e.Birth, e.Birth
		row.owner, row.ownerSince = e.Owner, e.HeldSince
		row.anchorSince = e.HeldSince
		if e.registered != nil {
			row.anchorSince = e.registered.At
		}
		row.cpuSeconds, row.reapedSeconds = e.Seconds, e.reapedSeconds
		row.reapsUncertain = e.familyUncertain || after[id.pid].startTicks == id.startTicks && after[id.pid].reapsUncertain
		if e.Finished.After(start) {
			credit(id.pid, row, e.registered, true)
		}
		if sampled := after[id.pid]; sampled.startTicks == id.startTicks {
			// safety: the next reap transfers the child's final CPU total, even when the exit preceded this window.
			sampled.cpuSeconds, sampled.reapedSeconds = e.Seconds, e.reapedSeconds
			after[id.pid] = sampled
		}
	}
	return coresByRoot
}

func (d *Daemon) sampleNativeInterval(p *platformSampler, cores float64, collect func() (processCensus, bool)) (HostStat, map[int]float64, bool, error) {
	stat, err := sampleHost()
	if err != nil {
		return stat, nil, false, err
	}
	scanStart := time.Now()
	census, read := collect()
	// safety: registration and exit handlers must agree on which side of this host reading they committed.
	d.mu.Lock()
	roots := d.holderSampleLocked()
	if read {
		census.refreshRegistrations(roots, time.Time{})
	}
	stat.BusyCores, stat.CPUMeasured = p.cpu.busyCores(stat.TotalCores)
	end := time.Now()
	start := p.readAt
	if p.cpu.unchanged && !start.IsZero() {
		stat.repeatedCPU = true
		d.mu.Unlock()
		return stat, nil, false, nil
	}
	// safety: reporters hold exited commands until acknowledged. On systems
	// with a kernel exit timestamp, this second read closes the gap between
	// the last per-command reading and the host counter.
	if read && (runtime.GOOS == "darwin" || runtime.GOOS == "windows") {
		census.refreshRegistrations(roots, end)
	}
	exits := d.commandExits
	d.commandExits = nil
	d.mu.Unlock()
	stat.CPUWindowStart, stat.CPUWindowEnd = start, end
	census.assign(roots, p.previous, scanStart)
	by := intervalCPU(p.previous, census.rows, roots, exits, start, end, cores)
	measured := read && p.previous != nil && !start.IsZero()
	p.previous, p.readAt = census.rows, end
	for _, rate := range by {
		stat.ownedBusyCores += rate
	}
	return stat, by, measured, nil
}

// safety: a command can exit after its row was read. Its reporter keeps the process
// queryable until the daemon acknowledges the receipt. Refresh enrolled
// identities before closing, including any that joined during enumeration.
func (c processCensus) refreshRegistrations(roots []OwnedRoot, finishedBy time.Time) {
	phase := commandSampled
	if !finishedBy.IsZero() {
		phase = commandFinished
	}
	var parents map[int]bool
	for _, r := range roots {
		for pid, b := range r.registered {
			if b == nil {
				continue
			}
			token := r.Births[pid]
			v, err := inspectCommandCPU(pid, token, phase)
			if err != nil || phase == commandFinished && v.Finished.After(finishedBy) {
				continue
			}
			row := c.rows[pid]
			if row.startTicks != v.StartTicks {
				row = processCPUReading{startTicks: v.StartTicks, birth: v.Birth, token: token, parentUncertain: true}
				c.before[pid], c.after[pid] = row, row
			}
			if row.reapedSeconds != v.reapedSeconds {
				// safety: a child present in the earlier census could now be in the parent's total.
				if parents == nil {
					parents = make(map[int]bool)
					for _, child := range c.rows {
						parents[child.parentPID] = true
					}
				}
				row.reapsUncertain = row.reapsUncertain || parents[pid]
			}
			row.cpuSeconds, row.reapedSeconds = v.Seconds, v.reapedSeconds
			c.rows[pid] = row
		}
	}
}
