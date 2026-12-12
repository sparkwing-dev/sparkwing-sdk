package wingd

type reapedTransfer struct {
	seconds, unlinked, receiptSeconds float64
	uncertain                         bool
}

type reapCensus struct {
	live  map[int]processCPUReading
	final map[processIdentity]commandCPUReading
}

func (c reapCensus) owner(id processIdentity) (int, bool) {
	if id.pid <= 0 || id.startTicks == 0 {
		return 0, false
	}
	if exit, ok := c.final[id]; ok {
		return exit.Owner, true
	}
	row := c.live[id.pid]
	return row.owner, row.startTicks == id.startTicks
}

// safety: a reap transfers the child's lifetime CPU into its parent's counter. Debit the
// lifetime already observed at the closest parent that still has a reading.
func (c reapCensus) transfers(before map[int]processCPUReading) (map[processIdentity]reapedTransfer, float64) {
	debits := make(map[processIdentity]reapedTransfer)
	var unlinked float64
	for id, exit := range c.final {
		if c.live[id.pid].startTicks == id.startTicks {
			continue
		}
		linked := false
		for _, p := range exit.parentChain {
			if _, ok := c.owner(p); ok {
				t := debits[p]
				t.seconds += exit.Seconds + exit.reapedSeconds
				t.receiptSeconds += exit.Seconds + exit.reapedSeconds
				debits[p] = t
				linked = true
				break
			}
		}
		parents := exit.parentChain
		if !linked && id.pid != 1 && (len(parents) == 0 || parents[len(parents)-1].pid != 1) {
			// safety: an unidentified parent may already include this child's CPU.
			t := debits[id]
			t.unlinked = exit.Seconds + exit.reapedSeconds
			debits[id] = t
			unlinked += t.unlinked
		}
	}
	nearest := make(map[processIdentity]processIdentity)
	var path []processIdentity
	for pid, row := range before {
		if _, present := c.owner(processIdentity{pid, row.startTicks}); present {
			continue
		}
		p := processIdentity{row.parentPID, row.parentStartTicks}
		path = path[:0]
		for p.pid > 0 && p.startTicks != 0 {
			if _, present := c.owner(p); present {
				break
			}
			if known, found := nearest[p]; found {
				p = known
				break
			}
			prior := before[p.pid]
			if prior.startTicks != p.startTicks {
				p = processIdentity{}
				break
			}
			nearest[p] = processIdentity{}
			path = append(path, p)
			p = processIdentity{prior.parentPID, prior.parentStartTicks}
		}
		for _, id := range path {
			nearest[id] = p
		}
		if owner, found := c.owner(p); found {
			t := debits[p]
			t.seconds += row.cpuSeconds + row.reapedSeconds
			t.uncertain = t.uncertain || row.reapsUncertain || row.owner <= 0 || owner <= 0
			debits[p] = t
		}
	}
	return debits, unlinked
}
