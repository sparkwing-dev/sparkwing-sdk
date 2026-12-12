package wingd

import (
	"cmp"
	"maps"
	"slices"
)

type reapReceipt struct {
	seconds, parentFloor float64
}

type reapedTransfer struct {
	seconds, unlinked float64
	receipts          map[processIdentity]reapReceipt
	uncertain         bool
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
				seconds := exit.Seconds + exit.reapedSeconds
				if _, terminal := c.final[p]; terminal {
					t.seconds += seconds
				} else {
					if t.receipts == nil {
						t.receipts = make(map[processIdentity]reapReceipt)
					}
					receipt := reapReceipt{seconds: seconds}
					if p == exit.parentChain[0] {
						receipt.parentFloor = exit.parentReapedSeconds
					}
					t.receipts[id] = receipt
				}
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
	for pid, row := range c.live {
		id := processIdentity{pid, row.startTicks}
		prior := before[pid]
		if prior.startTicks != row.startTicks {
			prior = processCPUReading{}
		}
		debit := debits[id]
		if len(prior.pendingReaps) == 0 && len(debit.receipts) == 0 {
			continue
		}
		if debit.receipts == nil {
			debit.receipts = make(map[processIdentity]reapReceipt)
		}
		for child, receipt := range prior.pendingReaps {
			if c.live[child.pid].startTicks != child.startTicks {
				debit.receipts[child] = receipt
			}
		}
		row.pendingReaps = debit.settleReceipts(prior.reapedSeconds, row.reapedSeconds)
		debits[id], c.live[pid] = debit, row
	}
	return debits, unlinked
}

// safety: settle the highest parent floor first. An older receipt could otherwise
// consume counter growth that is the only evidence of a later child's reap.
func (t *reapedTransfer) settleReceipts(previous, current float64) map[processIdentity]reapReceipt {
	ids := slices.SortedFunc(maps.Keys(t.receipts), func(a, b processIdentity) int {
		return cmp.Or(cmp.Compare(t.receipts[b].parentFloor, t.receipts[a].parentFloor), cmp.Compare(a.startTicks, b.startTicks), cmp.Compare(a.pid, b.pid))
	})
	available := current - previous - t.seconds
	settled := 0.0
	for _, id := range ids {
		receipt := t.receipts[id]
		if min(available, current-receipt.parentFloor)-settled+1e-9 >= receipt.seconds {
			settled += receipt.seconds
			delete(t.receipts, id)
		}
	}
	t.seconds += settled
	return t.receipts
}
