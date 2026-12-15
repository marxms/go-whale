package engine

import (
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

// ApplyRepair merges one repaired (REST / gap-recovery) candle into a bucket the ring still
// retains and reports whether the engine kept it. A bucket outside the ring's timestamp range is
// NOT written to memory: creating a buffer the engine never had would make a projection write
// look like live data, so the caller persists those buckets to the projection tier only.
//
// THE MERGE RULES ARE THE EXISTING ONES. A closed bucket dispatches on the declared source (a
// delta accumulates, and a bucket the venue owns refuses a REST overwrite); a SETTLED record for a
// bucket the wall clock has closed goes through the seed union instead, because authority
// REPLACES a reconstruction rather than MAX-merging against it. The open (newest) bucket goes
// through the same merge as SeedCurrentBucketCandle. A repair that changes the record publishes
// onRevised AT MOST ONCE, and the derived ancestors are rebuilt after ce.mu is released, because
// the rebuild takes the lock itself.
//
// CONFIRMATION. A settled record that leaves the bucket marked reports OnRepairConfirmationNeeded:
// the read just applied is the reconstruction the mark distrusts, so a SECOND independent settled
// read is required to clear it. When a repair does clear the mark, the ancestors are rebuilt from
// the now-settled child instead of being re-marked provisional.
//
// IDEMPOTENT. A repair whose merge would leave the record unchanged is not written back and does
// not touch its ancestors: otherwise a retried REST repair would bump LateTradeCount/LastUpdate
// and publish a second revision for the same values.
func (ce *CandleEngine) ApplyRepair(exchange, marketType, symbol, tf string, c candle.Candle) bool {
	key := CompositeKey{exchange, marketType, symbol, tf}
	now := time.Now().UnixMilli()
	tfMs, _ := candle.ParseTimeframeMs(tf)

	var publish func()
	repairAncestors := false
	// storedMarked and appliedMarked describe the bucket BEFORE and AFTER the merge. A bucket that
	// remains marked after a settled record landed is exactly the one that needs a SECOND
	// independent read: the read just applied is the reconstruction the mark distrusts, so it
	// cannot clear its own mark. A bucket that was marked and is no longer marked is a CONFIRMED
	// repair, and its ancestors must be rebuilt rather than re-condemned.
	storedMarked := false
	appliedMarked := false
	confirm := false
	var confirmFn func(CompositeKey, int64)

	ce.mu.Lock()

	buf, ok := ce.buffers[key]
	if !ok {
		ce.mu.Unlock()
		return false
	}
	oldest, hasOldest := buf.Oldest()
	latest, hasLatest := buf.PeekLatest()
	if !hasOldest || !hasLatest || c.Timestamp < oldest.Timestamp || c.Timestamp > latest.Timestamp {
		ce.mu.Unlock()
		return false
	}
	confirmFn = ce.onRepairConfirm
	authoritative := candle.IsAuthoritativeClosedTotal(c, tfMs, now)

	switch {
	case c.Timestamp == latest.Timestamp:
		// The open bucket follows SeedCurrentBucketCandle exactly, and is not a revision target:
		// that method already publishes it through the tier's snapshot, and a same-bucket REST
		// total is not a correction of an already-closed bucket.
		storedMarked = latest.HasGap
		applied := ce.seedCurrentBucketLocked(key, c, now)
		repairAncestors = !sameRepairRecord(latest, applied)
		appliedMarked = applied.HasGap
		confirm = appliedMarked && authoritative
	default:
		found := false
		for i := 0; i < buf.Len(); i++ {
			stored, _ := buf.At(i)
			if stored.Timestamp != c.Timestamp {
				continue
			}
			found = true
			merged := candle.MergeLateIntoClosed(stored, c, now)
			if authoritative {
				// A settled exchange record is the bucket, not a competitor to MAX against it. The
				// seed union also owns the confirmation rule: two independent settled reads that
				// measure the same values clear the mark, a single read never does.
				merged = candle.UnionSeedInto(stored, c, tfMs, now)
				if stored.HasGap && !merged.HasGap {
					ce.metrics.incGapMarkCleared("confirmed_rest_read")
				}
			}
			if sameRepairRecord(stored, merged) {
				// A repeated repair writes and publishes nothing. It may still leave a MARKED
				// bucket needing its SECOND independent read: a record seeded by REST on a
				// previous boot, re-marked at this boot, matches the first gap-recovery read
				// exactly. Returning here without a confirmation stranded the mark forever,
				// because no later read could change the record either.
				confirm = authoritative && stored.HasGap
				break
			}
			buf.SetAt(i, merged)
			reason := lateReasonAdditive
			if candle.IsTotalSource(c.Source) {
				reason = lateReasonMaxTotal
			}
			ce.metrics.incLateUpdate(key.Exchange, key.MarketType, key.Timeframe, reason)
			repairAncestors = true
			storedMarked = stored.HasGap
			appliedMarked = merged.HasGap
			confirm = appliedMarked && authoritative
			publish = ce.revisionPublisher(key, merged)
			break
		}
		if !found {
			// An interior hole: mergeHistorical inserts the bucket at its sorted position. The
			// insertion is not a correction, but it is a value the projection has never seen, so
			// it is published once for the engine to remain the single writer.
			ce.mergeHistorical(key, buf, c, now)
			if inserted := candle.FindByTimestamp(buf, c.Timestamp); inserted != nil {
				repairAncestors = true
				appliedMarked = inserted.HasGap
				publish = ce.revisionPublisher(key, *inserted)
			}
		}
	}

	ce.mu.Unlock()

	if publish != nil {
		publish()
	}
	if repairAncestors {
		// The ancestor rebuild takes ce.mu itself, so it MUST run after the unlock.
		if storedMarked && !appliedMarked {
			// The child was just CONFIRMED. FoldUp REBUILDS the ancestors from complete children;
			// RepairAncestors would re-condemn them as provisional, leaving a confirmed bucket's
			// parents unproven with nothing left to clear them.
			ce.FoldUp(exchange, marketType, symbol, tf, c.Timestamp)
		} else {
			// The repaired child is unproven evidence, so every ancestor containing it is too.
			// This covers a first repair (still marked) and an ordinary repair of an unmarked
			// bucket alike: only a second settled read may declare the record proven.
			ce.RepairAncestors(exchange, marketType, tf, []MarkedGap{{Symbol: symbol, Timestamp: c.Timestamp}})
		}
	}
	if confirm && confirmFn != nil {
		confirmFn(key, c.Timestamp)
	}
	return true
}

// revisionPublisher arms the revision callback for a changed record. Call it while holding ce.mu
// so the callback field is read consistently; it is fired after the lock is released.
func (ce *CandleEngine) revisionPublisher(key CompositeKey, revised candle.Candle) func() {
	fn := ce.onRevised
	if fn == nil {
		return nil
	}
	return func() { fn(key, revised) }
}

// sameRepairRecord reports whether a merge produced a record the ring already holds. It ignores
// the bookkeeping every merge touches (CreatedAt, LastUpdate, LateTradeCount) and compares the
// measured values, the completeness mark and the provenance label.
func sameRepairRecord(a, b candle.Candle) bool {
	return candle.SameFoldValues(a, b) &&
		a.SideUnknownCount == b.SideUnknownCount &&
		a.HasGap == b.HasGap && a.GapKind == b.GapKind &&
		a.Source == b.Source
}
