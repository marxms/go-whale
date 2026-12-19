package engine

import (
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

// FOLDING THE VENUE'S CANDLE UP THE TIMEFRAME CHAIN.
//
// The algorithms live in candle.FoldFromChildren / candle.CollectFoldChildren; this file owns the
// engine side: the buffer map, the write lock, the callbacks and the counters. A parent is
// REBUILT from its children every time, which is idempotent by construction — running it twice
// gives the same answer, so no delivery guarantee is required of the transport.

// FoldUp rebuilds every coarser bucket that contains the given child bucket, in order.
//
// Call it after a child bucket has been written. It walks the chain once, so one 5m close settles
// 15m through 1w in a single pass, and stops at the first level whose children are incomplete —
// beyond that point the data to build an exact bucket does not exist yet.
func (ce *CandleEngine) FoldUp(exchange, marketType, symbol, childTF string, childTS int64) {
	for _, step := range candle.FoldChain() {
		if step.Child != childTF {
			continue
		}
		parentTS := candle.BucketTimestamp(childTS, step.TF)
		if !ce.rebuildFromChildren(exchange, marketType, symbol, step, parentTS, false) {
			return
		}
		childTF, childTS = step.TF, parentTS
	}
}

// RepairAncestors rebuilds every coarser bucket containing each marked child bucket.
//
// FoldUp runs only for a live frame, so a closed parent otherwise keeps its pre-mark value and
// still claims HasGap=false. Call it outside the engine lock: FoldUp takes ce.mu itself.
func (ce *CandleEngine) RepairAncestors(exchange, marketType, childTF string, marks []MarkedGap) {
	for _, m := range marks {
		ce.FoldUp(exchange, marketType, m.Symbol, childTF, m.Timestamp)
		// FoldUp stops at the first level whose children are incomplete. A provisional child is
		// not foldable, but every ancestor that CONTAINS it is still unproven: mark the existing
		// ones so a coarser level cannot publish them as clean.
		ce.markAncestorsIncomplete(exchange, marketType, m.Symbol, childTF, m.Timestamp)
	}
}

// markAncestorsIncomplete marks every EXISTING ancestor that contains the given marked bucket,
// without rebuilding its values. Rebuilding from a provisional child is forbidden; leaving the
// ancestor unmarked is what made a coarser timeframe fold it as clean.
//
// THE CAUSE TRAVELS WITH THE MARK. A bucket marked while still OPEN lost only the volume
// accumulated during the hole — its prices are exact — so an ancestor that is also open stays
// volume-incomplete instead of being escalated to provisional. Escalating every level kept large
// bars unproven for hours after a restart (4h until the next boundary, 1d until midnight, 1w
// until Monday), because only a venue final frame clears a provisional mark. A CLOSED ancestor is
// a different claim: it can no longer be completed by the edge of the hole, so it is provisional.
func (ce *CandleEngine) markAncestorsIncomplete(exchange, marketType, symbol, childTF string, childTS int64) {
	now := time.Now().UnixMilli()
	kind := ce.gapKindAt(exchange, marketType, symbol, childTF, childTS)
	for _, step := range candle.FoldChain() {
		if step.Child != childTF {
			continue
		}
		parentTS := candle.BucketTimestamp(childTS, step.TF)
		parentMs, _ := candle.ParseTimeframeMs(step.TF)
		markKind := kind
		if parentMs > 0 && parentTS+parentMs <= now {
			markKind = candle.GapProvisional
		}
		key := CompositeKey{exchange, marketType, symbol, step.TF}
		var callback func()
		found := false
		ce.mu.Lock()
		if buf, ok := ce.buffers[key]; ok {
			for i := 0; i < buf.Len(); i++ {
				old, _ := buf.At(i)
				if old.Timestamp != parentTS {
					continue
				}
				found = true
				hasGap, gapKind := candle.MergeGapMark(old, candle.Candle{HasGap: true, GapKind: markKind})
				if hasGap == old.HasGap && gapKind == old.GapKind {
					kind = old.GapKind
					break
				}
				old.HasGap, old.GapKind = hasGap, gapKind
				buf.SetAt(i, old)
				kind = gapKind
				callback = ce.notifyGapChange(key, old, step, parentTS, now, false)
				break
			}
		}
		ce.mu.Unlock()
		if callback != nil {
			callback()
		}
		if !found {
			// No stored ancestor to carry the cause: the coarser level must not launder a missing
			// link into a volume-only promise.
			kind = candle.GapProvisional
		}
		childTF, childTS = step.TF, parentTS
	}
}

// gapKindAt returns a stored bucket's gap cause, or GapUnknown when the ring does not hold it.
func (ce *CandleEngine) gapKindAt(exchange, marketType, symbol, tf string, ts int64) candle.GapKind {
	ce.mu.RLock()
	defer ce.mu.RUnlock()
	buf, ok := ce.buffers[CompositeKey{exchange, marketType, symbol, tf}]
	if !ok {
		return candle.GapUnknown
	}
	if c := candle.FindByTimestamp(buf, ts); c != nil {
		return c.GapKind
	}
	return candle.GapUnknown
}

// notifyGapChange arms the revision callback for a completeness change on a stored parent. A bucket
// that has not closed yet is not announced. Call it while holding ce.mu.
func (ce *CandleEngine) notifyGapChange(
	key CompositeKey,
	revised candle.Candle,
	step candle.FoldStep,
	parentTS, now int64,
	existingOnly bool,
) func() {
	tfMs, _ := candle.ParseTimeframeMs(step.TF)
	if tfMs <= 0 || parentTS+tfMs > now {
		return nil
	}
	if existingOnly {
		ce.markSeedRepairLocked(key, parentTS)
		ce.metrics.incFoldSeedRevision()
	}
	fn := ce.onRevised
	if existingOnly && ce.onSeedRevised != nil {
		fn = ce.onSeedRevised
	}
	if fn == nil {
		return nil
	}
	return func() { fn(key, revised) }
}

// rebuildFromChildren recomputes one parent bucket and reports whether it was written.
func (ce *CandleEngine) rebuildFromChildren(exchange, marketType, symbol string, step candle.FoldStep, parentTS int64, existingOnly bool) bool {
	ce.mu.Lock()
	key := CompositeKey{exchange, marketType, symbol, step.TF}
	var callback func()
	// markedFn requests the post-close settled read for the parent this push CLOSES.
	var markedFn func(CompositeKey, int64)
	var markedTS int64
	defer func() {
		ce.mu.Unlock()
		if callback != nil {
			callback()
		}
		if markedFn != nil {
			markedFn(key, markedTS)
		}
	}()
	if existingOnly && candle.FindByTimestamp(ce.buffers[key], parentTS) == nil {
		return false
	}

	now := time.Now().UnixMilli()
	childBuf := ce.buffers[CompositeKey{exchange, marketType, symbol, step.Child}]
	kids, ok := candle.CollectFoldChildren(
		childBuf, step.Child, step.N, parentTS, now,
		ce.listingFloors[exchange+":"+marketType+":"+symbol],
	)
	if !ok {
		return false
	}
	parent := candle.FoldFromChildren(kids, parentTS)
	// The fold is the only writer of a derived timeframe, so without this the parent's freshness
	// watermark never advances and /health reports a healthy 5m beside a frozen 30m.
	ce.noteBucketTimestamp(exchange, marketType, step.TF, parentTS)

	// A folded bar that contradicts its children is never published as clean: marking keeps the
	// value fresh while telling consumers it is unproven, where refusing would freeze the bucket.
	if violations := candle.ValidateFoldedParent(parent, kids); len(violations) > 0 {
		for _, violation := range violations {
			ce.metrics.incCandleSanityViolation(exchange, marketType, step.TF, string(violation))
		}
		parent.HasGap = true
		if parent.GapKind != candle.GapProvisional {
			parent.GapKind = candle.GapProvisional
		}
	}

	buf := ce.getOrCreate(key)
	for i := 0; i < buf.Len(); i++ {
		old, _ := buf.At(i)
		if old.Timestamp != parentTS {
			continue
		}
		if old.Origin == candle.OriginNative {
			// A native parent keeps its VALUES, but completeness is its CHILDREN's claim — only when
			// the children's fold AGREES with what the venue stated. Complete children with the same
			// values prove the bucket and the mark clears: OR-ing the old mark (MergeGapMark) kept a
			// repaired parent marked forever — measured 2026-12-12, native 1h/2h/4h parents stayed
			// provisional long after every child was complete, silencing ~79% of the fleet's decisions.
			// A DIFFERING native value is the case the mark exists for: the venue's own record is
			// short against the fold (or a settle lowered it), so it stays marked until a settled read
			// heals it — complete children cannot vouch for a value they contradict.
			hasGap, gapKind := parent.HasGap, parent.GapKind
			if parent.HasGap || !candle.SameFoldValues(old, parent) {
				hasGap, gapKind = candle.MergeGapMark(old, parent)
			}
			if hasGap == old.HasGap && gapKind == old.GapKind {
				return true
			}
			gapChanged := old.HasGap != hasGap || old.GapKind != gapKind
			if old.HasGap && !hasGap {
				ce.metrics.incGapMarkCleared("fold_children")
			}
			old.HasGap, old.GapKind = hasGap, gapKind
			buf.SetAt(i, old)
			if gapChanged {
				callback = ce.notifyGapChange(key, old, step, parentTS, now, existingOnly)
			}
			return true
		}
		if candle.SameFoldValues(old, parent) {
			// Complete measured children establish derived provenance even when
			// the financial payload is unchanged. A completeness change is
			// observable; source/origin alone do not emit a revision.
			gapChanged := old.HasGap != parent.HasGap || old.GapKind != parent.GapKind
			if old.HasGap && !parent.HasGap {
				ce.metrics.incGapMarkCleared("fold_children")
			}
			old.Source, old.Origin, old.HasGap, old.GapKind = parent.Source, parent.Origin, parent.HasGap, parent.GapKind
			buf.SetAt(i, old)
			if gapChanged {
				callback = ce.notifyGapChange(key, old, step, parentTS, now, existingOnly)
			}
			return true
		}
		parent.CreatedAt, parent.LastUpdate = old.CreatedAt, now
		parent.LateTradeCount = old.LateTradeCount
		if old.HasGap && !parent.HasGap {
			ce.metrics.incGapMarkCleared("fold_children")
		}
		buf.SetAt(i, parent)
		callback = ce.notifyGapChange(key, parent, step, parentTS, now, existingOnly)
		return true
	}
	latest, hasLatest := buf.PeekLatest()
	if !hasLatest || parentTS > latest.Timestamp {
		parent.CreatedAt, parent.LastUpdate = now, now
		buf.Push(parent)
		if hasLatest {
			if ce.onClose != nil {
				fn, closed := ce.onClose, latest
				callback = func() { fn(key, closed) }
			}
			// This push closed the previous parent. A mark it carried can now be proven by a
			// settled read, exactly as on the native close path.
			if latest.HasGap {
				markedFn = ce.onClosedBucketMarked
				markedTS = latest.Timestamp
			}
		}
		return true
	}
	// The search above held the same lock and found no parent. This is insertion,
	// for which mergeHistorical returns no revision and never fabricates a close.
	ce.mergeHistorical(key, buf, parent, now)
	return true
}

// repairSeedAncestors visits each affected existing parent once per level.
func (ce *CandleEngine) repairSeedAncestors(exchange, marketType, symbol, childTF string, timestamps []int64) {
	for _, step := range candle.FoldChain() {
		if step.Child != childTF {
			continue
		}
		parents := candle.UniqueSortedParentTimestamps(step.TF, timestamps)
		// Avoid scanning the ring for every absent parent in a historical seed.
		// A parent that appears concurrently is built by its own producer; each
		// candidate still rechecks existence and children under the write lock.
		existing := make(map[int64]struct{})
		ce.mu.RLock()
		if buf := ce.buffers[CompositeKey{exchange, marketType, symbol, step.TF}]; buf != nil {
			for i := 0; i < buf.Len(); i++ {
				c, _ := buf.At(i)
				existing[c.Timestamp] = struct{}{}
			}
		}
		ce.mu.RUnlock()
		timestamps = timestamps[:0]
		for _, ts := range parents {
			if _, ok := existing[ts]; !ok {
				continue
			}
			if ce.rebuildFromChildren(exchange, marketType, symbol, step, ts, true) {
				timestamps = append(timestamps, ts)
			}
		}
		if len(timestamps) == 0 {
			return
		}
		childTF = step.TF
	}
}
