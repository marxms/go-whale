package engine

import "github.com/marxms/go-whale/internal/candle"

// reconcileWindow is how many closed parent buckets back the pass looks. The decision guard
// reads the last closed bucket, but a mark on the one before it marks the coarser parent that
// contains it — measured on NVDL: a 19:00 1h mark (one bucket back at 21:24) kept the 4h parent
// provisional and silenced every SWING/SLOWSWING decision. Four covers a close plus the
// repairs that follow it without growing the scan.
const reconcileWindow = 4

// ReconcileDerivedMarks rebuilds recent CLOSED derived parents that are marked, from their
// children. A parent's mark is only valid evidence while a child is marked or missing: a mark
// left behind after the children were repaired (or imported marked from the durable store at
// boot) has no child to justify it and silences every decision on that screen. Measured
// 2026-12-12: ~79% of the fleet's decision evidence was UNAVAILABLE with orphaned 1h/2h/4h/1d
// parent marks while every child was complete.
//
// The fold chain is visited ASCENDING, so a lower parent is rebuilt (and cleared) before the
// coarser parent that consumes it as a child. It is a no-op for an unmarked parent, for a
// parent whose children are still incomplete (rebuildFromChildren refuses) and for a TF this
// process does not derive (no buffer). Cheap: bounded in-memory reads per level; the rebuild
// only runs for a marked parent.
func (ce *CandleEngine) ReconcileDerivedMarks(exchange, marketType, symbol string, nowMs int64) int {
	rebuilt := 0
	for _, step := range candle.FoldChain() {
		parentMs, ok := candle.ParseTimeframeMs(step.TF)
		if !ok || parentMs <= 0 {
			continue
		}
		lastClosed := candle.BucketTimestamp(nowMs, step.TF) - parentMs
		for i := int64(0); i < reconcileWindow; i++ {
			parentTS := lastClosed - i*parentMs
			if !ce.parentMarked(exchange, marketType, symbol, step.TF, parentTS) {
				continue
			}
			if ce.rebuildFromChildren(exchange, marketType, symbol, step, parentTS, true) {
				rebuilt++
			}
		}
	}
	return rebuilt
}

// parentMarked reports whether the ring holds this exact parent bucket and it is marked.
func (ce *CandleEngine) parentMarked(exchange, marketType, symbol, tf string, timestamp int64) bool {
	ce.mu.RLock()
	defer ce.mu.RUnlock()
	buf := ce.buffers[CompositeKey{exchange, marketType, symbol, tf}]
	if buf == nil {
		return false
	}
	c := candle.FindByTimestamp(buf, timestamp)
	return c != nil && c.HasGap
}
