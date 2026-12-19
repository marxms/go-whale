package engine

import (
	"sync"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

// ContinuityTracker detects a missing open-time bucket in the closed-candle stream and
// asks for a targeted repair of only the missing range.
//
// The gap is measured against the last open-time the ingest layer OBSERVED close, not
// against the engine buffer: at OnCandleClose the just-closed candle is already the latest
// buffer entry, so GetLatestTimestamp returns the closed candle itself and never sees a gap.
//
// The first close for a key and contiguous closes are no-ops; the timeframe interval comes
// from the candle's own timeframe, never a hardcoded constant.

// BucketRepairer is the repair capability the tracker needs. *recovery.Manager
// satisfies it; the interface is declared here so this package does not import the
// recovery orchestration.
type BucketRepairer interface {
	EnqueueTargetedBucket(exchangeID, marketType, symbol, timeframe string, timestamp int64)
	EnqueueBootBucketSettle(exchangeID, marketType, symbol, timeframe string, timestamp int64)
	EnqueueBatch(exchangeID, marketType string, symbols []string, since, until time.Time)
}

// RepairMetrics is the observability port for the two repair triggers.
type RepairMetrics interface {
	IncBootBucketSettle(exchange, marketType, timeframe string)
	IncGappedBucketRepair(exchange, marketType, timeframe string)
}

// maxContinuityTargetedBuckets is the largest continuity gap repaired bucket-by-bucket;
// larger holes use the bulk EnqueueBatch path (bounded against targeted-channel overflow).
const maxContinuityTargetedBuckets = 1

// ContinuityTracker holds the per-key last-closed open-time baseline.
type ContinuityTracker struct {
	mu         sync.Mutex
	lastClosed map[CompositeKey]int64
	bootAt     time.Time
	metrics    RepairMetrics
}

// NewContinuityTracker builds a tracker. bootAt is when this process started; it
// identifies the ONE bucket per stream key that cannot be assembled correctly —
// the bucket that was already open when we began watching.
func NewContinuityTracker(bootAt time.Time, metrics RepairMetrics) *ContinuityTracker {
	return &ContinuityTracker{
		lastClosed: make(map[CompositeKey]int64),
		bootAt:     bootAt,
		metrics:    metrics,
	}
}

// Observe records one closed candle and emits the repairs its state implies.
func (t *ContinuityTracker) Observe(orch BucketRepairer, key CompositeKey, closed candle.Candle) {
	tfSeconds := candle.ParseTimeframeToSeconds(key.Timeframe)
	if tfSeconds <= 0 {
		return
	}
	intervalMs := tfSeconds * 1000

	t.mu.Lock()
	lastClosed := t.lastClosed[key]
	// Record the current close as the new baseline before releasing the lock.
	t.lastClosed[key] = closed.Timestamp
	t.mu.Unlock()

	// The bucket that was open when this process started cannot be assembled correctly from
	// a REST snapshot plus a live stream, so it is settled once when it closes. It can also
	// be the far side of a gap, so this does not return.
	if !t.bootAt.IsZero() && closed.Timestamp == candle.BucketTimestamp(t.bootAt.UnixMilli(), key.Timeframe) {
		if orch != nil {
			t.incBootBucketSettle(key)
			orch.EnqueueBootBucketSettle(key.Exchange, key.MarketType, key.Symbol, key.Timeframe, closed.Timestamp)
		}
	}

	// A bucket whose live tape arrived incomplete (consecutive trade ids came up short
	// upstream) gets the same targeted repair.
	if closed.HasGap && orch != nil {
		t.incGappedBucketRepair(key)
		orch.EnqueueTargetedBucket(key.Exchange, key.MarketType, key.Symbol, key.Timeframe, closed.Timestamp)
	}

	// First close for the key — no baseline, so no gap can be inferred yet.
	if lastClosed <= 0 {
		return
	}
	// Contiguous (or out-of-order/duplicate) → nothing to recover.
	if closed.Timestamp <= lastClosed+intervalMs {
		return
	}
	if orch == nil {
		return
	}

	missing := (closed.Timestamp - lastClosed - intervalMs) / intervalMs
	if missing <= maxContinuityTargetedBuckets {
		orch.EnqueueTargetedBucket(key.Exchange, key.MarketType, key.Symbol, key.Timeframe, lastClosed+intervalMs)
		return
	}
	since := time.UnixMilli(lastClosed + intervalMs)
	until := time.UnixMilli(closed.Timestamp)
	orch.EnqueueBatch(key.Exchange, key.MarketType, []string{key.Symbol}, since, until)
}

// Prune drops open-time continuity baselines whose symbol is no longer live,
// bounding the otherwise-unbounded map as the top-N reranks. keep holds
// "exchange:marketType:symbol" composites. Deleting a baseline is safe: the next
// close for that key is treated as a first-close no-op and repopulates.
func (t *ContinuityTracker) Prune(keep map[string]struct{}) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for k := range t.lastClosed {
		if _, live := keep[k.Exchange+":"+k.MarketType+":"+k.Symbol]; !live {
			delete(t.lastClosed, k)
		}
	}
}

// LatestClosed returns the recorded baseline for a key. It exists for tests and
// for diagnostics that must not reach into the map.
func (t *ContinuityTracker) LatestClosed(key CompositeKey) (int64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	ts, ok := t.lastClosed[key]
	return ts, ok
}

// Len reports how many baselines the tracker holds.
func (t *ContinuityTracker) Len() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.lastClosed)
}

func (t *ContinuityTracker) incBootBucketSettle(key CompositeKey) {
	if t.metrics != nil {
		t.metrics.IncBootBucketSettle(key.Exchange, key.MarketType, key.Timeframe)
	}
}

func (t *ContinuityTracker) incGappedBucketRepair(key CompositeKey) {
	if t.metrics != nil {
		t.metrics.IncGappedBucketRepair(key.Exchange, key.MarketType, key.Timeframe)
	}
}
