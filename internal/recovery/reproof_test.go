package recovery

import (
	"strconv"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
	"github.com/marxms/go-whale/internal/candle/engine"
)

// confirmationKey mirrors EnqueueConfirmation's normal-phase dedupe key.
func confirmationKey(exchange, marketType, symbol, timeframe string, bucket int64) string {
	return exchange + ":" + marketType + "|" + symbol + "|" + timeframe + "|" + strconv.FormatInt(bucket, 10)
}

// TestRequestReproofBypassesTheNormalTargetedDedupe pins the operator override: the bucket was
// already requested while it was open (its normal seen key is taken), and an explicit re-proof
// must still enqueue exactly one targeted job with the settle delay. Each request is its own
// operator phase, so a second explicit action is not silently swallowed either.
func TestRequestReproofBypassesTheNormalTargetedDedupe(t *testing.T) {
	t.Parallel()

	m := NewManager(nil, 0, nil)
	const bucket = int64(1_790_000_100_000)

	m.EnqueueTargetedBucket("binance", "future", "PAYP/USDT", "5m", bucket)
	if got := m.Stats().Enqueued; got != 1 {
		t.Fatalf("open-bucket enqueue = %d, want 1", got)
	}

	enqueued, err := m.RequestReproof("binance", "future", "PAYP/USDT", "5m", bucket, "stuck provisional")
	if err != nil || !enqueued {
		t.Fatalf("RequestReproof = (%v, %v), want an enqueued job", enqueued, err)
	}
	if got := m.Stats().Enqueued; got != 2 {
		t.Fatalf("enqueued after reproof = %d, want 2: the normal key must not suppress it", got)
	}

	// The first entry is the normal targeted job; the second is the reproof with its settle delay.
	<-m.queue.ReadPriority()
	select {
	case job := <-m.queue.ReadPriority():
		if job.TargetedBucket != bucket || job.TargetedTimeframe != "5m" {
			t.Fatalf("reproof job = %+v, want the exact targeted bucket", job)
		}
		if job.Delay != TargetedSettleDelay {
			t.Fatalf("reproof delay = %v, want the settle delay %v", job.Delay, TargetedSettleDelay)
		}
		if job.Symbol != "PAYP/USDT" {
			t.Fatalf("reproof symbol = %q, want the normalized internal form", job.Symbol)
		}
		if !job.Priority {
			t.Fatal("RequestReproof did not mark the repair as priority")
		}
	default:
		t.Fatal("reproof job was not enqueued on the priority lane")
	}

	// A second explicit operator action is a new phase: one more job, not a silent no-op.
	if enqueued, err := m.RequestReproof("binance", "future", "PAYP/USDT", "5m", bucket, "retry the proof"); err != nil || !enqueued {
		t.Fatalf("second RequestReproof = (%v, %v), want an enqueued job", enqueued, err)
	}
	if got := m.Stats().Enqueued; got != 3 {
		t.Fatalf("enqueued after the second reproof = %d, want 3", got)
	}
}

// TestRequestReproofFreesTheConfirmationPhase pins the defect the re-proof exposed: an earlier
// confirmation for the same bucket (the boot's, which failed/diverged) owns the normal phase key,
// so the re-proof's first settled read would have its confirmation SILENTLY DROPPED and the mark
// would never reach the second read. The operator request must free that key; a second request
// frees it again after another failed confirmation (no automatic loop).
func TestRequestReproofFreesTheConfirmationPhase(t *testing.T) {
	t.Parallel()

	m := NewManager(nil, 0, nil)
	const bucket = int64(1_790_000_100_000)
	key := confirmationKey("binance", "future", "PAYP/USDT", "5m", bucket)

	m.targetedMu.Lock()
	m.confirmedSeen = map[string]struct{}{key: {}}
	m.targetedMu.Unlock()

	if enqueued, err := m.RequestReproof("binance", "future", "PAYP/USDT", "5m", bucket, "stuck provisional"); err != nil || !enqueued {
		t.Fatalf("RequestReproof = (%v, %v)", enqueued, err)
	}
	m.targetedMu.Lock()
	_, still := m.confirmedSeen[key]
	m.targetedMu.Unlock()
	if still {
		t.Fatal("RequestReproof left the normal confirmation key in place: the first read's confirmation would be dropped")
	}

	// The freed phase accepts the first read's confirmation again.
	m.EnqueueConfirmation("binance", "future", "PAYP/USDT", "5m", bucket)
	if got := m.Stats().Enqueued; got != 2 {
		t.Fatalf("enqueued = %d, want the reproof job and the freed confirmation", got)
	}

	// A second operator request after a failed/diverged confirmation frees it once more.
	if enqueued, err := m.RequestReproof("binance", "future", "PAYP/USDT", "5m", bucket, "confirm diverged"); err != nil || !enqueued {
		t.Fatalf("second RequestReproof = (%v, %v)", enqueued, err)
	}
	m.targetedMu.Lock()
	_, still = m.confirmedSeen[key]
	m.targetedMu.Unlock()
	if still {
		t.Fatal("second RequestReproof did not free the confirmation phase")
	}
	m.EnqueueConfirmation("binance", "future", "PAYP/USDT", "5m", bucket)
	if got := m.Stats().Enqueued; got != 4 {
		t.Fatalf("enqueued after the second reproof = %d, want 4", got)
	}
}

// TestConfirmationStaysDeduplicatedWithoutAReproof pins the normal behavior: only an explicit
// operator request frees the phase; the ordinary confirmation stays deduplicated by bucket.
func TestConfirmationStaysDeduplicatedWithoutAReproof(t *testing.T) {
	t.Parallel()

	m := NewManager(nil, 0, nil)
	const bucket = int64(1_790_000_100_000)
	key := confirmationKey("binance", "future", "PAYP/USDT", "5m", bucket)
	m.targetedMu.Lock()
	m.confirmedSeen = map[string]struct{}{key: {}}
	m.targetedMu.Unlock()

	m.EnqueueConfirmation("binance", "future", "PAYP/USDT", "5m", bucket)
	if got := m.Stats().Enqueued; got != 0 {
		t.Fatalf("normal confirmation enqueued %d jobs for an already-seen bucket, want 0", got)
	}
	if got := m.Stats().Dropped; got != 1 {
		t.Fatalf("dropped = %d, want the normal dedupe to count 1", got)
	}
}

// TestRequestReproofFirstReadSchedulesConfirmationAndSecondClears is the end-to-end chain: after
// the operator frees the phase, the FIRST settled read keeps the mark and its confirmation is
// accepted, and the SECOND independent settled read clears the mark and rebuilds the ancestor.
func TestRequestReproofFirstReadSchedulesConfirmationAndSecondClears(t *testing.T) {
	t.Parallel()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "REPROOFCHAIN/USDT"
		tf       = "5m"
	)
	step := int64(5 * 60 * 1000)
	base := candle.BucketTimestamp(time.Now().Add(-3*time.Hour).UnixMilli(), "15m")
	ce := engine.NewCandleEngine(map[string]int{"default": 64})
	for i := int64(0); i < 3; i++ {
		ce.UpdateCandle(exchange, market, symbol, tf, candle.Candle{
			Timestamp: base + i*step, Open: 100, High: 110, Low: 90, Close: 105,
			Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
			Source: string(candle.CandleMergeSourceWSKline), Final: true, FinalKnown: true,
		})
		ce.FoldUp(exchange, market, symbol, tf, base+i*step)
	}
	markedTS := base + 2*step
	marks := ce.MarkOpenBucketGapped(exchange, market, tf, []string{symbol})
	if len(marks) != 1 || marks[0].Timestamp != markedTS {
		t.Fatalf("precondition: boot mark = %+v", marks)
	}
	ce.RepairAncestors(exchange, market, tf, marks)

	m := NewManager(nil, 0, nil)
	ce.OnRepairConfirmationNeeded(func(key engine.CompositeKey, ts int64) {
		m.EnqueueConfirmation(key.Exchange, key.MarketType, key.Symbol, key.Timeframe, ts)
	})
	// The earlier boot confirmation already owns the normal phase key.
	key := confirmationKey(exchange, market, symbol, tf, markedTS)
	m.targetedMu.Lock()
	m.confirmedSeen = map[string]struct{}{key: {}}
	m.targetedMu.Unlock()

	if enqueued, err := m.RequestReproof(exchange, market, symbol, tf, markedTS, "stuck provisional"); err != nil || !enqueued {
		t.Fatalf("RequestReproof = (%v, %v)", enqueued, err)
	}

	now := time.Now().UnixMilli()
	first := candle.Candle{
		Timestamp: markedTS, Open: 100, High: 120, Low: 90, Close: 118,
		Volume: 25, TakerBuyVolume: 15, TakerSellVolume: 10,
		Source: string(candle.CandleMergeSourceRESTTotal), FetchedAt: now - 5_000, RequestedAt: now - 6_000,
	}
	if !ce.ApplyRepair(exchange, market, symbol, tf, first) {
		t.Fatal("the first settled read was refused")
	}
	if child := ce.GetCandleByTimestamp(exchange, market, symbol, tf, markedTS); child == nil || !child.HasGap {
		t.Fatalf("first settled read cleared the mark: %+v", child)
	}
	if got := m.Stats().Enqueued; got != 2 {
		t.Fatalf("enqueued = %d, want the reproof job and the accepted confirmation — the phase was not freed", got)
	}

	second := first
	second.RequestedAt = first.FetchedAt + 1_000
	second.FetchedAt = first.FetchedAt + 2_000
	if !ce.ApplyRepair(exchange, market, symbol, tf, second) {
		t.Fatal("the confirming read was refused")
	}
	if child := ce.GetCandleByTimestamp(exchange, market, symbol, tf, markedTS); child == nil || child.HasGap {
		t.Fatalf("second independent settled read did not clear the mark: %+v", child)
	}
	parent := ce.GetCandleByTimestamp(exchange, market, symbol, "15m", base)
	if parent == nil || parent.Volume != 45 || parent.HasGap {
		t.Fatalf("15m parent after confirmation = %+v, want volume 45 rebuilt clean", parent)
	}
}

// TestRequestReproofRejectsInvalidInput keeps the manager's own guard: the handler validates, but
// the scheduler must not accept a job it cannot fetch.
func TestRequestReproofRejectsInvalidInput(t *testing.T) {
	t.Parallel()

	m := NewManager(nil, 0, nil)
	for _, tc := range []struct {
		name       string
		exchange   string
		marketType string
		symbol     string
		timeframe  string
		bucket     int64
	}{
		{name: "no exchange", marketType: "future", symbol: "BTC/USDT", timeframe: "5m", bucket: 1},
		{name: "no market", exchange: "binance", symbol: "BTC/USDT", timeframe: "5m", bucket: 1},
		{name: "no symbol", exchange: "binance", marketType: "future", timeframe: "5m", bucket: 1},
		{name: "no timeframe", exchange: "binance", marketType: "future", symbol: "BTC/USDT", bucket: 1},
		{name: "no bucket", exchange: "binance", marketType: "future", symbol: "BTC/USDT", timeframe: "5m"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if enqueued, err := m.RequestReproof(tc.exchange, tc.marketType, tc.symbol, tc.timeframe, tc.bucket, "why"); err == nil || enqueued {
				t.Fatalf("RequestReproof = (%v, %v), want a validation error", enqueued, err)
			}
		})
	}
}

// TestRequestReproofJobFailureUsesTheNormalRetryPolicy proves the reproof job is not a special
// lane: a real fetch failure schedules the normal retry once, with the usual backoff.
func TestRequestReproofJobFailureUsesTheNormalRetryPolicy(t *testing.T) {
	t.Parallel()

	f := &erroringFiller{}
	m := newTestManager(f, newRecordingWriter(), nil)
	target := candle.BucketTimestamp(time.Now().Add(-time.Hour).UnixMilli(), "1m")

	enqueued, err := m.RequestReproof("binance", "future", "PAYP/USDT", "1m", target, "stuck provisional")
	if err != nil || !enqueued {
		t.Fatalf("RequestReproof = (%v, %v)", enqueued, err)
	}
	select {
	case job := <-m.queue.ReadPriority():
		job.Delay = 0
		m.process(t.Context(), 0, job)
	default:
		t.Fatal("reproof job missing from the priority lane")
	}

	queued := queuedRetries(m.retry.(*MemoryRetryScheduler))
	if len(queued) != 1 {
		t.Fatalf("retry queue = %+v, want exactly one normal retry", queued)
	}
	if queued[0].Attempt != 1 || queued[0].TargetedBucket != target || queued[0].TargetedTimeframe != "1m" {
		t.Fatalf("retry = %+v, want the normal first attempt for the reproof bucket", queued[0])
	}
	if f.calls == 0 {
		t.Fatal("the reproof job never reached the filler")
	}
}
