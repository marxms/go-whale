package engine

import (
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

type targetedRepair struct {
	symbol    string
	timeframe string
	bucket    int64
}

type batchRepair struct {
	exchangeID, marketType string
	symbols                []string
	since, until           time.Time
}

type recordingRepairer struct {
	targeted []targetedRepair
	boot     []targetedRepair
	batches  []batchRepair
}

func (r *recordingRepairer) EnqueueBatch(exchangeID, marketType string, symbols []string, since, until time.Time) {
	r.batches = append(r.batches, batchRepair{exchangeID, marketType, symbols, since, until})
}

func (r *recordingRepairer) EnqueueTargetedBucket(_, _, symbol, timeframe string, bucketOpenTime int64) {
	r.targeted = append(r.targeted, targetedRepair{symbol, timeframe, bucketOpenTime})
}

func (r *recordingRepairer) EnqueueBootBucketSettle(_, _, symbol, timeframe string, bucketOpenTime int64) {
	r.boot = append(r.boot, targetedRepair{symbol, timeframe, bucketOpenTime})
}

type countingRepairMetrics struct {
	bootSettle   int
	gappedRepair int
}

func (m *countingRepairMetrics) IncBootBucketSettle(_, _, _ string) { m.bootSettle++ }
func (m *countingRepairMetrics) IncGappedBucketRepair(_, _, _ string) {
	m.gappedRepair++
}

func TestBootBucket_UsesSharedClosedReadMethod(t *testing.T) {
	t.Parallel()

	const step = int64(5 * 60 * 1000)
	key := CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "ADA/USDT", Timeframe: "5m"}
	base := int64(1_700_000_000_000) / step * step
	tracker := NewContinuityTracker(time.UnixMilli(base+90_000), nil)
	orch := &recordingRepairer{}

	tracker.Observe(orch, key, candle.Candle{Timestamp: base})
	if len(orch.boot) != 1 || len(orch.targeted) != 0 {
		t.Fatalf("boot=%+v targeted=%+v, want only EnqueueBootBucketSettle", orch.boot, orch.targeted)
	}

	// A HasGap close still uses the ordinary targeted path.
	tracker.Observe(orch, key, candle.Candle{Timestamp: base + step, HasGap: true})
	if len(orch.boot) != 1 || len(orch.targeted) != 1 {
		t.Fatalf("boot=%+v targeted=%+v, want gap via EnqueueTargetedBucket", orch.boot, orch.targeted)
	}
}

func TestBootBucket_IsSettledByTheExchangeWhenItCloses(t *testing.T) {
	t.Parallel()

	const step = int64(5 * 60 * 1000)
	key := CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "DOGE/USDT", Timeframe: "5m"}
	base := int64(1_700_000_000_000) / step * step

	// The process started INSIDE bucket `base`, which is therefore the boot bucket.
	tracker := NewContinuityTracker(time.UnixMilli(base+90_000), nil)
	orch := &recordingRepairer{}

	// A close for the bucket BEFORE the boot bucket — the seed's ordering produces it first.
	tracker.Observe(orch, key, candle.Candle{Timestamp: base - step})
	if len(orch.boot) != 0 {
		t.Fatalf("the bucket BEFORE the boot bucket was settled (%+v)", orch.boot)
	}

	tracker.Observe(orch, key, candle.Candle{Timestamp: base})
	if len(orch.boot) != 1 {
		t.Fatalf("enqueued %d settle requests for the boot bucket, want exactly 1", len(orch.boot))
	}
	got := orch.boot[0]
	if got.symbol != key.Symbol || got.bucket != base {
		t.Errorf("settled %q bucket %d, want %q bucket %d", got.symbol, got.bucket, key.Symbol, base)
	}
}

func TestBootBucket_SettlesExactlyOncePerKey(t *testing.T) {
	t.Parallel()

	const step = int64(5 * 60 * 1000)
	key := CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m"}
	base := int64(1_700_000_000_000) / step * step

	tracker := NewContinuityTracker(time.UnixMilli(base+90_000), nil)
	orch := &recordingRepairer{}

	for i := range 6 {
		tracker.Observe(orch, key, candle.Candle{Timestamp: base + int64(i)*step})
	}

	if len(orch.boot) != 1 {
		t.Errorf("enqueued %d times, want exactly 1", len(orch.boot))
	}
}

func TestBootBucket_GapDetectionStillWorks(t *testing.T) {
	t.Parallel()

	const step = int64(5 * 60 * 1000)
	key := CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "ETH/USDT", Timeframe: "5m"}
	base := int64(1_700_000_000_000) / step * step

	tracker := NewContinuityTracker(time.UnixMilli(base+90_000), nil)
	orch := &recordingRepairer{}

	tracker.Observe(orch, key, candle.Candle{Timestamp: base})          // boot settle
	tracker.Observe(orch, key, candle.Candle{Timestamp: base + 4*step}) // 3-bucket gap

	if len(orch.boot) != 1 || len(orch.targeted) != 0 || len(orch.batches) != 1 {
		t.Fatalf("boot=%+v targeted=%+v batch=%+v, want 1 boot settle + 1 bulk gap", orch.boot, orch.targeted, orch.batches)
	}
	gap := orch.batches[0]
	if gap.since.UnixMilli() != base+step || gap.until.UnixMilli() != base+4*step {
		t.Errorf("gap window [%d, %d], want [%d, %d]",
			gap.since.UnixMilli(), gap.until.UnixMilli(), base+step, base+4*step)
	}
}

func TestBootBucket_NoEnqueuerIsSafe(t *testing.T) {
	t.Parallel()

	tracker := NewContinuityTracker(time.Now(), nil)
	tracker.Observe(nil, CompositeKey{
		Exchange: "binance", MarketType: "future", Symbol: "SOL/USDT", Timeframe: "5m",
	}, candle.Candle{Timestamp: 1_700_000_000_000})
}

func TestGappedBucket_ClosesAskingForAnAuthoritativeReRead(t *testing.T) {
	t.Parallel()

	orch := &recordingRepairer{}
	tracker := NewContinuityTracker(time.Time{}, nil)
	key := CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "XRP/USDT", Timeframe: "5m"}

	closed := candle.Candle{
		Timestamp:       1_785_728_700_000, // 03:45 UTC, the incident bucket
		Close:           1,
		Volume:          5_614_460.40,
		TakerBuyVolume:  1_906_756.60,
		TakerSellVolume: 3_707_703.80,
		HasGap:          true,
	}
	tracker.Observe(orch, key, closed)

	if len(orch.targeted) != 1 || orch.targeted[0].bucket != closed.Timestamp {
		t.Fatalf("targeted repairs %+v, want exactly the gapped bucket %d", orch.targeted, closed.Timestamp)
	}
}

func TestCompleteBucket_AsksForNothing(t *testing.T) {
	t.Parallel()

	orch := &recordingRepairer{}
	tracker := NewContinuityTracker(time.Time{}, nil)
	key := CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m"}

	tracker.Observe(orch, key, candle.Candle{Timestamp: 1_785_728_700_000, Close: 1, Volume: 10})

	if len(orch.targeted) != 0 {
		t.Fatalf("a complete bucket enqueued %d repairs", len(orch.targeted))
	}
}

// TestOpenTimeContinuity_EnqueuesMissingRange verifies a TARGETED backfill only when
// a closed candle's open-time is not contiguous with the previously-seen close for
// the same key: small gaps repair the missing buckets on THAT timeframe; a large gap
// beyond maxContinuityTargetedBuckets falls back to the bounded bulk batch.
func TestOpenTimeContinuity_EnqueuesMissingRange(t *testing.T) {
	const tf = "5m"
	intervalMs := candle.ParseTimeframeToSeconds(tf) * 1000 // 300_000
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC).UnixMilli()
	base = (base / intervalMs) * intervalMs // align to bucket

	key := CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: tf}

	largeClosed := base + (maxContinuityTargetedBuckets+4)*intervalMs
	tests := []struct {
		name         string
		closes       []int64
		wantTargeted []int64
		wantBatch    bool
		wantSince    int64
		wantUntil    int64
	}{
		{name: "first close alone is not a gap", closes: []int64{base}},
		{name: "contiguous sequence enqueues nothing", closes: []int64{base, base + intervalMs, base + 2*intervalMs}},
		{
			name:         "one missing bucket targets exactly that bucket",
			closes:       []int64{base, base + 2*intervalMs},
			wantTargeted: []int64{base + intervalMs},
		},
		{
			name:      "multi-bucket gap falls back to batch",
			closes:    []int64{base, base + 3*intervalMs},
			wantBatch: true,
			wantSince: base + intervalMs,
			wantUntil: base + 3*intervalMs,
		},
		{
			name:      "large gap falls back to batch",
			closes:    []int64{base, largeClosed},
			wantBatch: true,
			wantSince: base + intervalMs,
			wantUntil: largeClosed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tracker := NewContinuityTracker(time.Time{}, nil)
			fake := &recordingRepairer{}

			for _, openTime := range tt.closes {
				tracker.Observe(fake, key, candle.Candle{Timestamp: openTime})
			}

			if len(fake.targeted) != len(tt.wantTargeted) {
				t.Fatalf("targeted = %+v, want %d buckets", fake.targeted, len(tt.wantTargeted))
			}
			for i, want := range tt.wantTargeted {
				got := fake.targeted[i]
				if got.bucket != want || got.timeframe != tf || got.symbol != "BTC/USDT" {
					t.Errorf("targeted[%d]=%+v, want BTC/USDT %s bucket %d", i, got, tf, want)
				}
			}
			if tt.wantBatch {
				if len(fake.batches) != 1 {
					t.Fatalf("EnqueueBatch calls = %d, want 1 (%+v)", len(fake.batches), fake.batches)
				}
				c := fake.batches[0]
				if c.exchangeID != key.Exchange || c.marketType != key.MarketType {
					t.Errorf("scope = %s:%s, want %s:%s", c.exchangeID, c.marketType, key.Exchange, key.MarketType)
				}
				if !sameStringSet(c.symbols, []string{"BTC/USDT"}) {
					t.Errorf("symbols = %v, want [BTC/USDT]", c.symbols)
				}
				if c.since.UnixMilli() != tt.wantSince || c.until.UnixMilli() != tt.wantUntil {
					t.Errorf("window [%d,%d], want [%d,%d]", c.since.UnixMilli(), c.until.UnixMilli(), tt.wantSince, tt.wantUntil)
				}
			} else if len(fake.batches) != 0 {
				t.Fatalf("small gap used batch: %+v", fake.batches)
			}
		})
	}
}

// TestContinuityGap_ScopedToClosingTimeframe asserts a single missing bucket enqueues one
// targeted repair on the closing timeframe, never a bulk batch that walks every timeframe.
func TestContinuityGap_ScopedToClosingTimeframe(t *testing.T) {
	t.Parallel()

	const tf = "30m"
	step := candle.ParseTimeframeToSeconds(tf) * 1000
	base := int64(1_700_000_000_000) / step * step
	key := CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "TSLL/USDT", Timeframe: tf}
	tracker := NewContinuityTracker(time.Time{}, nil)
	orch := &recordingRepairer{}

	tracker.Observe(orch, key, candle.Candle{Timestamp: base})
	tracker.Observe(orch, key, candle.Candle{Timestamp: base + 2*step})

	if len(orch.batches) != 0 {
		t.Fatalf("30m gap used bulk batch (%d timeframes fan-out): %+v", len(orch.batches), orch.batches)
	}
	if len(orch.targeted) != 1 {
		t.Fatalf("targeted=%+v, want exactly one 30m bucket", orch.targeted)
	}
	if got := orch.targeted[0]; got.symbol != "TSLL/USDT" || got.timeframe != tf || got.bucket != base+step {
		t.Fatalf("targeted=%+v, want TSLL/USDT 30m bucket %d", got, base+step)
	}
}

// TestOpenTimeContinuity_PerKeyIsolation verifies the last-seen open-time is tracked
// per (exchange, market_type, symbol, timeframe): a gap on one key never leaks into
// another, and only the affected symbol/TF is enqueued.
func TestOpenTimeContinuity_PerKeyIsolation(t *testing.T) {
	const tf = "1m"
	intervalMs := candle.ParseTimeframeToSeconds(tf) * 1000
	base := (time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC).UnixMilli() / intervalMs) * intervalMs

	btc := CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: tf}
	eth := CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "ETH/USDT", Timeframe: tf}

	tracker := NewContinuityTracker(time.Time{}, nil)
	fake := &recordingRepairer{}

	tracker.Observe(fake, btc, candle.Candle{Timestamp: base})
	tracker.Observe(fake, eth, candle.Candle{Timestamp: base})
	tracker.Observe(fake, btc, candle.Candle{Timestamp: base + intervalMs})
	tracker.Observe(fake, eth, candle.Candle{Timestamp: base + intervalMs})
	if len(fake.batches) != 0 || len(fake.targeted) != 0 {
		t.Fatalf("contiguous interleaved streams must not enqueue, got targeted=%+v batches=%+v", fake.targeted, fake.batches)
	}

	tracker.Observe(fake, btc, candle.Candle{Timestamp: base + 2*intervalMs})
	tracker.Observe(fake, eth, candle.Candle{Timestamp: base + 3*intervalMs})

	if len(fake.batches) != 0 {
		t.Fatalf("small gap used batch: %+v", fake.batches)
	}
	if len(fake.targeted) != 1 {
		t.Fatalf("expected exactly 1 targeted enqueue (ETH gap only), got %+v", fake.targeted)
	}
	if fake.targeted[0].symbol != "ETH/USDT" || fake.targeted[0].bucket != base+2*intervalMs || fake.targeted[0].timeframe != tf {
		t.Errorf("targeted = %+v, want ETH/USDT %s bucket %d", fake.targeted[0], tf, base+2*intervalMs)
	}
}

// TestPruneClosedOpenTime proves the in-memory continuity map is bounded to the
// live set: orphan baselines are dropped, every timeframe of a live symbol kept.
func TestPruneClosedOpenTime(t *testing.T) {
	live5m := CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m"}
	live1h := CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "1h"}
	orphan := CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "DEAD/USDT", Timeframe: "5m"}

	tracker := NewContinuityTracker(time.Time{}, nil)
	orch := &recordingRepairer{}
	tracker.Observe(orch, live5m, candle.Candle{Timestamp: 111})
	tracker.Observe(orch, live1h, candle.Candle{Timestamp: 222})
	tracker.Observe(orch, orphan, candle.Candle{Timestamp: 333})

	tracker.Prune(map[string]struct{}{"binance:future:BTC/USDT": {}})

	if _, ok := tracker.LatestClosed(orphan); ok {
		t.Error("orphan baseline was not pruned")
	}
	if _, ok := tracker.LatestClosed(live5m); !ok {
		t.Error("live baseline (5m) was wrongly pruned")
	}
	if _, ok := tracker.LatestClosed(live1h); !ok {
		t.Error("live baseline (1h) was wrongly pruned")
	}
	if tracker.Len() != 2 {
		t.Errorf("tracker holds %d baselines, want 2", tracker.Len())
	}
}

// TestContinuityTracker_RepairMetrics proves both repair triggers reach the
// observability port, and that a nil port is a safe no-op.
func TestContinuityTracker_RepairMetrics(t *testing.T) {
	metrics := &countingRepairMetrics{}
	tracker := NewContinuityTracker(time.Time{}, metrics)
	orch := &recordingRepairer{}
	key := CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m"}

	tracker.Observe(orch, key, candle.Candle{Timestamp: 1, HasGap: true})
	if metrics.gappedRepair != 1 || metrics.bootSettle != 0 {
		t.Fatalf("metrics after gapped close = gapped:%d boot:%d, want 1/0", metrics.gappedRepair, metrics.bootSettle)
	}

	bootKey := CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "ETH/USDT", Timeframe: "5m"}
	bootAt := time.UnixMilli(candle.BucketTimestamp(1_700_000_000_000, "5m") + 90_000)
	bootTracker := NewContinuityTracker(bootAt, metrics)
	bootTracker.Observe(orch, bootKey, candle.Candle{Timestamp: candle.BucketTimestamp(bootAt.UnixMilli(), "5m")})
	if metrics.bootSettle != 1 {
		t.Fatalf("boot settle metric = %d, want 1", metrics.bootSettle)
	}
}

func sameStringSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	set := make(map[string]int, len(a))
	for _, s := range a {
		set[s]++
	}
	for _, s := range b {
		set[s]--
		if set[s] < 0 {
			return false
		}
	}
	return true
}
