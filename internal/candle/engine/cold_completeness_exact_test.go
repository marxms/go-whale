package engine

import (
	"context"
	"testing"
	"time"

	redisstore "github.com/marxms/go-whale/internal/adapters/outbound/redis"
	"github.com/marxms/go-whale/internal/candle"
)

// fakeBucketScanner adds the exact-bucket capability to the aggregate fake.
type fakeBucketScanner struct {
	*fakeScanner
	buckets map[string][]candle.GapBucket
	from    time.Time
}

func (f *fakeBucketScanner) ScanGapBuckets(_ context.Context, _, _, tf string, from time.Time, _ map[string]struct{}) ([]candle.GapBucket, error) {
	f.from = from
	return f.buckets[tf], nil
}

type targetedCall struct {
	symbol, timeframe string
	timestamp         int64
}

type fakeTargetedEnqueuer struct {
	fakeGapEnqueuer
	targeted []targetedCall
}

func (f *fakeTargetedEnqueuer) EnqueueTargetedBucket(_, _, symbol, timeframe string, bucketOpenTime int64) {
	f.targeted = append(f.targeted, targetedCall{symbol: symbol, timeframe: timeframe, timestamp: bucketOpenTime})
}

// A contiguous block larger than the threshold must become ONE window batch (paginated),
// not thousands of per-bucket REST calls. Small holes keep the exact targeted repair.
func TestColdCompleteness_HybridBatchForLargeContiguousGap(t *testing.T) {
	tfReg := candle.NewTimeframeRegistry([]string{"5m"})
	lister := &fakeLister{symbols: []redisstore.SymbolInfo{
		{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT"},
		{Exchange: "binance", MarketType: "future", Symbol: "BIG/USDT"},
	}}
	big := make([]candle.GapBucket, 0, 200)
	const base = int64(1796800000000)
	for i := int64(0); i < 200; i++ {
		big = append(big, candle.GapBucket{Symbol: "BIG/USDT", Timestamp: base + i*300_000})
	}
	big = append(big, candle.GapBucket{Symbol: "BTC/USDT", Timestamp: base}, candle.GapBucket{Symbol: "BTC/USDT", Timestamp: base + 300_000})
	scanner := &fakeBucketScanner{
		fakeScanner: &fakeScanner{missing: 202, gaps: 2, present: 2, gapSymbols: []string{"BTC/USDT", "BIG/USDT"}},
		buckets:     map[string][]candle.GapBucket{"5m": big},
	}
	m := NewColdCompletenessMonitor(scanner, lister, tfReg, time.Minute)
	enq := &fakeTargetedEnqueuer{}
	m.SetGapEnqueuer(enq)
	m.now = func() time.Time { return time.Date(2026, 12, 10, 7, 0, 0, 0, time.UTC) }

	if err := m.scanOnce(context.Background()); err != nil {
		t.Fatalf("scanOnce: %v", err)
	}
	if len(enq.targeted) != 2 {
		t.Fatalf("targeted repairs=%d, want the 2 BTC buckets only: %+v", len(enq.targeted), enq.targeted)
	}
	if len(enq.calls) != 0 {
		t.Fatalf("unbounded window batches=%d, want 0: the named block must be bounded", len(enq.calls))
	}
	if len(enq.bounded) != 1 {
		t.Fatalf("bounded window batches=%d, want exactly 1 for the large block: %+v", len(enq.bounded), enq.bounded)
	}
	call := enq.bounded[0]
	if len(call.symbols) != 1 || call.symbols[0] != "BIG/USDT" {
		t.Fatalf("batch symbols=%v, want [BIG/USDT]", call.symbols)
	}
	if !call.from.Equal(time.UnixMilli(base)) || !call.to.Equal(time.UnixMilli(base+200*300_000)) {
		t.Fatalf("batch window=[%v,%v], want [%v,%v]", call.from, call.to, time.UnixMilli(base), time.UnixMilli(base+200*300_000))
	}
}

func TestColdCompleteness_PrefersExactBucketsOverWindowBatch(t *testing.T) {
	tfReg := candle.NewTimeframeRegistry([]string{"5m"})
	lister := &fakeLister{symbols: []redisstore.SymbolInfo{
		{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT"},
		{Exchange: "binance", MarketType: "future", Symbol: "ETH/USDT"},
	}}
	scanner := &fakeBucketScanner{
		fakeScanner: &fakeScanner{missing: 3, gaps: 2, present: 2, gapSymbols: []string{"BTC/USDT", "ETH/USDT"}},
		buckets: map[string][]candle.GapBucket{
			"5m": {
				{Symbol: "BTC/USDT", Timestamp: 1796880000000},
				{Symbol: "ETH/USDT", Timestamp: 1796879700000},
			},
		},
	}
	m := NewColdCompletenessMonitor(scanner, lister, tfReg, time.Minute)
	enq := &fakeTargetedEnqueuer{}
	m.SetGapEnqueuer(enq)
	m.now = func() time.Time { return time.Date(2026, 12, 10, 6, 0, 0, 0, time.UTC) }

	if err := m.scanOnce(context.Background()); err != nil {
		t.Fatalf("scanOnce: %v", err)
	}
	if len(enq.calls) != 0 {
		t.Fatalf("window batches enqueued=%d, want 0 when exact buckets are available", len(enq.calls))
	}
	if len(enq.targeted) != 2 {
		t.Fatalf("exact buckets enqueued=%d, want 2: %+v", len(enq.targeted), enq.targeted)
	}
	// The repair scan must cover the chart's 7-day window, not the 48h metric floor: a
	// multi-day hole starts BEFORE the metric window, and a scan opening inside it sees no
	// left edge at all.
	fixed := time.Date(2026, 12, 10, 6, 0, 0, 0, time.UTC)
	if want := fixed.Add(-14 * 24 * time.Hour); !scanner.from.Equal(want) {
		t.Fatalf("exact scan from = %v, want %v (ColdGapEnqueueWindow)", scanner.from, want)
	}
	if enq.targeted[0].symbol != "BTC/USDT" || enq.targeted[0].timeframe != "5m" || enq.targeted[0].timestamp != 1796880000000 {
		t.Fatalf("first targeted repair = %+v, want BTC/USDT 5m at 1796880000000", enq.targeted[0])
	}
}
