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
}

func (f *fakeBucketScanner) ScanGapBuckets(_ context.Context, _, _, tf string, _ time.Time, _ map[string]struct{}) ([]candle.GapBucket, error) {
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

// The exact-bucket path must replace the window batch: the batch re-fetches a whole window
// per symbol and is what starved the cold pipeline.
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
	if enq.targeted[0].symbol != "BTC/USDT" || enq.targeted[0].timeframe != "5m" || enq.targeted[0].timestamp != 1796880000000 {
		t.Fatalf("first targeted repair = %+v, want BTC/USDT 5m at 1796880000000", enq.targeted[0])
	}
}
