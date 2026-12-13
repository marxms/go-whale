package engine

import (
	"context"
	"testing"
	"time"

	redisstore "github.com/marxms/go-whale/internal/adapters/outbound/redis"
	"github.com/marxms/go-whale/internal/candle"
)

// The completeness gauge must count only REPAIRABLE buckets: a span the venue confirmed empty
// is complete, and counting it made a correct system report a permanent hole.
func TestColdCompleteness_GaugeExcludesConfirmedEmpty(t *testing.T) {
	tfReg := candle.NewTimeframeRegistry([]string{"5m"})
	lister := &fakeLister{symbols: []redisstore.SymbolInfo{
		{Exchange: "binance", MarketType: "future", Symbol: "BRKB/USDT"},
	}}
	emptyTs := int64(1796880000000)
	realTs := emptyTs + 300_000
	scanner := &fakeBucketScanner{
		fakeScanner: &fakeScanner{missing: 2, gaps: 1, present: 1, gapSymbols: []string{"BRKB/USDT"}},
		buckets: map[string][]candle.GapBucket{"5m": {
			{Symbol: "BRKB/USDT", Timestamp: emptyTs},
			{Symbol: "BRKB/USDT", Timestamp: realTs},
		}},
	}
	m := NewColdCompletenessMonitor(scanner, lister, tfReg, time.Minute)
	enq := &emptyAwareEnqueuer{fakeTargetedEnqueuer: &fakeTargetedEnqueuer{}, empty: map[int64]bool{emptyTs: true}}
	m.SetGapEnqueuer(enq)
	var missing, withGaps float64 = -1, -1
	m.SetMetrics(Metrics{
		ColdMissingBuckets:  func(_, _, tf string, v float64) { missing = v },
		ColdSymbolsWithGaps: func(_, _, tf string, v float64) { withGaps = v },
	})
	m.now = func() time.Time { return time.Date(2026, 12, 10, 16, 0, 0, 0, time.UTC) }

	if err := m.scanOnce(context.Background()); err != nil {
		t.Fatalf("scanOnce: %v", err)
	}
	if missing != 1 || withGaps != 1 {
		t.Fatalf("gauge = missing %v / symbols %v, want 1/1 (the confirmed-empty span excluded)", missing, withGaps)
	}
}
