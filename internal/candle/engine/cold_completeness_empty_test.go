package engine

import (
	"context"
	"testing"
	"time"

	redisstore "github.com/marxms/go-whale/internal/adapters/outbound/redis"
	"github.com/marxms/go-whale/internal/candle"
)

type emptyAwareEnqueuer struct {
	*fakeTargetedEnqueuer
	empty map[int64]bool
}

func (e *emptyAwareEnqueuer) BucketConfirmedEmpty(_, _, _, _ string, bucket int64) bool {
	return e.empty[bucket]
}

// Buckets the venue already answered empty must not be enqueued again; the rest of the scan
// keeps repairing.
func TestColdCompleteness_SkipsVenueConfirmedEmptyBuckets(t *testing.T) {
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
	m.now = func() time.Time { return time.Date(2026, 12, 10, 14, 0, 0, 0, time.UTC) }

	if err := m.scanOnce(context.Background()); err != nil {
		t.Fatalf("scanOnce: %v", err)
	}
	if len(enq.targeted) != 1 {
		t.Fatalf("targeted repairs=%d, want only the real bucket: %+v", len(enq.targeted), enq.targeted)
	}
	if enq.targeted[0].timestamp != realTs {
		t.Fatalf("repaired bucket=%d, want the real hole at %d", enq.targeted[0].timestamp, realTs)
	}
}
