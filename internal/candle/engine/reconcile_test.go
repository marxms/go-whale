package engine

import (
	"testing"
	"time"

	redisstore "github.com/marxms/go-whale/internal/adapters/outbound/redis"
	"github.com/marxms/go-whale/internal/candle"
)

// TestReconcileDerivedMarksClearsTheLastClosedNativeParent pins the reconciliation: a native
// parent left marked while all of its children are complete must clear, without waiting for a
// new child to close in its window. This is the orphan that silenced the decision guard —
// measured 2026-12-12, ~79% of the fleet's evidence.
func TestReconcileDerivedMarksClearsTheLastClosedNativeParent(t *testing.T) {
	const ex, mt, sym = "binance", "future", "RECONCILE/USDT"
	ce := NewCandleEngine(map[string]int{"default": 100})
	ce.RegisterDerivedScope(ex, mt, "5m")
	// Clearing the mark is a REVISION: without publishing it, the analyzer only re-evaluates
	// the flow on the next timeframe close (1w = weekly) or guard rotation. This callback is
	// the link the app wires to the Redis `candle.revised` event.
	var revised []candle.Candle
	ce.OnSeedCandleRevised(func(_ CompositeKey, c candle.Candle) { revised = append(revised, c) })

	now := time.Now().UnixMilli()
	// ONE BUCKET BACK, not the last closed one: a mark on the previous parent is what keeps the
	// coarser parent that contains it marked (measured on NVDL: a 19:00 1h mark blocked the 4h
	// decision at 21:24).
	parentTS := candle.BucketTimestamp(now, "15m") - 2*int64(15*time.Minute/time.Millisecond)

	ce.UpdateCandle(ex, mt, sym, "15m", candle.Candle{
		Timestamp: parentTS, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 30,
		TakerBuyVolume: 18, TakerSellVolume: 12,
		Source: string(redisstore.CandleMergeSourceWSKline),
		HasGap: true, GapKind: candle.GapProvisional,
	})
	const childMs = int64(5 * 60 * 1000)
	for i := int64(0); i < 3; i++ {
		ce.UpdateCandle(ex, mt, sym, "5m", candle.Candle{
			Timestamp: parentTS + i*childMs, Open: 1, High: 2, Low: 0.5, Close: 1.5,
			Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
			Source: string(redisstore.CandleMergeSourceWSKline), Final: true, FinalKnown: true,
		})
	}

	kids := make([]candle.Candle, 0, 3)
	for i := int64(0); i < 3; i++ {
		kids = append(kids, candle.Candle{
			Timestamp: parentTS + i*childMs, Open: 1, High: 2, Low: 0.5, Close: 1.5,
			Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
		})
	}
	fold := candle.FoldFromChildren(kids, parentTS)
	stored := ce.GetCandleByTimestamp(ex, mt, sym, "15m", parentTS)
	t.Logf("stored=%+v fold=%+v same=%v", stored, fold, candle.SameFoldValues(*stored, fold))

	if got := ce.ReconcileDerivedMarks(ex, mt, sym, now); got < 1 {
		t.Fatalf("reconciled %d parents, want at least the marked 15m", got)
	}
	parent := ce.GetCandleByTimestamp(ex, mt, sym, "15m", parentTS)
	if parent == nil {
		t.Fatal("the 15m parent vanished during reconciliation")
	}
	if parent.HasGap || parent.GapKind != candle.GapUnknown {
		t.Fatalf("parent mark = (%v, %v), want cleared — every child is complete",
			parent.HasGap, parent.GapKind)
	}
	if len(revised) == 0 {
		t.Fatal("reconciliation did not publish the revised parent; the analyzer would wait for the next close")
	}
	if got := revised[len(revised)-1]; got.Timestamp != parentTS || got.HasGap {
		t.Fatalf("revised parent = (ts=%d, hasGap=%v), want the cleared 15m bucket %d",
			got.Timestamp, got.HasGap, parentTS)
	}
}
