package engine

import (
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

// A bucket closed without x=true gets GapUnknown; when the missing final frame arrives late, the
// child mark must clear AND its already-folded parents must lose the provisional mark they got
// from that child. Without the fold, the 15m/30m parents stay marked forever.
func TestLateFinalFrameClearsGapUnknownAndRepairsAncestors(t *testing.T) {
	t.Parallel()

	const ex, mt, sym = "binance", "future", "LATEFINAL/USDT"
	ce := NewCandleEngine(map[string]int{"default": 100})
	ce.RegisterDerivedScope(ex, mt, "5m")

	const step = int64(5 * 60 * 1000)
	base := candle.BucketTimestamp(time.Now().Add(-4*time.Hour).UnixMilli(), "30m")
	for i := int64(0); i < 6; i++ {
		ce.UpdateCandle(ex, mt, sym, "5m", candle.Candle{
			Timestamp: base + i*step, Open: 100, High: 110, Low: 90, Close: 105,
			Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
			Source: string(candle.CandleMergeSourceWSKline),
			Final:  i < 5, FinalKnown: true, KlineEventAt: i + 1,
		})
		ce.FoldUp(ex, mt, sym, "5m", base+i*step)
	}
	// The next bucket closes the sixth child with no final frame; ancestors are marked provisional.
	ce.UpdateCandle(ex, mt, sym, "5m", candle.Candle{
		Timestamp: base + 6*step, Open: 105, High: 111, Low: 95, Close: 108, Volume: 10,
		Source: string(candle.CandleMergeSourceWSKline), Final: true, FinalKnown: true, KlineEventAt: 20,
	})

	closedTS := base + 5*step
	closed := ce.GetCandleByTimestamp(ex, mt, sym, "5m", closedTS)
	if closed == nil || !closed.HasGap || closed.GapKind != candle.GapUnknown {
		t.Fatalf("precondition: closed child = %+v, want GapUnknown", closed)
	}
	parent15TS := candle.BucketTimestamp(closedTS, "15m")
	parent15 := ce.GetCandleByTimestamp(ex, mt, sym, "15m", parent15TS)
	if parent15 == nil || !parent15.HasGap || parent15.GapKind != candle.GapProvisional {
		t.Fatalf("precondition: 15m parent = %+v, want provisional mark", parent15)
	}
	parent30 := ce.GetCandleByTimestamp(ex, mt, sym, "30m", base)
	if parent30 == nil || !parent30.HasGap || parent30.GapKind != candle.GapProvisional {
		t.Fatalf("precondition: 30m parent = %+v, want provisional mark", parent30)
	}

	// The venue's missing final frame arrives late for the already-closed child.
	ce.UpdateCandle(ex, mt, sym, "5m", candle.Candle{
		Timestamp: closedTS, Open: 100, High: 110, Low: 90, Close: 105,
		Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
		Source: string(candle.CandleMergeSourceWSKline),
		Final:  true, FinalKnown: true, KlineEventAt: 30,
	})

	gotChild := ce.GetCandleByTimestamp(ex, mt, sym, "5m", closedTS)
	if gotChild == nil || gotChild.HasGap {
		t.Fatalf("child after late final = %+v, want unmarked", gotChild)
	}
	got15 := ce.GetCandleByTimestamp(ex, mt, sym, "15m", parent15TS)
	if got15 == nil || got15.HasGap || got15.GapKind != candle.GapUnknown {
		t.Fatalf("15m parent after late final = %+v, want clean", got15)
	}
	got30 := ce.GetCandleByTimestamp(ex, mt, sym, "30m", base)
	if got30 == nil || got30.HasGap || got30.GapKind != candle.GapUnknown {
		t.Fatalf("30m parent after late final = %+v, want clean", got30)
	}
}
