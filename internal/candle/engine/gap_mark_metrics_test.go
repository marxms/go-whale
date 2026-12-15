package engine

import (
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

func TestMarkOpenBucketGappedCountsIncompleteMetric(t *testing.T) {
	ce := NewCandleEngine(map[string]int{"default": 8})
	ts := candle.BucketTimestamp(time.Now().UnixMilli(), "5m")
	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{
		Timestamp: ts, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 10,
	})
	var gotN float64
	var gotEx, gotMT, gotTF string
	ce.SetMetrics(Metrics{OpenBucketMarkedIncompleteTotal: func(ex, mt, tf string, n float64) {
		gotEx, gotMT, gotTF, gotN = ex, mt, tf, n
	}})
	marked := ce.MarkOpenBucketGapped("binance", "future", "5m", []string{"BTC/USDT", "MISSING/USDT"})
	if len(marked) != 1 {
		t.Fatalf("marked = %+v, want one", marked)
	}
	if gotN != 1 || gotEx != "binance" || gotMT != "future" || gotTF != "5m" {
		t.Fatalf("metric = %v %s/%s/%s, want 1 binance/future/5m", gotN, gotEx, gotMT, gotTF)
	}
}

func TestDerivedParentReplacementCountsGapMarkCleared(t *testing.T) {
	const ex, mt, sym = "binance", "future", "FOLDED/USDT"
	ce := NewCandleEngine(map[string]int{"default": 100})
	ce.RegisterDerivedScope(ex, mt, "5m")
	base := candle.BucketTimestamp(time.Now().Add(-2*time.Hour).UnixMilli(), "15m")
	staleParent := candle.Candle{
		Timestamp: base, Open: 999, High: 999, Low: 1, Close: 999, Volume: 1,
		Source: "ws_kline", Origin: candle.OriginDerived,
		HasGap: true, GapKind: candle.GapProvisional,
	}
	ce.LoadStoredCandles(ex, mt, sym, "15m", []candle.Candle{staleParent})
	var cleared []string
	ce.SetMetrics(Metrics{GapMarkClearedTotal: func(source string) { cleared = append(cleared, source) }})
	const childMs = int64(5 * 60 * 1000)
	for i := int64(0); i < 3; i++ {
		ce.UpdateCandle(ex, mt, sym, "5m", candle.Candle{
			Timestamp: base + i*childMs, Open: 10, High: 12, Low: 9, Close: 11,
			Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
			Source: "ws_kline", Final: true, FinalKnown: true,
		})
	}
	ce.FoldUp(ex, mt, sym, "5m", base+2*childMs)
	got := ce.GetCandleByTimestamp(ex, mt, sym, "15m", base)
	if got == nil || got.HasGap {
		t.Fatalf("parent after fold = %+v, want clean replacement", got)
	}
	if len(cleared) != 1 || cleared[0] != "fold_children" {
		t.Fatalf("gap mark cleared sources = %v, want [fold_children]", cleared)
	}
}
