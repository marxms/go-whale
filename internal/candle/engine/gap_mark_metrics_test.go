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
