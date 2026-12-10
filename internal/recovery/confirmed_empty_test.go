package recovery

import (
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

// A targeted repair whose venue answer is empty must mark the bucket. Without the mark the
// completeness scan re-enqueues the same no-trade span every cycle, forever.
func TestProcess_EmptyTargetedFillMarksConfirmedEmpty(t *testing.T) {
	const tf = "5m"
	bucket := candle.BucketTimestamp(time.Now().Add(-48*time.Hour).UnixMilli(), tf)
	w := newRecordingWriter()
	m := newTestManager(fakeFiller{}, w, staleProvider{ts: bucket})
	m.tfReg = candle.NewTimeframeRegistry([]string{tf})

	if m.BucketConfirmedEmpty("binance", "future", "BTC/USDT", tf, bucket) {
		t.Fatal("premature: nothing was marked yet")
	}
	m.process(t.Context(), 0, RecoveryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
		TargetedTimeframe: tf, TargetedBucket: bucket,
		DisconnectTime: time.UnixMilli(bucket), ReconnectTime: time.UnixMilli(bucket),
	})
	if !m.BucketConfirmedEmpty("binance", "future", "BTC/USDT", tf, bucket) {
		t.Fatal("an empty venue answer did not mark the bucket; the scan will retry it forever")
	}
	if m.BucketConfirmedEmpty("binance", "future", "BTC/USDT", tf, bucket+300_000) {
		t.Fatal("the mark leaked to a neighbouring bucket")
	}
}
