package recovery

import (
	"context"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

// countingRetryScheduler records how many retry chains the worker opens.
type countingRetryScheduler struct{ scheduled int }

func (s *countingRetryScheduler) Schedule(BackfillRetryJob)           { s.scheduled++ }
func (s *countingRetryScheduler) SetReenqueue(func(BackfillRetryJob)) {}
func (s *countingRetryScheduler) Start(context.Context)               {}
func (s *countingRetryScheduler) Stop()                               {}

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
	job := RecoveryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
		TargetedTimeframe: tf, TargetedBucket: bucket,
		DisconnectTime: time.UnixMilli(bucket), ReconnectTime: time.UnixMilli(bucket),
	}
	m.process(t.Context(), 0, job)
	if m.BucketConfirmedEmpty("binance", "future", "BTC/USDT", tf, bucket) {
		t.Fatal("ONE empty answer confirmed the bucket: a provider hiccup would freeze a real repair")
	}
	m.process(t.Context(), 0, job)
	if !m.BucketConfirmedEmpty("binance", "future", "BTC/USDT", tf, bucket) {
		t.Fatal("two independent empty answers must confirm the bucket")
	}
	if m.BucketConfirmedEmpty("binance", "future", "BTC/USDT", tf, bucket+300_000) {
		t.Fatal("the mark leaked to a neighbouring bucket")
	}
}

// A closed targeted bucket with NO venue data needs at most ONE retry — the second independent
// answer that confirms the empty mark. Past that, re-asking up to the attempt cap only burns REST
// and logs a terminal failure for every symbol (measured: 500 symbols × 12 attempts of 1w on one
// boot sweep).
func TestProcess_EmptyTargetedFillStopsAfterConfirmation(t *testing.T) {
	const tf = "5m"
	bucket := candle.BucketTimestamp(time.Now().Add(-48*time.Hour).UnixMilli(), tf)
	m := newTestManager(fakeFiller{}, newRecordingWriter(), staleProvider{ts: bucket})
	m.tfReg = candle.NewTimeframeRegistry([]string{tf})
	retry := &countingRetryScheduler{}
	m.retry = retry

	job := RecoveryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
		TargetedTimeframe: tf, TargetedBucket: bucket,
		DisconnectTime: time.UnixMilli(bucket), ReconnectTime: time.UnixMilli(bucket),
	}
	m.process(t.Context(), 0, job)
	if retry.scheduled != 1 {
		t.Fatalf("retry chains after the first empty answer = %d, want 1 for the second observation", retry.scheduled)
	}
	m.process(t.Context(), 0, job)
	if retry.scheduled != 1 {
		t.Fatalf("retry chains after the confirmed empty = %d, want 1: the chain must stop", retry.scheduled)
	}
}

// A targeted repair of the still-OPEN bucket cannot settle an in-progress candle; the close path
// owns it. Retrying now asks a question the venue cannot answer yet.
func TestProcess_OpenTargetedBucketDoesNotRetry(t *testing.T) {
	const tf = "5m"
	current := candle.BucketTimestamp(time.Now().UnixMilli(), tf)
	f := fakeFiller{current: &candle.Candle{Timestamp: current, Open: 1, High: 1, Low: 1, Close: 1, Volume: 1}}
	m := newTestManager(f, newRecordingWriter(), staleProvider{ts: current})
	m.tfReg = candle.NewTimeframeRegistry([]string{tf})
	retry := &countingRetryScheduler{}
	m.retry = retry

	job := RecoveryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
		TargetedTimeframe: tf, TargetedBucket: current,
		DisconnectTime: time.UnixMilli(current), ReconnectTime: time.Now(),
	}
	m.process(t.Context(), 0, job)

	if retry.scheduled != 0 {
		t.Fatalf("retry chains = %d, want 0 while the target bucket is still open", retry.scheduled)
	}
}
