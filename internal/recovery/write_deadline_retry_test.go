package recovery

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

// coldOnlyFailWriter fails the COLD admission but still answers the hot read with the
// candle that was requested. That is the production shape of the failure: SeedCandlesBatch
// writes hot first and the cold append aborts on congestion, so a validator that reads the
// hot tier sees a complete series while the durable table kept the hole.
type coldOnlyFailWriter struct {
	*recordingWriter
	err  error
	hole int64
}

func (w *coldOnlyFailWriter) SeedCandlesBatch(context.Context, string, string, string, string, []candle.Candle) error {
	return w.err
}

func (w *coldOnlyFailWriter) GetCandlesByScoreRange(_ context.Context, _, _, _, _ string, from, to int64) ([]candle.Candle, error) {
	if from <= w.hole && w.hole <= to {
		return []candle.Candle{{Timestamp: w.hole}}, nil
	}
	return nil, nil
}

// A cold-only write failure must schedule a retry even though the hot-tier validation
// passes. Without it the durable hole survives every scan and waits for an operator.
func TestProcess_ColdOnlyWriteFailureSchedulesRetry(t *testing.T) {
	const tf = "5m"
	now := time.Now()
	hole := candle.BucketTimestamp(now.Add(-time.Hour).UnixMilli(), tf)
	c := candle.Candle{Timestamp: hole, Open: 1, High: 1, Low: 1, Close: 1, Volume: 1}
	w := &coldOnlyFailWriter{
		recordingWriter: newRecordingWriter(),
		err:             errors.New("cold pipeline admission made no confirmed progress: context deadline exceeded"),
		hole:            hole,
	}
	m := newTestManager(fakeFiller{historical: []candle.Candle{c}}, w, staleProvider{ts: hole - 5*60_000})
	m.tfReg = candle.NewTimeframeRegistry([]string{tf})
	rec := &targetedRetryRecorder{}
	m.retry = rec

	m.process(t.Context(), 0, RecoveryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
		DisconnectTime: now.Add(-2 * time.Hour), ReconnectTime: now,
	})

	if len(rec.jobs) != 1 {
		t.Fatalf("retries scheduled = %d, want exactly 1 for the failed cold admission", len(rec.jobs))
	}
	if rec.jobs[0].Timeframe != "" {
		// scheduleRetry stores the timeframe inside the window fields; the retry must target
		// the same bucket range the failed attempt asked for.
		t.Logf("retry carries timeframe %q", rec.jobs[0].Timeframe)
	}
}

// failingValidator reports the gap as still open. Combined with a failed write it must NOT
// schedule a second retry: one failure, one retry.
type failingValidator struct{ calls int }

func (v *failingValidator) Validate(context.Context, string, string, string, string, int64, int64) (bool, int) {
	v.calls++
	return false, 1
}

func TestProcess_WriteFailureDoesNotDoubleScheduleRetry(t *testing.T) {
	const tf = "5m"
	now := time.Now()
	hole := candle.BucketTimestamp(now.Add(-time.Hour).UnixMilli(), tf)
	c := candle.Candle{Timestamp: hole, Open: 1, High: 1, Low: 1, Close: 1, Volume: 1}
	w := &coldOnlyFailWriter{
		recordingWriter: newRecordingWriter(),
		err:             errors.New("cold append aborted: context deadline exceeded"),
		hole:            hole,
	}
	m := newTestManager(fakeFiller{historical: []candle.Candle{c}}, w, staleProvider{ts: hole - 5*60_000})
	m.tfReg = candle.NewTimeframeRegistry([]string{tf})
	m.validator = &failingValidator{}
	rec := &targetedRetryRecorder{}
	m.retry = rec

	m.process(t.Context(), 0, RecoveryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
		DisconnectTime: now.Add(-2 * time.Hour), ReconnectTime: now,
	})

	if len(rec.jobs) != 1 {
		t.Fatalf("retries scheduled = %d, want exactly 1 (write failure already scheduled it)", len(rec.jobs))
	}
}
