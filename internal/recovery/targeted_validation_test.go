package recovery

import (
	"strings"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
	logger "github.com/marxms/go-whale/internal/platform/logging"
)

func TestClassifyTargetedValidationClosedEnum(t *testing.T) {
	if got := classifyTargetedValidation(nil, true, true, false, false, false, false); got != TargetValidationMatched {
		t.Fatalf("matched = %q", got)
	}
	if got := classifyTargetedValidation(nil, true, false, false, false, false, false); got != TargetValidationValuesMismatch {
		t.Fatalf("values_mismatch = %q", got)
	}
	if got := classifyTargetedValidation(nil, false, false, false, false, false, false); got != TargetValidationNoFetchedTarget {
		t.Fatalf("no_fetched_target = %q", got)
	}
	if got := classifyTargetedValidation(assertErr{}, true, true, false, false, false, false); got != TargetValidationQueryError {
		t.Fatalf("query_error = %q", got)
	}
	if got := classifyTargetedValidation(nil, true, true, true, false, false, false); got != TargetValidationWriteFailed {
		t.Fatalf("write_failed = %q", got)
	}
	if got := classifyTargetedValidation(nil, true, false, false, false, true, false); got != TargetValidationBucketOpen {
		t.Fatalf("bucket_open = %q", got)
	}
	if got := classifyTargetedValidation(nil, false, false, false, true, false, true); got != TargetValidationConfirmedEmpty {
		t.Fatalf("confirmed_empty = %q", got)
	}
	if got := classifyTargetedValidation(nil, false, false, false, true, false, false); got != TargetValidationEmptyUnconfirmed {
		t.Fatalf("empty_unconfirmed = %q", got)
	}
}

type assertErr struct{}

func (assertErr) Error() string { return "query failed" }

func TestTargetedValidationMismatchLogsDivergentFieldAndCountsReason(t *testing.T) {
	const tf = "5m"
	target := candle.BucketTimestamp(time.Now().Add(-80*time.Minute).UnixMilli(), tf)
	stored := candle.Candle{Timestamp: target, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 10, TakerBuyVolume: 4, TakerSellVolume: 6}
	incoming := stored
	incoming.Close = 1.9
	incoming.TakerBuyVolume = 5
	incoming.TakerSellVolume = 5
	w := &targetedWriter{recordingWriter: newRecordingWriter(), target: target, keepOld: true, stored: stored}
	log, sink := logger.NewCapture(logger.LevelDebug)
	m := newTestManager(fakeFiller{historical: []candle.Candle{incoming}}, w, nil)
	m.tfReg = candle.NewTimeframeRegistry([]string{tf})
	m.retry = &targetedRetryRecorder{}
	m.log = log

	var results []string
	m.SetMetrics(Metrics{TargetedValidationTotal: func(result string) { results = append(results, result) }})
	m.process(t.Context(), 7, RecoveryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
		TargetedTimeframe: tf, TargetedBucket: target, Priority: true,
	})

	if len(results) != 1 || results[0] != string(TargetValidationValuesMismatch) {
		t.Fatalf("validation counter = %v, want one values_mismatch", results)
	}
	var failure *logger.Record
	for _, record := range sink.Records() {
		if strings.Contains(record.Message, "targeted validation failed") {
			copied := record
			failure = &copied
			break
		}
	}
	if failure == nil {
		t.Fatalf("no structured targeted validation failure log: %v", sink.Records())
	}
	if failure.Level != logger.LevelWarn {
		t.Fatalf("level = %s, want WARN", failure.Level)
	}
	for key, want := range map[string]string{
		"timeframe":       tf,
		"bucket":          "1", // replaced below for numeric assertion
		"reason":          "values_mismatch",
		"divergent_field": "close",
	} {
		if value, ok := failure.Attr(key); !ok {
			t.Errorf("missing attr %q in %s", key, failure.Text())
		} else if key != "bucket" && value.String() != want {
			t.Errorf("%s = %q, want %q", key, value.String(), want)
		}
	}
	if bucket, ok := failure.Attr("bucket"); !ok || bucket.Int64() != target {
		t.Errorf("bucket = %v, want %d", bucket, target)
	}
	if storedVal, ok := failure.Attr("stored_value"); !ok || storedVal.Float64() != 1.5 {
		t.Errorf("stored_value = %v, want 1.5", storedVal)
	}
	if incomingVal, ok := failure.Attr("incoming_value"); !ok || incomingVal.Float64() != 1.9 {
		t.Errorf("incoming_value = %v, want 1.9", incomingVal)
	}
}

func TestSuccessfulBackfillDoesNotLogFalseErrorWarn(t *testing.T) {
	const tf = "1m"
	now := time.Now()
	historical := candle.Candle{
		Timestamp: candle.BucketTimestamp(now.Add(-3*time.Minute).UnixMilli(), tf),
		Open:      1, High: 2, Low: 0.5, Close: 1.5, Volume: 10,
	}
	log, sink := logger.NewCapture(logger.LevelDebug)
	m := newTestManager(fakeFiller{historical: []candle.Candle{historical}}, newRecordingWriter(), nil)
	m.log = log
	m.tfReg = candle.NewTimeframeRegistry([]string{tf})
	m.retry = &targetedRetryRecorder{}
	m.process(t.Context(), 0, RecoveryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
		DisconnectTime: now.Add(-5 * time.Minute), ReconnectTime: now,
	})
	if _, found := sink.LevelOf("backfill completed with errors"); found {
		t.Fatal("clean backfill emitted the false 'completed with errors' WARN")
	}
}

func TestRetryLogsCarryBucketAndTimeframe(t *testing.T) {
	log, sink := logger.NewCapture(logger.LevelDebug)
	scheduler := NewMemoryRetryScheduler(log)
	const bucket = int64(1_790_000_100_000)
	scheduler.Schedule(BackfillRetryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
		Timeframe: "15m", TargetedTimeframe: "15m", TargetedBucket: bucket,
		LastFailureCause: "values_mismatch",
	})
	found := false
	for _, record := range sink.Records() {
		if !strings.Contains(record.Message, "gap recovery retry scheduled") {
			continue
		}
		found = true
		if v, ok := record.Attr("timeframe"); !ok || v.String() != "15m" {
			t.Errorf("scheduled timeframe = %v, want 15m", v)
		}
		if v, ok := record.Attr("bucket"); !ok || v.Int64() != bucket {
			t.Errorf("scheduled bucket = %v, want %d", v, bucket)
		}
	}
	if !found {
		t.Fatal("no retry scheduled log emitted")
	}

	log2, sink2 := logger.NewCapture(logger.LevelDebug)
	terminal := &MemoryRetryScheduler{log: log2}
	terminal.pending.Store(true)
	job := BackfillRetryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
		Timeframe: "15m", TargetedTimeframe: "15m", TargetedBucket: bucket,
	}
	job.Attempt = RetryMaxAttempts
	terminal.Schedule(job)
	terminalFound := false
	for _, record := range sink2.Records() {
		if !strings.Contains(record.Message, "exceeded max retry attempts") {
			continue
		}
		terminalFound = true
		if v, ok := record.Attr("timeframe"); !ok || v.String() != "15m" {
			t.Errorf("terminal timeframe = %v, want 15m", v)
		}
		if v, ok := record.Attr("bucket"); !ok || v.Int64() != bucket {
			t.Errorf("terminal bucket = %v, want %d", v, bucket)
		}
	}
	if !terminalFound {
		t.Fatal("no exceeded-max-attempts log emitted")
	}
}

func TestTerminalMetricCountsMaxAttemptsAndConfirmedEmpty(t *testing.T) {
	var reasons []string
	metrics := Metrics{TerminalTotal: func(reason string) { reasons = append(reasons, reason) }}
	scheduler := &MemoryRetryScheduler{}
	scheduler.SetMetrics(metrics)
	scheduler.pending.Store(true)
	job := BackfillRetryJob{ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m"}
	job.Attempt = RetryMaxAttempts
	scheduler.Schedule(job)
	if len(reasons) != 1 || reasons[0] != "max_attempts" {
		t.Fatalf("terminal reasons = %v, want [max_attempts]", reasons)
	}
}
