package recovery

import (
	"strings"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
	logger "github.com/marxms/go-whale/internal/platform/logging"
)

// scheduledRetryLogs counts the "retry scheduled" lines a capture saw. A duplicate Schedule must
// not add one: 34.352 lines for 3.221 jobs was the production symptom.
func scheduledRetryLogs(sink *logger.Sink) int {
	count := 0
	for _, record := range sink.Records() {
		if strings.Contains(record.Message, "gap recovery retry scheduled") {
			count++
		}
	}
	return count
}

// TestRetrySchedulerReenqueuesReadyJobs proves the N1 fix: a deferred retry job
// whose NextRetryAt has elapsed is handed to the re-enqueue callback (re-entering
// the worker pipeline), and a job not yet due is left untouched. Previously
// processLoop only logged "ready to be re-enqueued" and dropped the job.
func TestRetrySchedulerReenqueuesReadyJobs(t *testing.T) {
	r := &MemoryRetryScheduler{}
	r.pending.Store(true) // suppress the background processLoop for a deterministic test

	var got []BackfillRetryJob
	r.SetReenqueue(func(j BackfillRetryJob) { got = append(got, j) })

	r.Schedule(BackfillRetryJob{ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m"})

	// Before NextRetryAt elapses: nothing re-enqueued.
	r.processReadyOnce(time.Now())
	if len(got) != 0 {
		t.Fatalf("job re-enqueued before its retry time: got %d", len(got))
	}

	// After it elapses: re-enqueued exactly once, Attempt incremented by Schedule.
	r.processReadyOnce(time.Now().Add(RetryMaxDelay + time.Second))
	if len(got) != 1 {
		t.Fatalf("ready job not re-enqueued: got %d, want 1", len(got))
	}
	if got[0].Symbol != "BTC/USDT" || got[0].Attempt != 1 || got[0].Timeframe != "5m" {
		t.Fatalf("re-enqueued job wrong: %+v", got[0])
	}

	// Queue is drained: a second pass re-enqueues nothing.
	r.processReadyOnce(time.Now().Add(RetryMaxDelay + time.Second))
	if len(got) != 1 {
		t.Fatalf("ready job re-enqueued twice: got %d", len(got))
	}
}

// TestRetrySchedulerCoalescesBySymbol proves a symbol with multiple deferred
// timeframes re-enqueues ONCE per cycle (not once per TF), keeping the highest
// attempt — preventing the N×TF amplification when re-entering the whole-symbol
// worker pipeline.
func TestRetrySchedulerCoalescesBySymbol(t *testing.T) {
	r := &MemoryRetryScheduler{}
	r.pending.Store(true)

	var got []BackfillRetryJob
	r.SetReenqueue(func(j BackfillRetryJob) { got = append(got, j) })

	for _, tf := range []string{"5m", "15m", "1h", "4h"} {
		r.Schedule(BackfillRetryJob{ExchangeID: "binance", MarketType: "future", Symbol: "ETH/USDT", Timeframe: tf})
	}
	r.processReadyOnce(time.Now().Add(RetryMaxDelay + time.Second))

	if len(got) != 1 {
		t.Fatalf("expected 1 coalesced re-enqueue for the symbol, got %d", len(got))
	}
	if got[0].Symbol != "ETH/USDT" {
		t.Fatalf("wrong symbol: %s", got[0].Symbol)
	}
}

// TestRetrySchedulerDeduplicatesTheSameTargetedIdentity pins the collapse: three identical
// Schedule calls hold one queue entry, emit one log line, and drain once. Production logged 34.352
// lines for 3.221 jobs because every call appended and logged.
func TestRetrySchedulerDeduplicatesTheSameTargetedIdentity(t *testing.T) {
	log, sink := logger.NewCapture(logger.LevelDebug)
	r := &MemoryRetryScheduler{log: log}
	r.pending.Store(true) // suppress the background loop for a deterministic test

	var reenqueued []BackfillRetryJob
	r.SetReenqueue(func(j BackfillRetryJob) { reenqueued = append(reenqueued, j) })

	job := BackfillRetryJob{
		ExchangeID: "binance", MarketType: "spot", Symbol: "BTC/USDT", Timeframe: "5m",
		TargetedTimeframe: "5m", TargetedBucket: 1_790_000_100_000,
	}
	for i := 0; i < 3; i++ {
		r.Schedule(job)
	}

	if got := len(r.queue); got != 1 {
		t.Fatalf("queue entries = %d, want 1 for one repair identity: %+v", got, r.queue)
	}
	if got := r.queue[0].Attempt; got != 1 {
		t.Fatalf("attempt = %d, want 1", got)
	}
	if got := scheduledRetryLogs(sink); got != 1 {
		t.Fatalf("scheduled logs = %d, want 1 for three identical Schedule calls", got)
	}

	r.processReadyOnce(time.Now().Add(RetryMaxDelay + time.Second))
	if got := len(reenqueued); got != 1 {
		t.Fatalf("drained %d jobs, want exactly 1 for the deduplicated identity", got)
	}
}

// TestRetrySchedulerCollapsesToHigherAttemptAndEarliestDeadline pins the merge rule: the entry
// keeps the HIGHER attempt (replace/log once) and the EARLIEST NextRetryAt (an already-due retry is
// not delayed by a later schedule).
func TestRetrySchedulerCollapsesToHigherAttemptAndEarliestDeadline(t *testing.T) {
	log, sink := logger.NewCapture(logger.LevelDebug)
	r := &MemoryRetryScheduler{log: log}
	r.pending.Store(true)

	job := BackfillRetryJob{ExchangeID: "binance", MarketType: "spot", Symbol: "BTC/USDT", Timeframe: "5m"}
	job.Attempt = 4 // Schedule increments to 5: an 80 s backoff.
	r.Schedule(job)
	if got := len(r.queue); got != 1 || r.queue[0].Attempt != 5 {
		t.Fatalf("first schedule: queue=%+v", r.queue)
	}
	laterAt := r.queue[0].NextRetryAt

	// A LOWER attempt arrives later with a shorter backoff: the attempt stays 5, the deadline
	// moves to the earlier instant, and no new log line is emitted.
	job.Attempt = 0 // increments to 1: a 5 s backoff.
	r.Schedule(job)
	if got := len(r.queue); got != 1 {
		t.Fatalf("lower attempt appended a second entry: %+v", r.queue)
	}
	if got := r.queue[0].Attempt; got != 5 {
		t.Fatalf("attempt = %d, want the higher 5", got)
	}
	if !r.queue[0].NextRetryAt.Before(laterAt) {
		t.Fatalf("NextRetryAt = %v, want the earlier deadline before %v", r.queue[0].NextRetryAt, laterAt)
	}
	earliest := r.queue[0].NextRetryAt
	if got := scheduledRetryLogs(sink); got != 1 {
		t.Fatalf("lower attempt logged: scheduled logs = %d, want 1", got)
	}

	// A HIGHER attempt replaces the entry and logs exactly once; the earliest deadline survives.
	job.Attempt = 9 // increments to 10.
	r.Schedule(job)
	if got := len(r.queue); got != 1 || r.queue[0].Attempt != 10 {
		t.Fatalf("higher attempt did not replace: %+v", r.queue)
	}
	if !r.queue[0].NextRetryAt.Equal(earliest) {
		t.Fatalf("NextRetryAt = %v, want the earliest %v kept across the replacement", r.queue[0].NextRetryAt, earliest)
	}
	if got := scheduledRetryLogs(sink); got != 2 {
		t.Fatalf("scheduled logs = %d, want 2 (initial + the one higher attempt)", got)
	}
}

// TestRetrySchedulerKeepsDistinctIdentitiesSeparate pins the identity: different targeted buckets,
// different timeframes and different symbols are different repairs, while bulk jobs for one symbol
// share the same scope|symbol identity the drain uses.
func TestRetrySchedulerKeepsDistinctIdentitiesSeparate(t *testing.T) {
	r := &MemoryRetryScheduler{}
	r.pending.Store(true)

	base := BackfillRetryJob{ExchangeID: "binance", MarketType: "spot", Symbol: "BTC/USDT", Timeframe: "5m"}
	fiveA := base
	fiveA.TargetedTimeframe, fiveA.TargetedBucket = "5m", 1_000
	fiveB := fiveA
	fiveB.TargetedBucket = 2_000
	fifteen := base
	fifteen.Timeframe, fifteen.TargetedTimeframe, fifteen.TargetedBucket = "15m", "15m", 1_000
	otherSymbol := fiveA
	otherSymbol.Symbol = "ETH/USDT"
	for _, job := range []BackfillRetryJob{fiveA, fiveB, fifteen, otherSymbol} {
		r.Schedule(job)
	}
	if got := len(r.queue); got != 4 {
		t.Fatalf("targeted identities = %d entries, want 4: %+v", got, r.queue)
	}

	// Bulk jobs carry no bucket: two timeframes for one symbol share the drain identity.
	bulkFive, bulkHour := base, base
	bulkHour.Timeframe = "1h"
	r.Schedule(bulkFive)
	r.Schedule(bulkHour)
	if got := len(r.queue); got != 5 {
		t.Fatalf("bulk identity = %d entries, want 5 (the two bulk jobs collapse): %+v", got, r.queue)
	}
}

// TestRetrySchedulerDrainFreesTheIdentity proves a drained retry no longer blocks a later genuine
// failure for the same repair: the dedupe window is the QUEUE, not a permanent tombstone.
func TestRetrySchedulerDrainFreesTheIdentity(t *testing.T) {
	r := &MemoryRetryScheduler{}
	r.pending.Store(true)

	var reenqueued []BackfillRetryJob
	r.SetReenqueue(func(j BackfillRetryJob) { reenqueued = append(reenqueued, j) })

	job := BackfillRetryJob{
		ExchangeID: "binance", MarketType: "spot", Symbol: "BTC/USDT", Timeframe: "5m",
		TargetedTimeframe: "5m", TargetedBucket: 1_790_000_100_000,
	}
	r.Schedule(job)
	r.processReadyOnce(time.Now().Add(RetryMaxDelay + time.Second))
	if len(reenqueued) != 1 || len(r.queue) != 0 {
		t.Fatalf("first drain: reenqueued=%d queue=%d", len(reenqueued), len(r.queue))
	}

	// The same repair fails again: the identity is free, so it schedules and drains again.
	r.Schedule(job)
	if got := len(r.queue); got != 1 {
		t.Fatalf("post-drain schedule held %d entries, want 1", got)
	}
	r.processReadyOnce(time.Now().Add(RetryMaxDelay + time.Second))
	if got := len(reenqueued); got != 2 {
		t.Fatalf("drained %d jobs, want 2 (one per genuine failure)", got)
	}
}

// TestRetrySchedulerMaxAttemptTerminalPathIsUnchanged keeps the budget terminal: an attempt past
// RetryMaxAttempts logs ERROR and enqueues nothing.
func TestRetrySchedulerMaxAttemptTerminalPathIsUnchanged(t *testing.T) {
	log, sink := logger.NewCapture(logger.LevelDebug)
	r := &MemoryRetryScheduler{log: log}
	r.pending.Store(true)

	job := BackfillRetryJob{ExchangeID: "binance", MarketType: "spot", Symbol: "BTC/USDT", Timeframe: "5m"}
	job.Attempt = RetryMaxAttempts // Schedule increments past the cap.
	r.Schedule(job)

	if got := len(r.queue); got != 0 {
		t.Fatalf("over-budget job enqueued %d entries, want 0: %+v", got, r.queue)
	}
	level, ok := sink.LevelOf("exceeded max retry attempts")
	if !ok || level != logger.LevelError {
		t.Fatalf("terminal log level = %v ok=%v, want ERROR", level, ok)
	}
	if got := scheduledRetryLogs(sink); got != 0 {
		t.Fatalf("terminal path also logged 'retry scheduled' %d times", got)
	}
}

// TestRetryCarriesPriorityForTargetedRepairs closes the reserve gap across the retry round-trip:
// a targeted repair that fails for real must keep its Priority through BackfillRetryJob and the
// re-enqueued RecoveryJob, so it is still admitted at the reserve; a bulk retry stays non-priority
// and is deferred there.
func TestRetryCarriesPriorityForTargetedRepairs(t *testing.T) {
	t.Parallel()

	t.Run("targeted retry keeps the reserved burst", func(t *testing.T) {
		t.Parallel()
		f := &erroringFiller{}
		m := newTestManager(f, newRecordingWriter(), nil)
		target := candle.BucketTimestamp(time.Now().Add(-time.Hour).UnixMilli(), "1m")

		m.process(t.Context(), 0, RecoveryJob{
			ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
			DisconnectTime: time.UnixMilli(target), ReconnectTime: time.UnixMilli(target),
			TargetedTimeframe: "1m", TargetedBucket: target, Priority: true,
		})
		queued := queuedRetries(m.retry.(*MemoryRetryScheduler))
		if len(queued) != 1 {
			t.Fatalf("retry queue = %+v, want one entry", queued)
		}
		if !queued[0].Priority {
			t.Fatal("BackfillRetryJob.Priority = false: the targeted retry lost the reserved-burst protection")
		}

		m.reenqueueRetryJob(queued[0])
		var retried RecoveryJob
		select {
		case retried = <-m.queue.ReadPriority():
		default:
			t.Fatal("targeted retry was not re-enqueued on the priority lane")
		}
		if !retried.Priority {
			t.Fatal("re-enqueued RecoveryJob.Priority = false")
		}

		// At the reserve, the retried targeted job is admitted by the gate.
		now := time.Now()
		m.budget = newRESTBudget(1, 8)
		m.budget.now = func() time.Time { return now }
		m.budget.tokens = m.budget.burst * priorityReserveFraction
		m.process(t.Context(), 0, retried)
		if f.calls != 2 {
			t.Fatalf("filler calls = %d, want 2: the priority retry was deferred at the reserve", f.calls)
		}
	})

	t.Run("bulk retry stays non-priority", func(t *testing.T) {
		t.Parallel()
		f := &erroringFiller{}
		m := newTestManager(f, newRecordingWriter(), nil)

		m.process(t.Context(), 0, RecoveryJob{
			ExchangeID: "binance", MarketType: "future", Symbol: "ETH/USDT",
			DisconnectTime: time.Now().Add(-time.Minute), ReconnectTime: time.Now(),
		})
		queued := queuedRetries(m.retry.(*MemoryRetryScheduler))
		if len(queued) != 1 {
			t.Fatalf("retry queue = %+v, want one entry", queued)
		}
		if queued[0].Priority {
			t.Fatal("BackfillRetryJob.Priority = true for a bulk job")
		}

		m.reenqueueRetryJob(queued[0])
		var retried RecoveryJob
		select {
		case retried = <-m.queue.Read():
		default:
			t.Fatal("bulk retry was not re-enqueued on the bulk lane")
		}
		if retried.Priority {
			t.Fatal("re-enqueued bulk RecoveryJob.Priority = true")
		}

		// At the reserve, the bulk retry is deferred instead of spending the reserved burst.
		now := time.Now()
		m.budget = newRESTBudget(1, 8)
		m.budget.now = func() time.Time { return now }
		m.budget.tokens = m.budget.burst * priorityReserveFraction
		m.process(t.Context(), 0, retried)
		if f.calls != 1 {
			t.Fatalf("filler calls = %d, want 1: the bulk retry consumed the reserve", f.calls)
		}
		if len(m.delayed) != 1 {
			t.Fatalf("bulk retry was not deferred at the reserve: delayed=%d", len(m.delayed))
		}
	})
}

// TestManagerReenqueuePreservesAttempt proves the attempt budget survives the
// BackfillRetryJob -> RecoveryJob round-trip, so re-enqueued retries still reach
// the RetryMaxAttempts cap instead of resetting to attempt 1 forever.
func TestManagerReenqueuePreservesAttempt(t *testing.T) {
	m := newTestManager(fakeFiller{}, newRecordingWriter(), nil)

	m.reenqueueRetryJob(BackfillRetryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT", Attempt: 5,
	})

	select {
	case job := <-m.queue.Read():
		if job.Symbol != "BTC/USDT" {
			t.Fatalf("wrong symbol: %s", job.Symbol)
		}
		if job.RetryAttempt != 5 {
			t.Fatalf("attempt not preserved across re-enqueue: got %d, want 5", job.RetryAttempt)
		}
	default:
		t.Fatal("re-enqueued job did not land in the worker queue")
	}
}
