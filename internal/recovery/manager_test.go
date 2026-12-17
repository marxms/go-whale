package recovery

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
	logger "github.com/marxms/go-whale/internal/platform/logging"
)

// exhaustRESTBudget pins the gate closed for the whole test: the token bucket has no token and
// its clock is frozen, so allow() cannot refill.
func exhaustRESTBudget(m *Manager) {
	now := time.Now()
	m.budget = newRESTBudget(1, 1)
	m.budget.now = func() time.Time { return now }
	m.budget.tokens = 0
}

// erroringFiller fails every fetch, exercising the real-retry path.
type erroringFiller struct{ calls int }

func (f *erroringFiller) Name() string { return "erroring" }
func (f *erroringFiller) Fill(context.Context, HistorySource, FillRequest) (FillResult, error) {
	f.calls++
	return FillResult{}, errors.New("venue down")
}

// queuedRetries copies the scheduler's pending retries under its lock.
func queuedRetries(s *MemoryRetryScheduler) []BackfillRetryJob {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]BackfillRetryJob, len(s.queue))
	copy(out, s.queue)
	return out
}

// TestBudgetExhaustionParksTheWholeJobWithoutAdvancingTheAttempt pins backpressure: no fetch was
// made, so the deferral must not consume the attempt budget. The whole job is parked with a short
// delay through the existing delayed lane, for bulk AND targeted repairs.
func TestBudgetExhaustionParksTheWholeJobWithoutAdvancingTheAttempt(t *testing.T) {
	target := time.Now().Add(-time.Hour).UnixMilli()
	for _, tc := range []struct {
		name string
		job  RecoveryJob
	}{
		{
			name: "bulk",
			job: RecoveryJob{
				ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
				DisconnectTime: time.Now().Add(-time.Minute), ReconnectTime: time.Now(),
			},
		},
		{
			name: "targeted",
			job: RecoveryJob{
				ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
				DisconnectTime: time.UnixMilli(target), ReconnectTime: time.UnixMilli(target),
				TargetedTimeframe: "1m", TargetedBucket: target,
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &capturingFiller{}
			m := newTestManager(f, newRecordingWriter(), nil)
			retries := &targetedRetryRecorder{}
			m.retry = retries
			exhaustRESTBudget(m)

			job := tc.job
			job.RetryAttempt = 3 // a retry already in flight must keep its budget
			for i := 0; i < 4; i++ {
				m.process(t.Context(), 0, job)
				if len(f.got) != 0 {
					t.Fatalf("budget-denied job issued a fetch after %d deferrals", i)
				}
				if len(m.delayed) != 1 {
					t.Fatalf("delayed jobs = %d, want the whole job parked once", len(m.delayed))
				}
				parked := m.delayed[0].job
				if parked.Delay <= 0 {
					t.Fatalf("parked job Delay = %v, want a positive deferral delay", parked.Delay)
				}
				if parked.RetryAttempt != 3 {
					t.Fatalf("parked RetryAttempt = %d, want 3: a deferral is not a retry", parked.RetryAttempt)
				}
				if tc.job.TargetedBucket > 0 &&
					(parked.TargetedBucket != tc.job.TargetedBucket || parked.TargetedTimeframe != tc.job.TargetedTimeframe) {
					t.Fatalf("parked targeted job lost its identity: %+v", parked)
				}
				if parked.window != tc.job.window {
					t.Fatalf("parked window = %+v, want %+v", parked.window, tc.job.window)
				}

				m.delayed = nil
				job = parked
				job.Delay = 0 // as the delayed lane promotes it
			}

			if len(retries.jobs) != 0 {
				t.Fatalf("deferrals scheduled %d retries, want 0", len(retries.jobs))
			}
			if len(f.got) != 0 {
				t.Fatalf("filler calls = %d, want 0", len(f.got))
			}
		})
	}
}

// TestGenuineFetchFailureAfterDeferralAdvancesAndStillTerminates keeps the attempt budget honest:
// only a real fetch failure advances it, and the RetryMaxAttempts terminal path still applies.
func TestGenuineFetchFailureAfterDeferralAdvancesAndStillTerminates(t *testing.T) {
	log, _ := logger.NewCapture(logger.LevelDebug)
	f := &erroringFiller{}
	m := newTestManager(f, newRecordingWriter(), nil)
	m.retry = NewMemoryRetryScheduler(log)

	m.process(t.Context(), 0, RecoveryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
		DisconnectTime: time.Now().Add(-time.Minute), ReconnectTime: time.Now(),
		RetryAttempt: 1,
	})
	queued := queuedRetries(m.retry.(*MemoryRetryScheduler))
	if len(queued) != 1 || queued[0].Attempt != 2 {
		t.Fatalf("retry queue = %+v, want one entry at attempt 2: a real failure advances", queued)
	}

	terminalLog, sink := logger.NewCapture(logger.LevelDebug)
	f2 := &erroringFiller{}
	m2 := newTestManager(f2, newRecordingWriter(), nil)
	m2.retry = NewMemoryRetryScheduler(terminalLog)
	m2.process(t.Context(), 0, RecoveryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
		DisconnectTime: time.Now().Add(-time.Minute), ReconnectTime: time.Now(),
		RetryAttempt: RetryMaxAttempts,
	})
	if queued := queuedRetries(m2.retry.(*MemoryRetryScheduler)); len(queued) != 0 {
		t.Fatalf("over-budget real attempt enqueued: %+v", queued)
	}
	if level, ok := sink.LevelOf("exceeded max retry attempts"); !ok || level != logger.LevelError {
		t.Fatalf("terminal log level = %v ok=%v, want ERROR", level, ok)
	}
}

// TestBudgetDeferralWarnIsRateLimitedButEveryDeferralIsCounted pins the operator experience: one
// WARN per identity per minute, repeats at Debug, while the metric still counts every deferral.
func TestBudgetDeferralWarnIsRateLimitedButEveryDeferralIsCounted(t *testing.T) {
	capture, sink := logger.NewCapture(logger.LevelDebug)
	f := &capturingFiller{}
	m := newTestManager(f, newRecordingWriter(), nil)
	m.log = capture
	m.retry = &targetedRetryRecorder{}
	deferred := 0
	m.SetMetrics(Metrics{RESTBudgetDeferredTotal: func(_, _ string) { deferred++ }})
	exhaustRESTBudget(m)

	job := RecoveryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
		DisconnectTime: time.Now().Add(-time.Minute), ReconnectTime: time.Now(),
		RetryAttempt: 2,
	}
	for i := 0; i < 5; i++ {
		m.process(t.Context(), 0, job)
		if len(m.delayed) != 1 {
			t.Fatalf("deferral %d parked %d jobs, want the deferral lane entry", i, len(m.delayed))
		}
		parked := m.delayed[0].job
		m.delayed = nil
		job = parked
		job.Delay = 0
	}

	if deferred != 5 {
		t.Fatalf("REST budget deferred metric = %d, want every one of the 5 deferrals", deferred)
	}
	warns, debugs := budgetDeferralLogCounts(sink)
	if warns != 1 {
		t.Fatalf("WARN lines = %d, want 1 per identity per minute", warns)
	}
	if debugs != 4 {
		t.Fatalf("Debug lines = %d, want the 4 repeat deferrals", debugs)
	}

	// A different identity gets its own WARN.
	other := job
	other.Symbol = "ETH/USDT"
	other.Delay = 0
	m.process(t.Context(), 0, other)
	warns, _ = budgetDeferralLogCounts(sink)
	if warns != 2 {
		t.Fatalf("WARN lines after a second identity = %d, want 2", warns)
	}
}

func budgetDeferralLogCounts(sink *logger.Sink) (warns, debugs int) {
	for _, record := range sink.Records() {
		if !strings.Contains(record.Message, "REST budget exhausted") {
			continue
		}
		switch record.Level {
		case logger.LevelWarn:
			warns++
		case logger.LevelDebug:
			debugs++
		}
	}
	return warns, debugs
}

// TestPriorityJobsUseTheReservedBurstWhileBulkIsDeferred pins the gate: at the reserve, a bulk
// job is deferred (metric counted) while a Priority job is admitted and reaches the filler.
func TestPriorityJobsUseTheReservedBurstWhileBulkIsDeferred(t *testing.T) {
	f := &capturingFiller{}
	m := newTestManager(f, newRecordingWriter(), nil)
	m.retry = &targetedRetryRecorder{}
	deferred := 0
	m.SetMetrics(Metrics{RESTBudgetDeferredTotal: func(_, _ string) { deferred++ }})

	// Exactly at the reserve (25% of burst 8): bulk denied, priority admitted.
	now := time.Now()
	m.budget = newRESTBudget(1, 8)
	m.budget.now = func() time.Time { return now }
	m.budget.tokens = m.budget.burst * priorityReserveFraction

	bulk := RecoveryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
		DisconnectTime: time.Now().Add(-time.Minute), ReconnectTime: time.Now(),
	}
	m.process(t.Context(), 0, bulk)
	if len(f.got) != 0 {
		t.Fatalf("bulk job fetched at the priority reserve: %d fills", len(f.got))
	}
	if len(m.delayed) != 1 {
		t.Fatalf("bulk job was not deferred at the reserve: delayed=%d", len(m.delayed))
	}
	if deferred != 1 {
		t.Fatalf("deferral metric = %d, want the bulk denial counted", deferred)
	}

	target := candle.BucketTimestamp(time.Now().Add(-time.Hour).UnixMilli(), "1m")
	priority := RecoveryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT",
		DisconnectTime: time.UnixMilli(target), ReconnectTime: time.UnixMilli(target),
		TargetedTimeframe: "1m", TargetedBucket: target, Priority: true,
	}
	m.process(t.Context(), 0, priority)
	if len(f.got) != 1 {
		t.Fatalf("priority job was not admitted at the reserve: fills=%d, want 1", len(f.got))
	}
	if deferred != 1 {
		t.Fatalf("priority admission counted a deferral: metric=%d", deferred)
	}
}

// TestBudgetDeferralWarnMapIsBounded keeps the rate-limit state from leaking when many distinct
// identities are deferred.
func TestBudgetDeferralWarnMapIsBounded(t *testing.T) {
	log, _ := logger.NewCapture(logger.LevelDebug)
	m := newTestManager(&capturingFiller{}, newRecordingWriter(), nil)
	m.log = log
	for i := 0; i < budgetWarnCap+64; i++ {
		m.warnBudgetDeferred(0, "binance", "future", fmt.Sprintf("S%d/USDT", i), "1m")
	}
	m.budgetWarnMu.Lock()
	size := len(m.budgetWarnedAt)
	m.budgetWarnMu.Unlock()
	if size > budgetWarnCap {
		t.Fatalf("rate-limit map holds %d identities, want at most %d", size, budgetWarnCap)
	}
}

// TestManagerQueueFull verifies that when the queue is full, excess jobs are
// coalesced into the pending backlog.
func TestManagerQueueFull(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	m := NewManager(nil, 1, nil)
	// Replace the default queue with a tiny one for testing
	m.queue = NewCoalescingQueue(2, 8)

	now := time.Now()
	syms := []string{"BTC/USDT", "ETH/USDT", "SOL/USDT", "DOGE/USDT", "XRP/USDT"}

	// Override context so workers don't start processing unexpectedly
	m.ctx = ctx
	m.cancel = cancel

	m.EnqueueBatch("binance", "swap", syms, now.Add(-5*time.Second), now)

	// Queue size is 2, so 3 should be coalesced into pending backlog.
	stats := m.Stats()
	if stats.Queued != 2 {
		t.Errorf("expected 2 queued, got %d", stats.Queued)
	}
	if stats.Pending != 3 {
		t.Errorf("expected 3 pending, got %d", stats.Pending)
	}
	if stats.Coalesced != 3 {
		t.Errorf("expected 3 coalesced, got %d", stats.Coalesced)
	}
	if stats.Failed != 0 {
		t.Errorf("expected 0 failed, got %d", stats.Failed)
	}

	// A batch job is BULK work: it must not carry the priority flag that protects the budget
	// reserve for proof/operator repairs.
	select {
	case job := <-m.queue.Read():
		if job.Priority {
			t.Fatal("EnqueueBatch marked a bulk job as priority")
		}
	default:
		t.Fatal("batch job missing from the queue")
	}
}

// TestManagerQueueSaturationIncrementsFailed verifies that when both queue
// and pending backlog are full, jobs are counted as failed.
func TestManagerQueueSaturationIncrementsFailed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	m := NewManager(nil, 1, nil)
	m.queue = NewCoalescingQueue(1, 1)
	m.ctx = ctx
	m.cancel = cancel

	now := time.Now()
	syms := []string{"BTC/USDT", "ETH/USDT", "SOL/USDT"}
	m.EnqueueBatch("binance", "swap", syms, now.Add(-5*time.Second), now)

	stats := m.Stats()
	if stats.Queued != 1 {
		t.Fatalf("expected 1 queued, got %d", stats.Queued)
	}
	if stats.Pending != 1 {
		t.Fatalf("expected 1 pending, got %d", stats.Pending)
	}
	if stats.Coalesced != 1 {
		t.Fatalf("expected 1 coalesced, got %d", stats.Coalesced)
	}
	if stats.Failed != 1 {
		t.Fatalf("expected 1 failed, got %d", stats.Failed)
	}
}

// TestManagerPromotesPendingDeterministically verifies that promoted jobs
// move from pending back to the queue.
func TestManagerPromotesPendingDeterministically(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	m := NewManager(nil, 1, nil)
	m.queue = NewCoalescingQueue(1, 8)
	m.ctx = ctx
	m.cancel = cancel

	now := time.Now()
	m.EnqueueBatch("binance", "swap", []string{"BTC/USDT", "ETH/USDT", "SOL/USDT"}, now.Add(-5*time.Second), now)

	if got := m.queue.Len(); got != 1 {
		t.Fatalf("expected queue len 1, got %d", got)
	}
	if got := m.queue.PendingLen(); got != 2 {
		t.Fatalf("expected pending 2, got %d", got)
	}

	// Free one slot by consuming from the channel
	<-m.queue.Read()
	m.queue.Promote(1)

	if got := m.queue.Len(); got != 1 {
		t.Fatalf("expected queue len 1 after promotion, got %d", got)
	}
	if got := m.queue.PendingLen(); got != 1 {
		t.Fatalf("expected pending 1 after promotion, got %d", got)
	}

	stats := m.Stats()
	if stats.Retried == 0 {
		t.Fatalf("expected retried > 0 after promotion, got %d", stats.Retried)
	}
}

// TestManagerDelayCalculation verifies delay clamping logic.
func TestManagerDelayCalculation(t *testing.T) {
	m := NewManager(nil, 1, nil)

	now := time.Now()

	tests := []struct {
		name          string
		gapDuration   time.Duration
		expectedDelay time.Duration
	}{
		{"short gap clamps to min", 1 * time.Second, DefaultMinDelay},
		{"medium gap uses 80%", 3 * time.Second, 2400 * time.Millisecond},
		{"long gap clamps to max", 60 * time.Second, DefaultMaxDelay},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			disconnectTime := now.Add(-tt.gapDuration)
			m.EnqueueBatch("binance", "swap", []string{"BTC/USDT"}, disconnectTime, now)

			job := <-m.queue.Read()
			if job.Delay != tt.expectedDelay {
				t.Errorf("expected delay %v, got %v", tt.expectedDelay, job.Delay)
			}
		})
	}
}

// TestManagerStatsAccuracy verifies zero values on fresh manager.
func TestManagerStatsAccuracy(t *testing.T) {
	m := NewManager(nil, 2, nil)

	stats := m.Stats()
	if stats.Queued != 0 || stats.Pending != 0 || stats.Backlog != 0 ||
		stats.Processed != 0 || stats.Dropped != 0 || stats.Errors != 0 ||
		stats.Enqueued != 0 || stats.Coalesced != 0 || stats.Retried != 0 || stats.Failed != 0 {
		t.Errorf("expected all zeroes initially, got %+v", stats)
	}
	if stats.Workers != 2 {
		t.Errorf("expected 2 workers, got %d", stats.Workers)
	}
}

// TestManagerConcurrentEnqueue verifies no data races under concurrent load.
func TestManagerConcurrentEnqueue(t *testing.T) {
	m := NewManager(nil, 3, nil)
	ctx, cancel := context.WithCancel(context.Background())
	m.ctx = ctx
	m.cancel = cancel

	now := time.Now()
	syms := []string{"BTC/USDT", "ETH/USDT", "SOL/USDT", "DOGE/USDT", "XRP/USDT"}

	done := make(chan struct{})
	for i := 0; i < 10; i++ {
		go func(exchange string) {
			m.EnqueueBatch(exchange, "swap", syms, now.Add(-5*time.Second), now)
		}("exchange-" + string(rune('a'+i)))
	}

	// Allow goroutines to finish
	time.Sleep(100 * time.Millisecond)
	close(done)

	stats := m.Stats()
	// No panics and no data races is the main assertion
	t.Logf("Concurrent test: enqueued=%d coalesced=%d retried=%d failed=%d processed=%d dropped=%d errors=%d queued=%d pending=%d",
		stats.Enqueued, stats.Coalesced, stats.Retried, stats.Failed,
		stats.Processed, stats.Dropped, stats.Errors, stats.Queued, stats.Pending)
}
