package recovery

import (
	"context"
	"log/slog"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	logger "github.com/marxms/go-whale/internal/platform/logging"
)

// retryTickInterval is how often processLoop drains due jobs.
const retryTickInterval = 5 * time.Second

// MemoryRetryScheduler implements RetryScheduler with in-memory exponential backoff.
// It is NOT persistent across restarts — acceptable for gap recovery because
// persistent gaps are re-discovered on startup by the startup backfill scanner.
type MemoryRetryScheduler struct {
	mu        sync.Mutex
	queue     []BackfillRetryJob
	pending   atomic.Bool            // whether processLoop is running
	reenqueue func(BackfillRetryJob) // hands due jobs back to the worker pipeline (N1 fix)

	ctx    context.Context
	cancel context.CancelFunc
	log    *slog.Logger
	// metrics is the observability port (set by Manager.SetMetrics). Zero value is a no-op.
	metrics Metrics
	// terminalSeen remembers the last terminal attempt per retry identity so a bulk job that
	// reports the same attempt for several timeframes counts and logs the terminal transition
	// once. A normal schedule for an identity clears its marker for a future episode.
	terminalSeen map[string]int
}

const retryTerminalSeenCap = 8192

// SetMetrics injects the observability port into the scheduler so terminal transitions are
// counted even when the expiry happens inside Schedule.
func (r *MemoryRetryScheduler) SetMetrics(m Metrics) {
	r.mu.Lock()
	r.metrics = m
	r.mu.Unlock()
}

// SetReenqueue wires the callback used to push a due retry job back into the
// worker pipeline. Set by the Manager; without it, due jobs would be dropped.
func (r *MemoryRetryScheduler) SetReenqueue(fn func(BackfillRetryJob)) {
	r.mu.Lock()
	r.reenqueue = fn
	r.mu.Unlock()
}

// NewMemoryRetryScheduler creates a new in-memory retry scheduler.
func NewMemoryRetryScheduler(logs ...*slog.Logger) *MemoryRetryScheduler {
	return &MemoryRetryScheduler{log: logger.OrDiscard(logs...)}
}

// Start records the context used to stop the processing loop. Guarded by r.mu
// because processLoop (a separate goroutine) reads it.
func (r *MemoryRetryScheduler) Start(ctx context.Context) {
	runCtx, cancel := context.WithCancel(ctx)
	r.mu.Lock()
	oldCancel := r.cancel
	r.ctx = runCtx
	r.cancel = cancel
	// A job scheduled before Start would otherwise sit in the queue until the
	// next Schedule; kick the loop now that a tracked context exists.
	kick := len(r.queue) > 0 && r.pending.CompareAndSwap(false, true)
	r.mu.Unlock()
	if oldCancel != nil {
		oldCancel()
	}
	if kick {
		go r.processLoop()
	}
}

// Stop halts the retry loop (idempotent). The loop reads the context stored by
// Start, so canceling it is what makes Stop a real stop rather than a no-op.
func (r *MemoryRetryScheduler) Stop() {
	r.mu.Lock()
	cancel := r.cancel
	r.cancel = nil
	r.ctx = nil
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// retryIdentity is the repair identity shared by the scheduler (dedupe) and the drain
// (coalescing): scope|symbol for a bulk job, plus timeframe|bucket for a targeted repair. One
// identity, one pending entry.
func retryIdentity(job BackfillRetryJob) string {
	key := job.ExchangeID + ":" + job.MarketType + "|" + job.Symbol
	if job.TargetedBucket > 0 && job.TargetedTimeframe != "" {
		key += "|" + job.TargetedTimeframe + "|" + strconv.FormatInt(job.TargetedBucket, 10)
	}
	return key
}

// Schedule adds a failed job to the retry queue with exponential backoff.
//
// AT MOST ONE PENDING ENTRY PER REPAIR IDENTITY. Several paths report the same failure (per-
// timeframe retries, the confirmation read, the bounded window), and every call used to append
// AND log: production emitted 34.352 "retry scheduled" lines for 3.221 jobs, the same
// job/attempt appearing 252 times in one millisecond. The identity is exactly the one the drain
// coalesces by, so the queue can never hold two entries the drain would have to merge.
//
// A duplicate collapses into the existing entry: the higher Attempt wins, the earliest
// NextRetryAt is kept, and no second log line is emitted. A higher attempt is a state change and
// logs exactly once. The identity is freed by the drain (the entry leaves the queue), so a later
// genuine failure schedules again.
func (r *MemoryRetryScheduler) Schedule(job BackfillRetryJob) {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := retryIdentity(job)
	job.Attempt++
	if job.Attempt > RetryMaxAttempts {
		if r.terminalSeen == nil {
			r.terminalSeen = make(map[string]int)
		}
		if r.terminalSeen[key] == job.Attempt {
			return
		}
		if len(r.terminalSeen) >= retryTerminalSeenCap {
			clear(r.terminalSeen)
		}
		r.terminalSeen[key] = job.Attempt
		reason := "max_attempts"
		r.metrics.incTerminal(reason)
		logger.OrDiscard(r.log).Error("gap recovery job exceeded max retry attempts; gap may remain open",
			"exchange", job.ExchangeID,
			"market_type", job.MarketType,
			"symbol", job.Symbol,
			"timeframe", retryLogTimeframe(job),
			"bucket", job.TargetedBucket,
			"max_attempts", RetryMaxAttempts,
			"reason", reason)
		return
	}
	delete(r.terminalSeen, key)
	job.LastAttemptAt = time.Now()

	delay := time.Duration(float64(RetryInitialDelay) * math.Pow(RetryBackoffFactor, float64(job.Attempt-1)))
	if delay > RetryMaxDelay {
		delay = RetryMaxDelay
	}
	job.NextRetryAt = time.Now().Add(delay)

	if index := r.queueIndexLocked(key); index >= 0 {
		existing := r.queue[index]
		window := existing.window.merge(job.window)
		if job.Attempt > existing.Attempt {
			// A higher attempt supersedes the entry and is the ONE log line for this progression.
			// Keep the earliest deadline so a retry that is already due is not delayed.
			if existing.NextRetryAt.Before(job.NextRetryAt) {
				job.NextRetryAt = existing.NextRetryAt
			}
			job.window = window
			r.queue[index] = job
			r.logScheduled(job)
		} else {
			// Same or lower attempt: fold in the earliest deadline and the window silently.
			if job.NextRetryAt.Before(existing.NextRetryAt) {
				existing.NextRetryAt = job.NextRetryAt
			}
			existing.window = window
			// Keep the newest failure evidence without emitting another log line.
			if !job.LastAttemptAt.IsZero() {
				existing.LastAttemptAt = job.LastAttemptAt
			}
			if job.LastFailureCause != "" {
				existing.LastFailureCause = job.LastFailureCause
			}
			r.queue[index] = existing
		}
	} else {
		r.queue = append(r.queue, job)
		r.logScheduled(job)
	}

	if r.pending.CompareAndSwap(false, true) {
		go r.processLoop()
	}
}

// queueIndexLocked returns the index of the pending entry with this repair identity, or -1.
// Caller holds r.mu.
func (r *MemoryRetryScheduler) queueIndexLocked(key string) int {
	for i := range r.queue {
		if retryIdentity(r.queue[i]) == key {
			return i
		}
	}
	return -1
}

// retryLogTimeframe picks the most specific timeframe the job carries. Targeted jobs populate
// TargetedTimeframe (and scheduleRetry also fills Timeframe); bulk jobs carry Timeframe only.
func retryLogTimeframe(job BackfillRetryJob) string {
	if job.TargetedTimeframe != "" {
		return job.TargetedTimeframe
	}
	return job.Timeframe
}

// logScheduled emits the ONE accepted-schedule line for an identity.
func (r *MemoryRetryScheduler) logScheduled(job BackfillRetryJob) {
	logger.OrDiscard(r.log).Warn("gap recovery retry scheduled",
		"attempt", job.Attempt,
		"max_attempts", RetryMaxAttempts,
		"exchange", job.ExchangeID,
		"market_type", job.MarketType,
		"symbol", job.Symbol,
		"timeframe", retryLogTimeframe(job),
		"bucket", job.TargetedBucket,
		"retry_in", time.Until(job.NextRetryAt))
}

// processLoop drains due jobs every tick and re-enqueues them via the wired
// callback, exiting when the queue empties (a later Schedule restarts it).
func (r *MemoryRetryScheduler) processLoop() {
	r.mu.Lock()
	ctx := r.ctx
	if ctx == nil {
		// Not started yet: never run untracked by the caller's context. Start or
		// the next Schedule restarts the loop.
		r.pending.Store(false)
		r.mu.Unlock()
		return
	}
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.pending.Store(false)
		r.mu.Unlock()
	}()

	ticker := time.NewTicker(retryTickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.processReadyOnce(time.Now())
			r.mu.Lock()
			empty := len(r.queue) == 0
			r.mu.Unlock()
			if empty {
				return
			}
		}
	}
}

// PendingTargetedRetries is a read-only snapshot of the targeted repairs still waiting in the
// retry queue. It exists for the recovery projection: a failed targeted repair is still owed,
// and its NextRetryAt is the nextAttemptAt the operator needs. The queue is not modified.
func (r *MemoryRetryScheduler) PendingTargetedRetries() []BackfillRetryJob {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]BackfillRetryJob, 0, len(r.queue))
	for _, job := range r.queue {
		if job.TargetedBucket > 0 && job.TargetedTimeframe != "" {
			out = append(out, job)
		}
	}
	return out
}

// processReadyOnce drains every job whose NextRetryAt has elapsed and hands it
// back to the worker pipeline via the re-enqueue callback (the N1 fix; was
// log-and-drop). Due jobs are coalesced by symbol so a symbol with several
// deferred timeframes re-enters the whole-symbol pipeline once per cycle (keeping
// the highest attempt), avoiding N×timeframe amplification.
func (r *MemoryRetryScheduler) processReadyOnce(now time.Time) {
	r.mu.Lock()
	reenqueue := r.reenqueue
	var remaining []BackfillRetryJob
	dedup := make(map[string]BackfillRetryJob)
	var order []string
	for _, job := range r.queue {
		if !now.After(job.NextRetryAt) {
			remaining = append(remaining, job)
			continue
		}
		key := retryIdentity(job)
		if existing, ok := dedup[key]; ok {
			window := existing.window.merge(job.window)
			if job.Attempt > existing.Attempt {
				existing = job
			}
			existing.window = window
			dedup[key] = existing
		} else {
			dedup[key] = job
			order = append(order, key)
		}
	}
	r.queue = remaining
	r.mu.Unlock()

	for _, key := range order {
		job := dedup[key]
		if time.Since(job.NextRetryAt) > RetryAlertThreshold {
			logger.OrDiscard(r.log).Error("gap recovery job stuck unresolved",
				"exchange", job.ExchangeID,
				"market_type", job.MarketType,
				"symbol", job.Symbol,
				"timeframe", retryLogTimeframe(job),
				"bucket", job.TargetedBucket,
				"threshold", RetryAlertThreshold)
		}
		if reenqueue != nil {
			reenqueue(job)
		} else {
			logger.OrDiscard(r.log).Warn("gap recovery retry job ready but no re-enqueue is wired",
				"exchange", job.ExchangeID,
				"market_type", job.MarketType,
				"symbol", job.Symbol,
				"timeframe", job.Timeframe)
		}
	}
}
