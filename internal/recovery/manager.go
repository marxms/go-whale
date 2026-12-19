// Package recovery fills historical candle gaps and seeds new symbols, isolated from the
// streaming internals.
package recovery

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/marxms/go-whale/internal/candle"
	"github.com/marxms/go-whale/internal/market"
	logger "github.com/marxms/go-whale/internal/platform/logging"
)

// Gap-recovery defaults: workers, queue bounds, fetch timeout and retry policy.
const (
	DefaultWorkers      = 10
	DefaultQueueSize    = 8224
	DefaultPendingLimit = 8224
	// DefaultPriorityWorkers is the share of the pool dedicated to the priority lane. The
	// lane carries the bounded window batches (large holes) and the targeted settles; the
	// bulk lane carries the reconnect sweeps, whose per-job delay sleeps INSIDE the worker.
	// Sharing one pool let a sweep flood park every worker in that sleep while the large-hole
	// batches sat queued with failed=0 (measured: XOM/USDBRL, 20+ minutes).
	DefaultPriorityWorkers = 3
	DefaultFetchTimeout    = 30 * time.Second
	// DefaultWriteTimeout bounds the COLD admission of a backfill, separate from the fetch.
	// A repair window of seven days of 5m is ~2000 buckets; at the pipeline's drain rate
	// that does not fit the 30s fetch budget, and sharing one deadline made every deep
	// repair abort after admitting the first candles. The write gets its own, longer budget;
	// the pipeline still fails fast on its own no-progress guard when the store is dead.
	DefaultWriteTimeout = 15 * time.Minute
	DefaultMinDelay     = 2 * time.Second
	// DefaultMaxDelay is the ceiling of the per-job start delay. It used to be 30s, which
	// serialized a boot sweep of ~450 jobs into ~22 minutes of workers SLEEPING (measured:
	// all 10 workers parked in process's delay select), holding the few large-hole batches
	// behind them. The REST budget is what actually paces the venue; the delay only needs to
	// avoid a same-instant burst.
	// TargetedSettleDelay is the wait before fetching a bucket that has just closed, so the
	// exchange's kline has settled before we adopt it as authoritative.
	TargetedSettleDelay = 15 * time.Second
	// targetedSettleSpread bounds deterministic jitter added to a JUST-CLOSED targeted read.
	// A boot bucket close enqueues one settle per fleet symbol at the same instant; without
	// spread all wake together and exhaust the REST budget and downstream write/compute paths.
	targetedSettleSpread = 2 * time.Minute
	// targetedCloseClockTolerance treats a bucket whose close is within this skew of local now
	// as just closed, so a host clock slightly behind the venue still spreads the fleet settle.
	targetedCloseClockTolerance = 5 * time.Second
	DefaultMaxDelay             = 5 * time.Second
	DefaultDelayFraction        = 0.8
	DefaultPromoteBatch         = 128
	RetryInitialDelay           = 5 * time.Second
	RetryMaxDelay               = 5 * time.Minute
	RetryBackoffFactor          = 2.0
	RetryMaxAttempts            = 12
	RetryAlertThreshold         = 10 * time.Minute

	// budgetDeferralDelay is how long a job waits when the aggregate REST budget is exhausted.
	// It is BACKPRESSURE, not a retry: no fetch was made, so the attempt must not move toward
	// RetryMaxAttempts while the boot sweep drains the budget.
	budgetDeferralDelay = RetryInitialDelay
	// budgetWarnWindow is the per-identity interval for the deferral WARN; repeats go to Debug.
	// The metric still counts every deferral.
	budgetWarnWindow = time.Minute
	// validationWarnWindow is the per-symbol/flow interval for the targeted-validation WARN;
	// repeats go to Debug while the counter and projection still record every failure.
	validationWarnWindow = time.Minute
	// budgetWarnCap bounds the rate-limit state. At the cap, expired entries are pruned; if none
	// expired the map is cleared (an extra WARN is harmless, an unbounded map is not).
	budgetWarnCap = 4096
)

// reconnectGapMaterialityFraction gates per-timeframe recovery: the gap must span at least
// this fraction of a bucket. A 33s reconnect gap is immaterial to a 1d/1w candle and would turn
// into a retry storm on every fleet reconnect.
const reconnectGapMaterialityFraction = 0.10

// Manager orchestrates gap recovery using extracted subsystems.
type Manager struct {
	queue           *CoalescingQueue
	clientPool      ClientPool
	cb              CircuitBreaker
	retry           RetryScheduler
	writer          StorageWriter
	validator       Validator
	candlesVal      CandlesValidator
	filler          GapFiller
	exchangeFillers map[string]GapFiller // per-exchange strategy
	targetedMu      sync.Mutex
	targetedSeen    map[string]int64 // key -> last bucket enqueued, one per symbol/timeframe
	confirmedSeen   map[string]struct{}
	closedReadSeen  map[string]struct{}
	reproofSeen     map[string]struct{}
	provider        LatestTimestampProvider

	// emptyMu guards the spans the venue CONFIRMED it has no data for. A gap that the
	// exchange answers with zero candles (a weekend on a tokenized stock, a halt) is not a
	// hole to retry forever: without this mark the completeness scan re-enqueues it every
	// cycle and the repair burns REST weight on data that does not exist.
	emptyMu      sync.Mutex
	emptyBuckets map[string]emptyMark // key -> observations

	// delayed holds jobs whose START is scheduled in the future. Sleeping inside the worker
	// for a settle delay parked the whole pool: ~500 just-closed buckets per scan × 15s
	// occupied every worker and the large-hole batches sat queued behind them. The delay is
	// queue-level now; a worker never sleeps on it.
	delayedMu sync.Mutex
	delayed   []delayedJob

	// budgetWarnMu guards the per-identity deferral WARN rate limiter. A saturated boot sweep can
	// defer the same identity many times per second; the metric counts them all, the log must not.
	budgetWarnMu   sync.Mutex
	budgetWarnedAt map[string]time.Time

	// validationWarnMu guards the per-symbol/flow rate limiter for targeted-validation WARNs.
	// Every failure still increments the counter and updates projection state; repeat WARNs for
	// the same flow within the window go to Debug.
	validationWarnMu   sync.Mutex
	validationWarnedAt map[string]time.Time

	// reproofSettleDelay spaces the two INLINE operator-proof reads. Defaults to
	// inlineReproofSettleDelay; tests shorten it.
	reproofSettleDelay time.Duration

	// readbackBackoff schedules bounded re-reads of the just-repaired target: the hot writer
	// is asynchronous, so an immediate readback can see the stale row.
	readbackBackoff []time.Duration

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	enqueued   atomic.Uint64
	processed  atomic.Uint64
	dropped    atomic.Uint64
	errors     atomic.Uint64
	backlogHW  atomic.Uint64
	reproofSeq atomic.Uint64

	log *slog.Logger

	maxWorkers      int
	priorityWorkers int
	tfReg           *candle.TimeframeRegistry

	// No-progress breaker and aggregate REST budget; both are always active.
	breaker *noProgressBreaker
	budget  *restBudget

	// metrics is the injected observability port. Zero value = safe no-op.
	metrics Metrics
}

// SetMetrics injects the observability port. The composition root calls it before Start.
func (m *Manager) SetMetrics(metrics Metrics) {
	m.metrics = metrics
	if scheduler, ok := m.retry.(interface{ SetMetrics(Metrics) }); ok {
		scheduler.SetMetrics(metrics)
	}
}

// NewManager creates a Manager with all subsystems wired.
func NewManager(store StorageWriter, maxWorkers int, tfReg *candle.TimeframeRegistry, logs ...*slog.Logger) *Manager {
	if maxWorkers <= 0 {
		maxWorkers = DefaultWorkers
	}
	log := logger.OrDiscard(logs...)
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		queue:              NewCoalescingQueue(DefaultQueueSize, DefaultPendingLimit),
		clientPool:         NewLazyClientPool(nil, log),
		cb:                 NewSimpleCircuitBreaker(log),
		retry:              NewMemoryRetryScheduler(log),
		writer:             store,
		validator:          NewRedisValidator(store, log),
		candlesVal:         DefaultCandlesValidator{},
		filler:             NewNoOpFiller(log), // safe fallback until SetFiller/SetFillerForExchange
		exchangeFillers:    make(map[string]GapFiller),
		targetedSeen:       make(map[string]int64),
		ctx:                ctx,
		cancel:             cancel,
		maxWorkers:         maxWorkers,
		priorityWorkers:    defaultPriorityWorkers(maxWorkers),
		tfReg:              tfReg,
		breaker:            newNoProgressBreaker(DefaultNoProgressK, DefaultNoProgressBackoff, DefaultFreshnessGraceMs),
		budget:             newRESTBudget(DefaultRESTBudgetPerSec, DefaultRESTBudgetBurst),
		reproofSettleDelay: inlineReproofSettleDelay,
		readbackBackoff:    defaultReadbackBackoff(),
		log:                log,
	}
	// Wire the retry scheduler back into the worker pipeline so deferred jobs are retried
	// rather than logged and dropped.
	m.retry.SetReenqueue(m.reenqueueRetryJob)
	return m
}

// defaultReadbackBackoff sums to ~2s, covering the async hot-writer flush window.
func defaultReadbackBackoff() []time.Duration {
	return []time.Duration{
		0, 50 * time.Millisecond, 150 * time.Millisecond, 300 * time.Millisecond, 500 * time.Millisecond, 1000 * time.Millisecond,
	}
}

// readTargetedCandle reads the repaired bucket, re-reading with bounded backoff when poll is
// enabled until the incoming values appear or the schedule/context ends. A query error stops early.
func (m *Manager) readTargetedCandle(ctx context.Context, exchange, marketType, symbol, timeframe string, target int64, incoming candle.Candle, authoritative, poll bool) ([]candle.Candle, bool, error) {
	schedule := m.readbackBackoff
	if !poll || len(schedule) == 0 {
		schedule = []time.Duration{0}
	}
	var stored []candle.Candle
	for _, delay := range schedule {
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return stored, false, ctx.Err()
			case <-timer.C:
			}
		}
		if err := ctx.Err(); err != nil {
			return stored, false, err
		}
		var err error
		stored, err = m.writer.GetCandlesByScoreRange(ctx, exchange, marketType, symbol, timeframe, target, target)
		if err != nil {
			return stored, false, err
		}
		if targetedReadbackMatches(stored, incoming, authoritative) {
			return stored, true, nil
		}
	}
	return stored, false, nil
}

func targetedReadbackMatches(stored []candle.Candle, incoming candle.Candle, authoritative bool) bool {
	for _, c := range stored {
		if sameTargetedValues(c, incoming, authoritative) {
			return true
		}
	}
	return false
}

// reenqueueRetryJob converts a due retry entry back into a RecoveryJob, preserving the attempt
// count so RetryMaxAttempts is honored. The whole-symbol job re-reconciles all timeframes.
func (m *Manager) reenqueueRetryJob(rj BackfillRetryJob) {
	job := RecoveryJob{
		ExchangeID:       rj.ExchangeID,
		MarketType:       rj.MarketType,
		Symbol:           rj.Symbol,
		DisconnectTime:   time.Now(),
		ReconnectTime:    time.Now(),
		RetryAttempt:     rj.Attempt,
		window:           rj.window,
		Priority:         rj.Priority,
		LastFailureCause: rj.LastFailureCause,
		LastAttemptAt:    rj.LastAttemptAt,
	}
	if job.window.startMs > 0 {
		job.DisconnectTime = time.UnixMilli(job.window.startMs)
		job.ReconnectTime = job.DisconnectTime.Add(job.window.gapDuration)
	}
	job.BoundedWindow = rj.BoundedWindow
	// A targeted repair stays targeted across the retry: the generic rebuild sets both times
	// to now, making the materiality gate skip every timeframe and the attempts no-ops.
	if rj.TargetedBucket > 0 && rj.TargetedTimeframe != "" {
		job.TargetedTimeframe = rj.TargetedTimeframe
		job.TargetedBucket = rj.TargetedBucket
		at := time.UnixMilli(rj.TargetedBucket)
		job.DisconnectTime, job.ReconnectTime = at, at
		if m.queue.EnqueuePriority(job) == enqueueResultQueued {
			m.enqueued.Add(1)
		} else {
			m.dropped.Add(1)
		}
		return
	}
	switch m.queue.Enqueue(job) {
	case enqueueResultQueued:
		m.enqueued.Add(1)
	case enqueueResultCoalesced:
		// folded into an existing pending entry for this symbol — fine
	default:
		m.dropped.Add(1)
	}
	m.queue.Promote(DefaultPromoteBatch)
}

// SetTimestampProvider configures the optional provider per-symbol gap calculation.
func (m *Manager) SetTimestampProvider(p LatestTimestampProvider) { m.provider = p }

// SetFiller configures the gap filling strategy (Basic / Extended / Fallback).
func (m *Manager) SetFiller(f GapFiller) { m.filler = f }

// SetClientPool replaces the lazy client pool. The composition root uses it to
// inject the outbound adapter factory; recovery itself never imports one.
func (m *Manager) SetClientPool(pool ClientPool) { m.clientPool = pool }

// SetFillerForExchange registers a per-exchange gap filling strategy.
// When a job's ExchangeID matches, that filler is used; otherwise the default SetFiller is used.
func (m *Manager) SetFillerForExchange(exchangeID string, f GapFiller) {
	if m.exchangeFillers == nil {
		m.exchangeFillers = make(map[string]GapFiller)
	}
	m.exchangeFillers[exchangeID] = f
}

// Start launches the worker pool. ctx is the process lifetime context; Stop cancels the
// derived run context, so both the caller's cancellation and Stop terminate the workers.
func (m *Manager) Start(ctx context.Context) {
	runCtx, cancel := context.WithCancel(ctx)
	oldCancel := m.cancel
	m.ctx, m.cancel = runCtx, cancel
	oldCancel()

	for i := 0; i < m.maxWorkers; i++ {
		m.wg.Add(1)
		// The first priorityWorkers serve the priority lane EXCLUSIVELY: a bounded batch
		// must run even while every bulk worker sleeps on a reconnect sweep's delay.
		go m.worker(runCtx, i, i < m.priorityWorkers)
	}
	m.retry.Start(runCtx)
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		m.delayedLoop(runCtx)
	}()
	logger.OrDiscard(m.log).Info("gap recovery manager started",
		"workers", m.maxWorkers, "priority_workers", m.priorityWorkers)
}

// Stop cancels workers and closes shared resources.
func (m *Manager) Stop() {
	m.cancel()
	m.wg.Wait()
	m.retry.Stop()
	m.clientPool.CloseAll()
	logger.OrDiscard(m.log).Info("gap recovery manager stopped")
}

// Stats returns current statistics.
func (m *Manager) Stats() GapRecoveryStats {
	queued := m.queue.Len()
	pending := m.queue.PendingLen()
	return GapRecoveryStats{
		Queued:               queued,
		Pending:              pending,
		Backlog:              queued + pending,
		BacklogHighWatermark: saturatingInt(m.backlogHW.Load()),
		Enqueued:             m.enqueued.Load(),
		Coalesced:            m.queue.coalesced.Load(),
		Retried:              m.queue.retried.Load(),
		Failed:               m.queue.failed.Load(),
		Processed:            m.processed.Load(),
		Dropped:              m.dropped.Load(),
		Errors:               m.errors.Load(),
		Workers:              m.maxWorkers,
	}
}

// targetedSettleJitter returns a deterministic offset in [0, targetedSettleSpread) keyed by
// the bucket identity, spreading a fleet-wide close without dropping any repair.
func targetedSettleJitter(exchangeID, marketType, symbol, timeframe string, bucketOpenTime int64) time.Duration {
	key := exchangeID + "|" + marketType + "|" + market.NormalizeSymbol(symbol) + "|" + timeframe + "|" + strconv.FormatInt(bucketOpenTime, 10)
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	return time.Duration(h.Sum64() % uint64(targetedSettleSpread))
}

func targetedSeenKey(exchangeID, marketType, symbol, timeframe string) string {
	return exchangeID + ":" + marketType + "|" + market.NormalizeSymbol(symbol) + "|" + timeframe
}

func closedReadKey(exchangeID, marketType, symbol, timeframe string, bucketOpenTime int64) string {
	return targetedSeenKey(exchangeID, marketType, symbol, timeframe) + "|" + strconv.FormatInt(bucketOpenTime, 10)
}

// claimClosedReadLocked claims the shared closed-read phase and records the targeted-seen
// bucket. Caller holds targetedMu.
func (m *Manager) claimClosedReadLocked(exchangeID, marketType, symbol, timeframe string, bucketOpenTime int64) bool {
	readKey := closedReadKey(exchangeID, marketType, symbol, timeframe, bucketOpenTime)
	if m.closedReadSeen == nil {
		m.closedReadSeen = make(map[string]struct{})
	}
	if _, ok := m.closedReadSeen[readKey]; ok {
		return false
	}
	if len(m.closedReadSeen) >= 8192 {
		clear(m.closedReadSeen)
	}
	m.closedReadSeen[readKey] = struct{}{}
	m.recordTargetedSeenLocked(exchangeID, marketType, symbol, timeframe, bucketOpenTime)
	return true
}

// recordTargetedSeenLocked remembers the last bucket enqueued for a symbol/timeframe.
// Caller holds targetedMu.
func (m *Manager) recordTargetedSeenLocked(exchangeID, marketType, symbol, timeframe string, bucketOpenTime int64) {
	if m.targetedSeen == nil {
		m.targetedSeen = make(map[string]int64)
	}
	if len(m.targetedSeen) >= 8192 {
		clear(m.targetedSeen)
	}
	m.targetedSeen[targetedSeenKey(exchangeID, marketType, symbol, timeframe)] = bucketOpenTime
}

// EnqueueTargetedBucket asks for one closed bucket to be re-read from the exchange. A targeted
// repair names a bucket and bypasses the reconnect materiality gate; conflating it with a bulk
// job made the boot-bucket settle fetch something else and still report success.
func (m *Manager) EnqueueTargetedBucket(exchangeID, marketType, symbol, timeframe string, bucketOpenTime int64) {
	m.enqueueTargetedBucket(exchangeID, marketType, symbol, timeframe, bucketOpenTime, false)
}

// EnqueueBootBucketSettle asks for the post-close read of the bucket that was open when the
// process started, sharing the closed-read phase with EnqueueClosedBucketRepair.
func (m *Manager) EnqueueBootBucketSettle(exchangeID, marketType, symbol, timeframe string, bucketOpenTime int64) {
	m.enqueueTargetedBucket(exchangeID, marketType, symbol, timeframe, bucketOpenTime, true)
}

func (m *Manager) enqueueTargetedBucket(exchangeID, marketType, symbol, timeframe string, bucketOpenTime int64, authoritativeClosed bool) {
	if bucketOpenTime <= 0 {
		return
	}
	at := time.UnixMilli(bucketOpenTime)
	tfMs, hasTF := candle.ParseTimeframeMs(timeframe)
	closed := false
	var closedAt time.Time
	if hasTF && tfMs > 0 {
		closedAt = at.Add(time.Duration(tfMs) * time.Millisecond)
		closed = !time.Now().Add(targetedCloseClockTolerance).Before(closedAt)
	}
	if authoritativeClosed {
		closed = true
	}
	// One settle per symbol, timeframe and bucket: repeating the same bucket only burns REST
	// weight. Closed buckets share the authoritative-read phase with EnqueueClosedBucketRepair.
	m.targetedMu.Lock()
	claimed := false
	if closed {
		claimed = m.claimClosedReadLocked(exchangeID, marketType, symbol, timeframe, bucketOpenTime)
	} else {
		seenKey := targetedSeenKey(exchangeID, marketType, symbol, timeframe)
		if last, ok := m.targetedSeen[seenKey]; !ok || last != bucketOpenTime {
			m.recordTargetedSeenLocked(exchangeID, marketType, symbol, timeframe, bucketOpenTime)
			claimed = true
		}
	}
	m.targetedMu.Unlock()
	if !claimed {
		m.dropped.Add(1)
		return
	}
	// A bucket that closed long ago is already settled; the settle grace exists for the one
	// that JUST closed. Applying it to every historical repair turned 1300 exact buckets into
	// 30+ minutes of worker sleep. The age is measured from the CLOSE, not the open.
	delay := TargetedSettleDelay
	if hasTF && tfMs > 0 {
		// "Just closed" means the close is at most one bucket old: the newest closed bucket is
		// always within the current interval of its close, whatever the wall-clock phase.
		if time.Since(closedAt) > time.Duration(tfMs)*time.Millisecond+2*TargetedSettleDelay {
			delay = 0
		} else if closed {
			delay += targetedSettleJitter(exchangeID, marketType, symbol, timeframe, bucketOpenTime)
		}
	}
	job := RecoveryJob{
		ExchangeID:     exchangeID,
		MarketType:     marketType,
		Symbol:         symbol,
		DisconnectTime: at,
		ReconnectTime:  at,
		// Not DefaultMinDelay: a just-closed kline settles for up to ~5s, and fetching earlier
		// installed a value shorter than the live reconstruction. Must stay at or above
		// candle.KlineSettleGraceMs, or the authority guard rejects every record.
		Delay:             delay,
		TargetedTimeframe: timeframe,
		TargetedBucket:    bucketOpenTime,
		Priority:          true,
	}
	res := m.queue.EnqueuePriority(job)
	if res == enqueueResultQueued {
		m.enqueued.Add(1)
	} else {
		m.dropped.Add(1)
	}
	// Enqueue and execution are logged separately: only that distinguishes "never asked for"
	// from "asked for and never ran". Debug because a boot produces ~500 of them.
	logger.OrDiscard(m.log).Debug("gap recovery targeted enqueue",
		"exchange", exchangeID,
		"market_type", marketType,
		"timeframe", timeframe,
		"bucket", bucketOpenTime,
		"result", res)
	m.queue.Promote(DefaultPromoteBatch)
	m.updateBacklogHW()
}

// EnqueueConfirmation asks for the SECOND, independent REST read of a bucket the first repair
// left marked incomplete.
//
// The rule it serves is candle.UnionSeedInto's: a mark clears only when a later settled record
// started its request after the first response arrived and measures the same bucket exactly. This
// is why the job always carries TargetedSettleDelay — an old bucket gets no reduced delay, because
// independence is measured from the first RESPONSE, not from the bucket close.
//
// ONE PER MARKED BUCKET PER EPISODE. A bucket closes once and is never reopened, so a process-
// lifetime key is the correct bound; the mark can only be raised once per bucket. The read is
// idempotent and uses the same REST budget and filler as every other targeted repair.
func (m *Manager) EnqueueConfirmation(exchangeID, marketType, symbol, timeframe string, bucketOpenTime int64) {
	if bucketOpenTime <= 0 {
		return
	}
	seenKey := exchangeID + ":" + marketType + "|" + market.NormalizeSymbol(symbol) + "|" + timeframe + "|" + strconv.FormatInt(bucketOpenTime, 10)
	m.targetedMu.Lock()
	if m.confirmedSeen == nil {
		m.confirmedSeen = make(map[string]struct{})
	}
	if _, ok := m.confirmedSeen[seenKey]; ok {
		m.targetedMu.Unlock()
		m.dropped.Add(1)
		return
	}
	if len(m.confirmedSeen) >= 8192 {
		clear(m.confirmedSeen)
	}
	m.confirmedSeen[seenKey] = struct{}{}
	m.targetedMu.Unlock()

	at := time.UnixMilli(bucketOpenTime)
	job := RecoveryJob{
		ExchangeID:        exchangeID,
		MarketType:        marketType,
		Symbol:            symbol,
		DisconnectTime:    at,
		ReconnectTime:     at,
		Delay:             TargetedSettleDelay,
		TargetedTimeframe: timeframe,
		TargetedBucket:    bucketOpenTime,
		Confirmation:      true,
		Priority:          true,
	}
	res := m.queue.EnqueuePriority(job)
	if res == enqueueResultQueued {
		m.enqueued.Add(1)
	} else {
		m.dropped.Add(1)
	}
	logger.OrDiscard(m.log).Debug("gap recovery confirmation read enqueued",
		"exchange", exchangeID,
		"market_type", marketType,
		"timeframe", timeframe,
		"bucket", bucketOpenTime,
		"result", res)
	m.queue.Promote(DefaultPromoteBatch)
	m.updateBacklogHW()
}

// EnqueueClosedBucketRepair asks for a targeted post-close read of a bucket that CLOSED carrying a
// mark.
//
// A bucket marked while it was OPEN normally gets a targeted repair then, but that read lands on
// an open bucket: the snapshot merge is non-authoritative and asks for no confirmation, so the
// mark survives. When the bucket closes it can finally be proven, and this request is what makes
// that happen — the first settled read keeps the mark and the existing closed-path confirmation
// schedules the second, which clears it and rebuilds the ancestors.
//
// THE PHASE KEY IS DISTINCT (`|postclose`). The open-bucket enqueue for the same bucket already
// owns its normal key, and reusing it would suppress exactly the request that is needed after the
// close. One per bucket per process: a bucket closes once. The read reuses the normal targeted
// path, so it shares the filler, the REST budget, the priority lane and the existing retry policy.
func (m *Manager) EnqueueClosedBucketRepair(exchangeID, marketType, symbol, timeframe string, bucketOpenTime int64) {
	if bucketOpenTime <= 0 {
		return
	}
	m.targetedMu.Lock()
	claimed := m.claimClosedReadLocked(exchangeID, marketType, symbol, timeframe, bucketOpenTime)
	m.targetedMu.Unlock()
	if !claimed {
		m.dropped.Add(1)
		return
	}

	at := time.UnixMilli(bucketOpenTime)
	job := RecoveryJob{
		ExchangeID:     exchangeID,
		MarketType:     marketType,
		Symbol:         symbol,
		DisconnectTime: at,
		ReconnectTime:  at,
		// The exchange kline needs the settle window before it is authoritative; the jitter
		// keeps a fleet-wide close from waking every read at once.
		Delay:             TargetedSettleDelay + targetedSettleJitter(exchangeID, marketType, symbol, timeframe, bucketOpenTime),
		TargetedTimeframe: timeframe,
		TargetedBucket:    bucketOpenTime,
		Priority:          true,
	}
	res := m.queue.EnqueuePriority(job)
	if res == enqueueResultQueued {
		m.enqueued.Add(1)
	} else {
		m.dropped.Add(1)
	}
	logger.OrDiscard(m.log).Debug("gap recovery post-close repair enqueued",
		"exchange", exchangeID,
		"market_type", marketType,
		"timeframe", timeframe,
		"bucket", bucketOpenTime,
		"result", res)
	m.queue.Promote(DefaultPromoteBatch)
	m.updateBacklogHW()
}

// RequestReproof enqueues exactly one operator-requested targeted repair for a bucket the engine
// still retains, bypassing the normal targeted/confirmation dedupe for THIS request.
//
// Re-proving a stuck bucket is an explicit operator action: the open-bucket key (targetedSeen) and
// the confirmation key (confirmedSeen) may both already name this bucket, and the whole point is
// that those attempts did not settle it. The request therefore gets its own operator-phase key
// (per request), so it is never silently swallowed by an earlier attempt; a second explicit
// action is a new phase and enqueues again. It ALSO frees the normal confirmation phase for the
// bucket: an earlier failed/diverged confirmation would otherwise drop the re-proof's first-read
// confirmation and the mark would never reach the second read. The job itself is an ordinary
// targeted repair: the settle delay, filler, budget and confirmation path are the existing ones,
// and a genuine failure uses the normal retry policy. No loop, no new state outside the bounded
// phase maps.
func (m *Manager) RequestReproof(exchange, marketType, symbol, timeframe string, bucket int64, reason string) (bool, error) {
	if err := validateReproofTarget(exchange, marketType, symbol, timeframe, bucket); err != nil {
		return false, err
	}

	internalSymbol := market.NormalizeSymbol(symbol)
	// Per-request operator phase: the sequence makes the key unique, so an earlier normal enqueue
	// (or an earlier operator request) cannot suppress THIS one. The map is bounded like the other
	// phase maps; the sequence is process-local and monotonic.
	seenKey := exchange + ":" + marketType + "|" + internalSymbol + "|" + timeframe + "|" +
		strconv.FormatInt(bucket, 10) + "|reproof|" + strconv.FormatUint(m.reproofSeq.Add(1), 10)
	m.targetedMu.Lock()
	if m.reproofSeen == nil {
		m.reproofSeen = make(map[string]struct{})
	}
	if len(m.reproofSeen) >= 8192 {
		clear(m.reproofSeen)
	}
	m.reproofSeen[seenKey] = struct{}{}
	// FREE THE NORMAL CONFIRMATION PHASE FOR THIS BUCKET. An earlier attempt (the boot's) may
	// already have requested the confirmation for this bucket and failed or diverged. Its
	// confirmedSeen key would make the re-proof's FIRST-read confirmation a silent no-op, so the
	// mark would never reach the second independent read. The operator request is the only thing
	// that frees it; if the freed confirmation diverges again, the next request frees it again.
	delete(m.confirmedSeen, exchange+":"+marketType+"|"+internalSymbol+"|"+timeframe+"|"+strconv.FormatInt(bucket, 10))
	m.targetedMu.Unlock()

	at := time.UnixMilli(bucket)
	job := RecoveryJob{
		ExchangeID:        exchange,
		MarketType:        marketType,
		Symbol:            internalSymbol,
		DisconnectTime:    at,
		ReconnectTime:     at,
		Delay:             TargetedSettleDelay,
		TargetedTimeframe: timeframe,
		TargetedBucket:    bucket,
		Priority:          true,
	}
	res := m.queue.EnqueuePriority(job)
	enqueued := res == enqueueResultQueued
	if enqueued {
		m.enqueued.Add(1)
	} else {
		m.dropped.Add(1)
	}
	logger.OrDiscard(m.log).Debug("gap recovery operator reproof enqueued",
		"exchange", exchange,
		"market_type", marketType,
		"symbol", internalSymbol,
		"timeframe", timeframe,
		"bucket", bucket,
		"reason", reason,
		"result", res)
	m.queue.Promote(DefaultPromoteBatch)
	m.updateBacklogHW()
	return enqueued, nil
}

// EnqueueBatch admits a recovery window for all supplied symbols of an exchange.
func (m *Manager) EnqueueBatch(exchangeID, marketType string, symbols []string, disconnectTime, reconnectTime time.Time) {
	m.enqueueBatch(exchangeID, marketType, symbols, disconnectTime, reconnectTime, false)
}

// EnqueueBoundedBatch admits a window whose END is named by measurement. The fetch stops at
// reconnectTime instead of running to now; this is the completeness repair's path, where the
// gap is known and re-reading the present tail on every attempt is what kept a multi-day block
// from ever being reached.
func (m *Manager) EnqueueBoundedBatch(exchangeID, marketType string, symbols []string, disconnectTime, reconnectTime time.Time) {
	m.enqueueBatch(exchangeID, marketType, symbols, disconnectTime, reconnectTime, true)
}

func (m *Manager) enqueueBatch(exchangeID, marketType string, symbols []string, disconnectTime, reconnectTime time.Time, bounded bool) {
	if len(symbols) == 0 {
		return
	}
	gapDuration := reconnectTime.Sub(disconnectTime)
	delay := time.Duration(float64(gapDuration) * DefaultDelayFraction)
	if delay < DefaultMinDelay {
		delay = DefaultMinDelay
	}
	if delay > DefaultMaxDelay {
		delay = DefaultMaxDelay
	}

	logger.OrDiscard(m.log).Warn("gap recovery enqueuing batch",
		"exchange", exchangeID,
		"market_type", marketType,
		"symbols", len(symbols),
		// The sample is bounded: a fleet sweep names a few, a single-symbol repair names
		// itself. Without it a missing window for one symbol was invisible in the log.
		"symbols_sample", sampleSymbols(symbols, 3),
		"gap", gapDuration.Round(time.Second),
		"delay", delay)

	enqueued, coalesced, failed := 0, 0, 0
	for _, sym := range symbols {
		job := RecoveryJob{
			ExchangeID:     exchangeID,
			MarketType:     marketType,
			Symbol:         sym,
			DisconnectTime: disconnectTime,
			ReconnectTime:  reconnectTime,
			Delay:          delay,
			BoundedWindow:  bounded,
			window:         recoveryWindow{startMs: disconnectTime.UnixMilli(), gapDuration: gapDuration},
		}
		var res EnqueueResult
		if bounded {
			// A measured window is rare and important; the reconnect sweep feeds the bulk
			// FIFO continuously and kept the large-hole batches at the tail forever
			// (measured: SNX 227 unchanged for 30+ minutes while the queue churned 5m
			// reconnects). It goes on the priority lane, and its buckets are old, so it
			// needs no settle sleep — the delay only starves the worker.
			job.Delay = 0
			res = m.queue.EnqueuePriority(job)
		} else {
			res = m.queue.Enqueue(job)
		}
		switch res {
		case enqueueResultQueued:
			enqueued++
			m.enqueued.Add(1)
		case enqueueResultCoalesced:
			coalesced++
		default:
			failed++
			m.dropped.Add(1)
		}
	}
	m.queue.Promote(DefaultPromoteBatch)
	m.updateBacklogHW()
	logger.OrDiscard(m.log).Warn("gap recovery batch enqueued",
		"jobs", enqueued,
		"exchange", exchangeID,
		"market_type", marketType,
		"coalesced", coalesced,
		"failed", failed)
}

// ForceBackfill enqueues manual backfill jobs.
func (m *Manager) ForceBackfill(req BackfillRequest) BackfillResponse {
	if len(req.Symbols) == 0 {
		return BackfillResponse{Message: "no symbols provided"}
	}
	timeframes := req.Timeframes
	if len(timeframes) == 0 {
		timeframes = m.tfReg.All()
	}
	disconnectTime := time.UnixMilli(req.SinceMs)
	reconnectTime := time.Now()
	if req.UntilMs > 0 {
		reconnectTime = time.UnixMilli(req.UntilMs)
	}

	enqueued, failed := 0, 0
	for _, sym := range req.Symbols {
		job := RecoveryJob{
			ExchangeID:     req.ExchangeID,
			MarketType:     req.MarketType,
			Symbol:         sym,
			DisconnectTime: disconnectTime,
			ReconnectTime:  reconnectTime,
			Delay:          0,
			window:         recoveryWindow{startMs: req.SinceMs, gapDuration: reconnectTime.Sub(disconnectTime)},
		}
		switch m.queue.Enqueue(job) {
		case enqueueResultQueued:
			enqueued++
			m.enqueued.Add(1)
		case enqueueResultCoalesced:
			enqueued++
		default:
			failed++
			m.dropped.Add(1)
		}
	}
	m.queue.Promote(DefaultPromoteBatch)
	m.updateBacklogHW()
	return BackfillResponse{
		Enqueued:   enqueued,
		Failed:     failed,
		Symbols:    req.Symbols,
		Timeframes: timeframes,
		Message:    fmt.Sprintf("force backfill enqueued %d jobs", enqueued),
	}
}

// worker processes recovery jobs from the queue.
// defaultPriorityWorkers is the dedicated share of the pool. Zero when there is a single
// worker: splitting one worker would remove the bulk lane instead of protecting the priority.
func defaultPriorityWorkers(maxWorkers int) int {
	if maxWorkers <= 1 {
		return 0
	}
	share := maxWorkers / 3
	if share < 1 {
		share = 1
	}
	if share >= maxWorkers {
		share = maxWorkers - 1
	}
	return share
}

func (m *Manager) worker(ctx context.Context, id int, priorityOnly bool) {
	defer m.wg.Done()
	if priorityOnly {
		for {
			select {
			case <-ctx.Done():
				return
			case job, ok := <-m.queue.ReadPriority():
				if !ok {
					return
				}
				m.safeProcess(ctx, id, job)
			}
		}
	}
	// PRIORITY IS BOUNDED, NOT ABSOLUTE. Checking the priority channel before the bulk one
	// used to starve the bulk queue whenever targeted repairs outnumbered workers: with
	// thousands of exact buckets queued every scan, the window batches for large holes
	// (a cut seed) never ran, so those symbols stayed frozen while the counter kept moving.
	// One bulk job every priorityBurst keeps the settle priority without starving the rest.
	// Measured: with 16, a boot sweep of ~450 multi-timeframe jobs held the few large-hole
	// batches for ~50 minutes; 4 keeps the settle prompt and drains the sweep in minutes.
	const priorityBurst = 4
	streak := 0
	for {
		if streak < priorityBurst {
			select {
			case <-ctx.Done():
				return
			// Priority is checked first: a plain select picks uniformly among ready
			// cases, dissolving the priority into a coin flip.
			case job, ok := <-m.queue.ReadPriority():
				if !ok {
					return
				}
				m.safeProcess(ctx, id, job)
				streak++
				continue
			default:
			}
		}
		// The burst is spent: take one bulk job if there is one, then resume priority.
		if streak >= priorityBurst {
			select {
			case job, ok := <-m.queue.Read():
				if !ok {
					return
				}
				m.safeProcess(ctx, id, job)
				m.queue.Promote(DefaultPromoteBatch)
				streak = 0
				continue
			default:
			}
		}
		select {
		case <-ctx.Done():
			return
		case job, ok := <-m.queue.ReadPriority():
			if !ok {
				return
			}
			m.safeProcess(ctx, id, job)
			streak++
		case job, ok := <-m.queue.Read():
			if !ok {
				return
			}
			m.safeProcess(ctx, id, job)
			m.queue.Promote(DefaultPromoteBatch)
			streak = 0
		}
	}
}

// safeProcess wraps processing with panic recovery and circuit breaker.
func (m *Manager) safeProcess(ctx context.Context, workerID int, job RecoveryJob) {
	defer func() {
		if r := recover(); r != nil {
			m.errors.Add(1)
			m.cb.RecordFailure(job.ExchangeID + ":" + job.MarketType)
			logger.OrDiscard(m.log).Error("gap recovery worker panic recovered",
				"worker", workerID,
				"exchange", job.ExchangeID,
				"market_type", job.MarketType,
				"symbol", job.Symbol,
				"panic", r)
		}
	}()
	m.process(ctx, workerID, job)
}

// sampleSymbols names up to limit symbols for a log line. A fleet sweep would otherwise
// print hundreds of names (or none, which is worse: the window is unattributable).
func sampleSymbols(symbols []string, limit int) string {
	if len(symbols) == 0 {
		return ""
	}
	if limit <= 0 || limit > len(symbols) {
		limit = len(symbols)
	}
	out := strings.Join(symbols[:limit], ",")
	if len(symbols) > limit {
		out += fmt.Sprintf(" (+%d)", len(symbols)-limit)
	}
	return out
}

// confirmedEmptyTTL is how long a venue-confirmed empty span is trusted. Long enough to stop
// the every-five-minute re-enqueue, short enough that a venue that later lists data is asked
// again the same day.
const confirmedEmptyTTL = 12 * time.Hour

// confirmedEmptyMinObservations is how many INDEPENDENT empty answers a bucket needs before the
// scan stops enqueuing it. One is not enough: a single empty answer can be a provider hiccup or
// a partially empty window, and trusting it froze real repairs — measured on SNX, whose 227
// buckets stopped being enqueued after the first pass and never recovered without a deploy.
const confirmedEmptyMinObservations = 2

// emptyMark counts the empty answers for one bucket and when they expire.
type emptyMark struct {
	count  int
	expiry time.Time
}

// confirmedEmptyCap bounds the map. A fleet-wide weekend can mark hundreds of thousands of
// buckets; past the cap the oldest entries are dropped (a re-check, not a correctness loss).
const confirmedEmptyCap = 200_000

func emptyBucketKey(exchangeID, marketType, symbol, timeframe string, bucketMs int64) string {
	return exchangeID + "|" + marketType + "|" + symbol + "|" + timeframe + "|" + strconv.FormatInt(bucketMs, 10)
}

// markConfirmedEmpty records the buckets of [fromMs, toMs) as absent at the venue. A zero-width
// window marks the single bucket at fromMs.
func (m *Manager) markConfirmedEmpty(exchangeID, marketType, symbol, timeframe string, fromMs, toMs int64) {
	tfMs, ok := candle.ParseTimeframeMs(timeframe)
	if !ok || tfMs <= 0 {
		return
	}
	if toMs <= fromMs {
		toMs = fromMs + tfMs
	}
	now := time.Now()
	m.emptyMu.Lock()
	defer m.emptyMu.Unlock()
	if m.emptyBuckets == nil {
		m.emptyBuckets = make(map[string]emptyMark, 256)
	}
	if len(m.emptyBuckets) >= confirmedEmptyCap {
		for k, mark := range m.emptyBuckets {
			if now.After(mark.expiry) {
				delete(m.emptyBuckets, k)
			}
		}
		if len(m.emptyBuckets) >= confirmedEmptyCap {
			// Still full: drop the map rather than grow without bound. The next scan asks
			// once per span again, which is the pre-fix cost, not a wrong answer.
			clear(m.emptyBuckets)
		}
	}
	for ts := fromMs; ts < toMs; ts += tfMs {
		key := emptyBucketKey(exchangeID, marketType, symbol, timeframe, ts)
		mark := m.emptyBuckets[key]
		mark.count++
		mark.expiry = now.Add(confirmedEmptyTTL)
		m.emptyBuckets[key] = mark
	}
}

// BucketConfirmedEmpty reports whether the venue already answered "no data" for this bucket.
// The completeness scan consults it before enqueuing a repair.
func (m *Manager) BucketConfirmedEmpty(exchangeID, marketType, symbol, timeframe string, bucketMs int64) bool {
	m.emptyMu.Lock()
	defer m.emptyMu.Unlock()
	key := emptyBucketKey(exchangeID, marketType, symbol, timeframe, bucketMs)
	mark, ok := m.emptyBuckets[key]
	if !ok {
		return false
	}
	if time.Now().After(mark.expiry) {
		delete(m.emptyBuckets, key)
		return false
	}
	return mark.count >= confirmedEmptyMinObservations
}

func (m *Manager) scheduleRetry(job RecoveryJob, tf string, sinceMs int64, fetchLimit int) {
	m.retry.Schedule(BackfillRetryJob{
		ExchangeID: job.ExchangeID, MarketType: job.MarketType, Symbol: job.Symbol,
		Timeframe: tf, SinceMs: sinceMs, FetchLimit: fetchLimit,
		Attempt: job.RetryAttempt, window: job.window,
		TargetedTimeframe: job.TargetedTimeframe, TargetedBucket: job.TargetedBucket,
		BoundedWindow: job.BoundedWindow, Priority: job.Priority,
		LastFailureCause: job.LastFailureCause,
	})
}

// delayedJob is one job waiting for its start instant.
type delayedJob struct {
	at  time.Time
	job RecoveryJob
}

// scheduleDelayed parks the job until its delay elapses, WITHOUT holding a worker.
func (m *Manager) scheduleDelayed(job RecoveryJob) {
	m.delayedMu.Lock()
	m.delayed = append(m.delayed, delayedJob{at: time.Now().Add(job.Delay), job: job})
	m.delayedMu.Unlock()
}

// warnBudgetDeferred logs a budget deferral at most once per identity per minute; repeats go to
// Debug. The REST-budget-deferred metric is counted by the caller on EVERY deferral: the metric
// answers "how much backpressure", the log only announces it. The map is pruned by size so a
// fleet-wide boot cannot leak rate-limit state.
func (m *Manager) warnBudgetDeferred(workerID int, exchangeID, marketType, symbol, timeframe string) {
	key := exchangeID + ":" + marketType + "|" + symbol + "|" + timeframe
	now := time.Now()
	m.budgetWarnMu.Lock()
	if m.budgetWarnedAt == nil {
		m.budgetWarnedAt = make(map[string]time.Time)
	}
	last, seen := m.budgetWarnedAt[key]
	warn := !seen || now.Sub(last) >= budgetWarnWindow
	if warn {
		if len(m.budgetWarnedAt) >= budgetWarnCap {
			for k, at := range m.budgetWarnedAt {
				if now.Sub(at) >= budgetWarnWindow {
					delete(m.budgetWarnedAt, k)
				}
			}
			if len(m.budgetWarnedAt) >= budgetWarnCap {
				clear(m.budgetWarnedAt)
			}
		}
		m.budgetWarnedAt[key] = now
	}
	m.budgetWarnMu.Unlock()

	log := logger.OrDiscard(m.log)
	if warn {
		log.Warn("gap recovery worker: REST budget exhausted; deferring",
			"worker", workerID,
			"exchange", exchangeID,
			"market_type", marketType,
			"symbol", symbol,
			"timeframe", timeframe)
		return
	}
	log.Debug("gap recovery worker: REST budget exhausted; deferring",
		"worker", workerID,
		"exchange", exchangeID,
		"market_type", marketType,
		"symbol", symbol,
		"timeframe", timeframe)
}

// warnTargetedValidation emits the structured validation-failure record at most once per
// symbol/flow per validationWarnWindow; repeats stay visible at Debug. The counter and
// projection are updated independently on every failure.
func (m *Manager) warnTargetedValidation(flowKey string, attrs ...any) {
	now := time.Now()
	m.validationWarnMu.Lock()
	if m.validationWarnedAt == nil {
		m.validationWarnedAt = make(map[string]time.Time)
	}
	last, seen := m.validationWarnedAt[flowKey]
	warn := !seen || now.Sub(last) >= validationWarnWindow
	if warn {
		if len(m.validationWarnedAt) >= budgetWarnCap {
			for k, at := range m.validationWarnedAt {
				if now.Sub(at) >= validationWarnWindow {
					delete(m.validationWarnedAt, k)
				}
			}
			if len(m.validationWarnedAt) >= budgetWarnCap {
				clear(m.validationWarnedAt)
			}
		}
		m.validationWarnedAt[flowKey] = now
	}
	m.validationWarnMu.Unlock()

	log := logger.OrDiscard(m.log)
	if warn {
		log.Warn("gap recovery worker: targeted validation failed", attrs...)
		return
	}
	log.Debug("gap recovery worker: targeted validation failed", attrs...)
}

// delayedLoop promotes due jobs back into their lane. A 200ms tick bounds the start skew;
// the settle window is seconds, so the skew is noise.
func (m *Manager) delayedLoop(ctx context.Context) {
	t := time.NewTicker(200 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			var due []RecoveryJob
			m.delayedMu.Lock()
			keep := m.delayed[:0]
			for _, d := range m.delayed {
				if d.at.After(now) {
					keep = append(keep, d)
					continue
				}
				due = append(due, d.job)
			}
			m.delayed = keep
			m.delayedMu.Unlock()
			for _, job := range due {
				m.requeueDue(job)
			}
		}
	}
}

// requeueDue returns a due job to the lane its intent belongs to, with the delay spent.
func (m *Manager) requeueDue(job RecoveryJob) {
	job.Delay = 0
	if job.TargetedBucket > 0 || job.BoundedWindow {
		m.queue.EnqueuePriority(job)
		return
	}
	m.queue.Enqueue(job)
	m.queue.Promote(DefaultPromoteBatch)
}

func (m *Manager) process(ctx context.Context, workerID int, job RecoveryJob) {
	if job.Delay > 0 {
		// Queue-level scheduling: the worker returns immediately and takes other work
		// while this job waits. Sleeping here is what starved the large-hole batches.
		if ctx.Err() != nil {
			return
		}
		m.scheduleDelayed(job)
		return
	}

	// A confirmation read is the SECOND independent request, and repeating it would be a THIRD:
	// the bound is one per marked bucket per episode, and a third request could turn a genuine
	// mismatch into an endless series of "independent" reads. Every retry site in this cycle
	// therefore consults this gate.
	confirmation := job.Confirmation
	retry := func(tf string, sinceMs int64, fetchLimit int) {
		if confirmation {
			return
		}
		m.scheduleRetry(job, tf, sinceMs, fetchLimit)
	}

	client, err := m.clientPool.Get(job.ExchangeID, job.MarketType)
	if err != nil {
		m.errors.Add(1)
		logger.OrDiscard(m.log).Error("gap recovery worker: failed to get REST client",
			"worker", workerID, "exchange", job.ExchangeID, "market_type", job.MarketType, "error", err)
		return
	}

	parentCtx := ctx
	ctx, cancel := context.WithTimeout(ctx, DefaultFetchTimeout)
	defer cancel()

	internalSymbol := market.NormalizeSymbol(job.Symbol)
	mt, err := market.FromConfig(job.MarketType)
	if err != nil {
		m.errors.Add(1)
		logger.OrDiscard(m.log).Error("gap recovery worker: invalid market type",
			"worker", workerID, "exchange", job.ExchangeID, "market_type", job.MarketType, "error", err)
		return
	}

	if m.cb.IsOpen(job.ExchangeID + ":" + job.MarketType) {
		logger.OrDiscard(m.log).Warn("gap recovery worker: circuit open; deferring job",
			"worker", workerID, "exchange", job.ExchangeID, "market_type", job.MarketType)
		job.LastFailureCause = "circuit_open"
		retry("", 0, 0)
		return
	}

	internalMarketType := mt.String()

	// Skip symbols the no-progress breaker has suspended: they ran K cycles without
	// advancing freshness, so retrying now only burns REST weight.
	targetedJob := job.TargetedBucket > 0 && job.TargetedTimeframe != ""
	progressKey := job.ExchangeID + ":" + job.MarketType + "|" + internalSymbol
	if !targetedJob && m.breaker.isSuspended(progressKey) {
		logger.OrDiscard(m.log).Warn("gap recovery worker: symbol suspended by the no-progress breaker; skipping cycle",
			"worker", workerID, "exchange", job.ExchangeID, "market_type", internalMarketType, "symbol", job.Symbol)
		m.processed.Add(1)
		return
	}

	successCount, errorCount, backfilled := 0, 0, 0
	emptyFills := 0
	completedTargeted := false
	// bestFreshness is the newest persisted timestamp this cycle achieves; the breaker
	// compares it against the stored watermark.
	var bestFreshness int64

	for _, tf := range m.tfReg.All() {
		if ctx.Err() != nil {
			break
		}
		if targetedJob && tf != job.TargetedTimeframe {
			continue
		}
		// Canonical bucket boundary, Monday-aligned for 1w. Plain integer division would be
		// Thursday-epoch-aligned and misclassify the open 1w candle.
		nowMs := time.Now().UnixMilli()
		currentBucket := candle.BucketTimestamp(nowMs, tf)

		// A targeted interior repair names one older bucket; bulk recovery derives from the live
		// head. The intent travels in an explicit field, not in a coincidence of timestamps.
		targeted := targetedJob

		// The persisted head is the only freshness input: a buffer read would mask the
		// pre-persistence loss this recovery exists to close.
		head := int64(0)
		if !targeted && m.provider != nil {
			if latestTs, ok := m.provider.GetLatestTimestamp(ctx, job.ExchangeID, internalMarketType, internalSymbol, tf); ok && latestTs > 0 {
				head = latestTs
				if latestTs > bestFreshness {
					bestFreshness = latestTs // baseline: freshness already on record
				}
			}
		}

		sinceMs, gapStart, fetchLimit := deriveWindow(job, tf, head, nowMs)
		if fetchLimit == 0 {
			continue
		}
		if targeted {
			// Counted after the fetch, not here: this branch measures that the window was
			// chosen, not that the repair executed.
			logger.OrDiscard(m.log).Debug("gap recovery targeted repair",
				"exchange", job.ExchangeID,
				"market_type", internalMarketType,
				"timeframe", tf,
				"bucket", job.TargetedBucket)
		} else {
			straddled := candle.BucketTimestamp(job.DisconnectTime.UnixMilli(), tf)
			crossedBoundary := candle.BucketTimestamp(job.DisconnectTime.UnixMilli(), tf) !=
				candle.BucketTimestamp(job.ReconnectTime.UnixMilli(), tf)
			if job.window.startMs == 0 && crossedBoundary && fetchLimit == 2 &&
				sinceMs == straddled && gapStart == straddled &&
				gapStart != candle.BucketTimestamp(head, tf) {
				logger.OrDiscard(m.log).Info("gap recovery worker: silence spanned the close of a bucket; repairing that bucket only",
					"worker", workerID,
					"exchange", job.ExchangeID,
					"symbol", job.Symbol,
					"timeframe", tf,
					"bucket", straddled)
			} else if fetchLimit > 2 {
				logger.OrDiscard(m.log).Info("gap recovery worker: per-symbol gap",
					"worker", workerID,
					"exchange", job.ExchangeID,
					"symbol", job.Symbol,
					"timeframe", tf,
					"gap", time.Duration(nowMs-sinceMs)*time.Millisecond,
					"fetch_limit", fetchLimit,
					"since", sinceMs)
			}
		}

		req := FillRequest{
			ExchangeID:    job.ExchangeID,
			MarketType:    job.MarketType,
			Symbol:        internalSymbol,
			Timeframe:     tf,
			SinceMs:       sinceMs,
			FetchLimit:    fetchLimit,
			GapStart:      gapStart,
			CurrentBucket: currentBucket,
		}
		if targeted {
			req.UntilMs = gapStart
		} else if job.BoundedWindow {
			// A completeness batch names the exact gap window. Without an upper bound the
			// filler also re-reads everything from the gap to NOW; the write then spends its
			// budget re-admitting bars the cold tier already has and never reaches the old
			// edge of a multi-day block.
			req.UntilMs = job.ReconnectTime.UnixMilli()
		}

		// Select the filler per exchange (ExtendedKlines for Binance, Basic for others).
		activeFiller := m.filler
		if activeFiller == nil {
			activeFiller = NewNoOpFiller()
		}
		if f, ok := m.exchangeFillers[job.ExchangeID]; ok {
			activeFiller = f
		}

		// Cap the aggregate recovery rate so recovery cannot trip the venue's request budget.
		// EXHAUSTION IS BACKPRESSURE, NOT A REPAIR ATTEMPT: no fetch was made, so the job keeps
		// its RetryAttempt and the WHOLE job waits a short deferral on the delayed lane. The
		// per-timeframe continue used to call the retry path, advancing the attempt; a saturated
		// boot sweep could then abandon a job at RetryMaxAttempts without a single fetch.
		if !m.budget.allow(job.Priority) {
			m.recordRESTBudgetDeferred(job.ExchangeID, internalMarketType)
			m.warnBudgetDeferred(workerID, job.ExchangeID, internalMarketType, job.Symbol, tf)
			job.Delay = budgetDeferralDelay
			m.scheduleDelayed(job)
			return
		}

		// Captured before the call: the exchange cannot have answered before we asked, so a live
		// delta carrying only older trades is already inside the total this response installs.
		// See candle.Candle.RequestedAt.
		requestedAt := time.Now().UnixMilli()
		targetedEmpty := false
		result, err := activeFiller.Fill(ctx, client, req)
		if err == nil && len(result.Historical) == 0 && result.Current == nil {
			emptyFills++
			// The venue answered and had nothing for THIS bucket. Only a targeted repair
			// qualifies: a bounded window can be partially empty (a low-liquidity symbol
			// inside a multi-day block), and marking the whole span poisoned real repairs —
			// measured on COAI/DIS, whose last 218/211 buckets stopped being enqueued after
			// one empty window answer.
			if targeted && !confirmation {
				m.markConfirmedEmpty(job.ExchangeID, internalMarketType, internalSymbol, tf, gapStart, gapStart+1)
				targetedEmpty = true
			}
		}
		if err == nil && targeted && !confirmation {
			// The fetch returned. This is the earliest point at which "the repair ran" is true.
			// A confirmation is a proof read, not a repair trigger, and counting it as one would
			// make the trigger count grow every time a mark is being cleared.
			m.metrics.incTargetedRepair(job.ExchangeID, internalMarketType, tf)
		}
		if err != nil {
			errorCount++
			// Permanent per-symbol errors (e.g. invalid/delisted symbol) must not
			// trip the shared per-exchange circuit nor be retried — otherwise one
			// bad symbol disables gap recovery for the whole scope (C1).
			if errors.Is(err, ErrPermanentSymbol) {
				logger.OrDiscard(m.log).Warn("gap recovery worker: skipping permanent error",
					"worker", workerID,
					"filler", activeFiller.Name(),
					"exchange", job.ExchangeID,
					"market_type", internalMarketType,
					"symbol", job.Symbol,
					"timeframe", tf,
					"error", err)
				continue
			}
			m.cb.RecordFailure(job.ExchangeID + ":" + job.MarketType)
			logger.OrDiscard(m.log).Warn("gap recovery worker: filler failed",
				"worker", workerID,
				"filler", activeFiller.Name(),
				"exchange", job.ExchangeID,
				"market_type", internalMarketType,
				"symbol", job.Symbol,
				"timeframe", tf,
				"error", err)
			job.LastFailureCause = "filler_failed"
			retry(tf, sinceMs, fetchLimit)
			continue
		}

		seeded := false
		targetedWriteFailed := false
		writeFailed := false
		var historicalCandles []candle.Candle
		fetchedHistorical := result.Historical
		if targeted {
			filtered := make([]candle.Candle, 0, len(fetchedHistorical))
			for _, c := range fetchedHistorical {
				if c.Timestamp == gapStart {
					filtered = append(filtered, c)
				}
			}
			fetchedHistorical = filtered
		}
		historicalCandles, rejected := prepareCandles(m.candlesVal, fetchedHistorical, job.Symbol, tf)
		for _, r := range rejected {
			m.metrics.incRejectedCandle(job.ExchangeID, internalMarketType, tf, r.Reason)
			logger.OrDiscard(m.log).Warn("gap recovery worker: invalid candle; skipping",
				"worker", workerID,
				"exchange", job.ExchangeID,
				"market_type", internalMarketType,
				"symbol", job.Symbol,
				"timeframe", tf,
				"timestamp", r.Timestamp,
				"reason", r.Reason)
		}

		// History first, then the open bucket: a reader arriving mid-repair sees the series grow
		// backwards into place instead of a floating head, and the cumulative chain stays
		// monotonic. Provenance is declared on both: the engine settles against an authoritative
		// record only when it can see that the record is authoritative, which is what makes
		// drift self-healing. fetchedAt is captured once and shared by every candle of the
		// response.
		fetchedAt := time.Now().UnixMilli()
		for i := range historicalCandles {
			// Stamped where the response is labeled, not where it is merged: an unstamped total
			// is refused authority and fails safe to the union.
			historicalCandles[i].Source = string(candle.CandleMergeSourceRESTTotal)
			historicalCandles[i].FetchedAt = fetchedAt
			historicalCandles[i].RequestedAt = requestedAt
		}
		// One cold-admission budget PER TIMEFRAME. A deep 5m window (~2000 buckets) can
		// legitimately spend minutes in the pipeline; a shared budget left 15m/1h/1d with an
		// expired context and every one of them failed after the first write.
		writeCtx, writeCancel := context.WithTimeout(parentCtx, DefaultWriteTimeout)
		if len(historicalCandles) > 0 {
			if err := m.writer.SeedCandlesBatch(writeCtx, job.ExchangeID, internalMarketType, internalSymbol, tf, historicalCandles); err != nil {
				errorCount++
				targetedWriteFailed = targeted
				writeFailed = true
				logger.OrDiscard(m.log).Warn("gap recovery worker: backfill failed",
					"worker", workerID,
					"exchange", job.ExchangeID,
					"market_type", internalMarketType,
					"symbol", job.Symbol,
					"timeframe", tf,
					"candles", len(historicalCandles),
					"error", err)
				// A failed admission is NOT retried by the validator: the validator reads the
				// HOT tier, where the same call may have landed, so a cold-only failure looks
				// complete. Schedule the retry here, where the failure is known.
				job.LastFailureCause = string(TargetValidationWriteFailed)
				retry(tf, sinceMs, fetchLimit)
			} else {
				backfilled += len(historicalCandles)
			}
		}

		if result.Current != nil && !targeted {
			current, currentRejected := prepareCandles(m.candlesVal, []candle.Candle{*result.Current}, job.Symbol, tf)
			for _, r := range currentRejected {
				m.metrics.incRejectedCandle(job.ExchangeID, internalMarketType, tf, r.Reason)
				logger.OrDiscard(m.log).Warn("gap recovery worker: invalid current candle; skipping",
					"worker", workerID,
					"exchange", job.ExchangeID,
					"market_type", internalMarketType,
					"symbol", job.Symbol,
					"timeframe", tf,
					"timestamp", r.Timestamp,
					"reason", r.Reason)
			}
			if len(current) == 1 {
				c := current[0]
				// Stamped like its siblings. On the open bucket both fields are load-bearing: without
				// Source the merge cannot tell a total from an increment, and without FetchedAt the
				// cutoff that prevents double-counting live deltas is inert. This is the reconnect
				// path, so the error would be fleet-wide.
				c.Source = string(candle.CandleMergeSourceRESTTotal)
				c.FetchedAt = fetchedAt
				c.RequestedAt = requestedAt
				if err := m.writer.SeedCurrentBucketCandle(writeCtx, job.ExchangeID, internalMarketType, internalSymbol, tf, c); err != nil {
					errorCount++
					logger.OrDiscard(m.log).Warn("gap recovery worker: store failed",
						"worker", workerID,
						"exchange", job.ExchangeID,
						"market_type", internalMarketType,
						"symbol", job.Symbol,
						"timeframe", tf,
						"timestamp", c.Timestamp,
						"error", err)
				} else {
					seeded = true
					// Seeding the open bucket advances persisted freshness to the
					// current bucket — the signal the no-progress breaker tracks.
					if c.Timestamp > bestFreshness {
						bestFreshness = c.Timestamp
					}
				}
			}
		}

		if targeted {
			// Compare the values the filler measured and require a successful write admission;
			// the repair publishes through the async hot writer, so poll the readback briefly
			// instead of treating a stale first read as a mismatch.
			fetchedTarget := len(historicalCandles) > 0
			var incoming candle.Candle
			if fetchedTarget {
				incoming = historicalCandles[len(historicalCandles)-1]
			}
			bucketOpen := gapStart >= currentBucket
			confirmedEmpty := targetedEmpty && m.BucketConfirmedEmpty(job.ExchangeID, internalMarketType, internalSymbol, tf, gapStart)
			poll := fetchedTarget && !bucketOpen && !targetedWriteFailed && !targetedEmpty
			stored, matchesTarget, queryErr := m.readTargetedCandle(
				writeCtx, job.ExchangeID, internalMarketType, internalSymbol, tf, gapStart,
				incoming, result.TakerVolumesAuthoritative, poll,
			)
			validTarget := queryErr == nil && matchesTarget && fetchedTarget && !targetedWriteFailed
			validation := classifyTargetedValidation(queryErr, fetchedTarget, matchesTarget, targetedWriteFailed, targetedEmpty, bucketOpen, confirmedEmpty, len(stored))
			if validTarget {
				validation = TargetValidationMatched
			}
			m.metrics.incTargetedValidation(string(validation))
			if validation != TargetValidationMatched {
				job.LastFailureCause = string(validation)
				attrs := []any{
					"worker", workerID,
					"exchange", job.ExchangeID,
					"market_type", internalMarketType,
					"symbol", job.Symbol,
					"timeframe", tf,
					"bucket", gapStart,
					"reason", string(validation),
				}
				if queryErr != nil {
					attrs = append(attrs, "error", queryErr)
				}
				if validation == TargetValidationValuesMismatch || validation == TargetValidationStoredMissing {
					attrs = append(attrs, "stored_count", len(stored))
					if validation == TargetValidationValuesMismatch && len(stored) > 0 {
						field, storedValue, incomingValue := targetedDivergence(stored[0], incoming, result.TakerVolumesAuthoritative)
						if field != "" {
							attrs = append(attrs,
								"divergent_field", field,
								"stored_value", storedValue,
								"incoming_value", incomingValue)
						}
					}
				}
				flowKey := job.ExchangeID + ":" + internalMarketType + "|" + internalSymbol + "|" + tf
				m.warnTargetedValidation(flowKey, attrs...)
			}
			if validation == TargetValidationConfirmedEmpty {
				m.metrics.incTerminal(string(TargetValidationConfirmedEmpty))
			}
			missing := 0
			if !validTarget {
				missing = 1
				switch {
				case targetedEmpty:
					// One empty answer is not yet a confirmation: a second INDEPENDENT read is
					// required. Once the bucket is confirmed empty the venue has said there is
					// nothing here, so asking again up to the attempt cap only burns REST and
					// logs a terminal failure — measured on the boot sweep: 500 symbols × 12
					// attempts of 1w in 20 min.
					if !confirmedEmpty && !writeFailed {
						retry(tf, sinceMs, fetchLimit)
					}
				case bucketOpen:
					// The bucket is still OPEN. A targeted repair cannot settle an in-progress
					// candle — the close path owns it — so retrying now asks a question that
					// cannot be answered yet.
				case !writeFailed:
					retry(tf, sinceMs, fetchLimit)
				}
			} else {
				completedTargeted = true
			}
			m.recordValidation(job.ExchangeID, internalMarketType, validTarget, missing)
		} else if len(historicalCandles) > 0 || seeded {
			// The missing count is the only number that says how bad the remaining hole is;
			// without it every failure looked identical.
			ok, missing := m.validator.Validate(writeCtx, job.ExchangeID, internalMarketType, internalSymbol, tf, gapStart, currentBucket)
			m.recordValidation(job.ExchangeID, internalMarketType, ok, missing)
			if !ok {
				logger.OrDiscard(m.log).Warn("gap recovery: backfill validation failed; buckets still missing",
					"exchange", job.ExchangeID,
					"market_type", internalMarketType,
					"symbol", job.Symbol,
					"timeframe", tf,
					"missing", missing)
				if !writeFailed {
					job.LastFailureCause = "validation_failed"
					retry(tf, sinceMs, fetchLimit)
				}
			}
		}

		if seeded {
			successCount++
		}
		writeCancel()
	}

	// A cycle that wrote nothing is not a success, and it is not retried either: scheduling a
	// retry here is what turns a silent venue into a retry loop. Count it and let the breaker
	// decide when the symbol is suspended.
	if !targetedJob && emptyFills > 0 && backfilled == 0 && successCount == 0 && errorCount == 0 {
		m.metrics.incEmptyCycle(job.ExchangeID, internalMarketType)
		logger.OrDiscard(m.log).Warn("gap recovery worker: cycle wrote no candles; not retrying",
			"worker", workerID,
			"exchange", job.ExchangeID,
			"market_type", internalMarketType,
			"symbol", job.Symbol)
	}

	if (successCount > 0 || completedTargeted) && errorCount == 0 {
		m.cb.RecordSuccess(job.ExchangeID + ":" + job.MarketType)
	}
	m.processed.Add(1)

	// Feed the cycle's best freshness to the no-progress breaker; K cycles without advancing
	// suspends the symbol and emits the metric.
	if !targetedJob {
		if m.breaker.observe(progressKey, bestFreshness) == progressSuspended {
			m.recordNoProgressSuspension(job.ExchangeID, internalMarketType)
			logger.OrDiscard(m.log).Warn("gap recovery worker: symbol suspended after no-progress cycles",
				"worker", workerID,
				"exchange", job.ExchangeID,
				"market_type", internalMarketType,
				"symbol", job.Symbol,
				"cycles", DefaultNoProgressK,
				"freshness", bestFreshness)
		}
		m.metrics.setSuspendedSymbols(job.ExchangeID, internalMarketType, float64(m.breaker.suspendedCount()))
	}

	if backfilled > 0 && errorCount > 0 {
		logger.OrDiscard(m.log).Warn("gap recovery worker: backfill completed with errors",
			"worker", workerID,
			"exchange", job.ExchangeID,
			"market_type", internalMarketType,
			"symbol", job.Symbol,
			"backfilled", backfilled,
			"seeded", successCount,
			"timeframes", len(m.tfReg.All()),
			"errors", errorCount)
	}
	if errorCount > 0 {
		m.errors.Add(1)
		logger.OrDiscard(m.log).Warn("gap recovery worker: partial timeframe restore",
			"worker", workerID,
			"exchange", job.ExchangeID,
			"market_type", internalMarketType,
			"symbol", job.Symbol,
			"seeded", successCount,
			"timeframes", len(m.tfReg.All()),
			"errors", errorCount)
	} else {
		logger.OrDiscard(m.log).Debug("gap recovery worker: timeframes restored",
			"worker", workerID,
			"exchange", job.ExchangeID,
			"market_type", internalMarketType,
			"symbol", job.Symbol,
			"seeded", successCount,
			"timeframes", len(m.tfReg.All()))
	}
}

// sameTargetedValues reports whether the read-back row matches the fetched target. Timestamp is
// exact; numeric fields use targetedValuesEqual so only float64 representation noise is tolerated
// and genuine OHLCV/taker differences still fail.
func sameTargetedValues(stored, incoming candle.Candle, takerAuthoritative bool) bool {
	if stored.Timestamp != incoming.Timestamp ||
		!targetedValuesEqual(stored.Open, incoming.Open) ||
		!targetedValuesEqual(stored.High, incoming.High) ||
		!targetedValuesEqual(stored.Low, incoming.Low) ||
		!targetedValuesEqual(stored.Close, incoming.Close) ||
		!targetedValuesEqual(stored.Volume, incoming.Volume) {
		return false
	}
	return !takerAuthoritative ||
		(targetedValuesEqual(stored.TakerBuyVolume, incoming.TakerBuyVolume) &&
			targetedValuesEqual(stored.TakerSellVolume, incoming.TakerSellVolume))
}

func (m *Manager) updateBacklogHW() {
	backlog := countToUint64(m.queue.Len()) + countToUint64(m.queue.PendingLen())
	for {
		current := m.backlogHW.Load()
		if backlog <= current {
			return
		}
		if m.backlogHW.CompareAndSwap(current, backlog) {
			return
		}
	}
}
