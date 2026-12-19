package questdb

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/marxms/go-whale/internal/candle"
	logger "github.com/marxms/go-whale/internal/platform/logging"
)

// candleEntry holds a closed candle with its routing metadata.
type candleEntry struct {
	Exchange   string
	MarketType string
	Symbol     string
	Timeframe  string
	Candle     candle.Candle
	// Only blocking historical writes may be compared with an applied cold row.
	coldNoopCandidate bool
	// The original candle remains here until its DAY is confirmed. This flag is
	// reversible if another writer advances the candle WAL before submission.
	coldNoopSkip bool
}

type admissionTimer interface {
	C() <-chan time.Time
	Stop() bool
}

type admissionClock interface {
	Now() time.Time
	NewTimer(time.Duration) admissionTimer
}

type (
	realAdmissionClock struct{}
	realAdmissionTimer struct{ *time.Timer }
)

func (realAdmissionClock) Now() time.Time { return time.Now() }
func (realAdmissionClock) NewTimer(d time.Duration) admissionTimer {
	return realAdmissionTimer{time.NewTimer(d)}
}
func (t realAdmissionTimer) C() <-chan time.Time { return t.Timer.C }

// PipelineStats exposes operational metrics for the QuestDB pipeline.
type PipelineStats struct {
	Flushed        int64  `json:"flushed"`
	Dropped        int64  `json:"dropped"`
	Pending        int    `json:"pending"`
	Errors         int64  `json:"errors"`
	Retried        int64  `json:"retried"`
	RetryLen       int    `json:"retry_queue_len"`
	Blocked        bool   `json:"blocked"`
	BlockedPhase   string `json:"blocked_phase,omitempty"`
	PendingDays    int    `json:"pending_days"`
	Quarantined    int    `json:"quarantined_days"`
	QuarantineRows int    `json:"quarantine_rows"`
}

const (
	coldFenceRetryBase = 10 * time.Second
	coldFenceRetryCap  = 120 * time.Second

	coldDayPhaseComplete = "COMPLETE"
	coldDayResultSuccess = "success"
	coldDayResultFence   = "fence"
)

// fenceRetryDelay maps consecutive DAY fences to a bounded, jittered retry wait:
// base, 2x, 4x, 6x, then maxDelay, with ±25% jitter, never exceeding maxDelay.
func fenceRetryDelay(streak int, base, maxDelay time.Duration, seed int64) time.Duration {
	if streak <= 0 {
		return 0
	}
	if base <= 0 {
		base = coldFenceRetryBase
	}
	if maxDelay <= 0 {
		maxDelay = coldFenceRetryCap
	}
	if base > maxDelay {
		base = maxDelay
	}
	var delay time.Duration
	switch streak {
	case 1:
		delay = base
	case 2:
		delay = 2 * base
	case 3:
		delay = 4 * base
	case 4:
		delay = 6 * base
	default:
		delay = maxDelay
	}
	if delay > maxDelay {
		delay = maxDelay
	}
	span := int64(delay / 4)
	if span > 0 {
		mod := seed % (2 * span)
		if mod < 0 {
			mod = -mod
		}
		delay = delay - time.Duration(span) + time.Duration(mod)
		if delay < 0 {
			delay = 0
		}
		if delay > maxDelay {
			delay = maxDelay
		}
	}
	return delay
}

// Pipeline accumulates closed candles and flushes them to QuestDB in batches.
// Enqueue is non-blocking: if the buffer is full, candles are dropped (never block trade processing).
type Pipeline struct {
	log       *slog.Logger
	store     candle.ColdStore
	buffer    chan candleEntry
	batchSize int
	interval  time.Duration
	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup

	// Pending work remains owned by the single flush loop until its DAY is applied.
	// RAM ownership is unchanged: this is not a durable outbox.
	pendingDays  []*coldDayWrite
	stateMu      sync.Mutex
	pendingRows  int
	pendingCount int
	blockedPhase string
	// quarantined retains outcome-uncertain DAYs that will NEVER be resent; the REST repair
	// owns their buckets. It is bounded by coldQuarantineDays. Only the flush loop mutates it.
	quarantined      []*coldDayWrite
	quarantineDays   int
	quarantineRows   int
	changed          chan struct{}
	waiters          int
	stallSince       time.Time
	admissionTimeout time.Duration
	admissionClock   admissionClock
	// WAL target at the last protected no-op decision or confirmed DAY.
	noopExpectedTarget int64
	noopExpected       bool
	// Cooldown after consecutive fences: only delays the next flushWorkerTurn attempt.
	fenceStreak     int
	fenceRetryAt    time.Time
	fenceJitterSeed int64
	fenceRetryBase  time.Duration
	fenceRetryCap   time.Duration

	flushed atomic.Int64
	dropped atomic.Int64
	errors  atomic.Int64
	retried atomic.Int64
	// lastEnqueueAt is the last instant a closed candle was offered to this pipeline (ms UTC).
	// It separates "nothing is being produced" from "writes are stuck" in cold health.
	lastEnqueueAt atomic.Int64
	// lastFenceAt is the last instant a DAY fence occurred (ms UTC), exposed by /health.
	lastFenceAt atomic.Int64

	// metrics is the injected observability port. Zero value = safe no-op.
	metrics Metrics
}

// SetMetrics injects the observability port. The composition root calls it before Start.
func (p *Pipeline) SetMetrics(m Metrics) { p.metrics = m }

// LastEnqueueAt reports when a closed candle was last offered to the pipeline; zero means no
// candle has been enqueued since construction.
func (p *Pipeline) LastEnqueueAt() time.Time {
	ms := p.lastEnqueueAt.Load()
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

// LastFenceAt reports when the pipeline last fenced a DAY; zero means no fence observed.
func (p *Pipeline) LastFenceAt() time.Time {
	ms := p.lastFenceAt.Load()
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

func (p *Pipeline) recordColdDayFence(phase string, err error) {
	p.lastFenceAt.Store(time.Now().UnixMilli())
	p.metrics.incColdDayFence(phase, coldFenceReason(err))
}

type coldWALPositionReporter interface {
	LastColdWALPosition() (writer, sequencer, ageMs int64, ok bool)
}

// logColdDayFence records which phase consumed the turn budget, how long each stage ran, and
// the newest WAL observation, without issuing I/O after the deadline has already expired.
func (p *Pipeline) logColdDayFence(phase string, day *coldDayWrite, err error, elapsed time.Duration) {
	args := []any{
		"phase", phase,
		"day", time.UnixMilli(day.entries[0].Candle.Timestamp).UTC().Format("2006-01-02"),
		"rows", len(day.entries),
		"remaining_days", len(p.pendingDays),
		"target_known", day.targetKnown,
		"target", day.target,
		"elapsed_ms", elapsed.Milliseconds(),
		"submit_ms", day.submitMs,
		"capture_ms", day.captureMs,
		"apply_ms", day.applyMs,
		"error", err,
	}
	if reporter, ok := p.store.(coldWALPositionReporter); ok {
		if writer, sequencer, ageMs, known := reporter.LastColdWALPosition(); known {
			args = append(args,
				"wal_writer", writer,
				"wal_sequencer", sequencer,
				"wal_observed_age_ms", ageMs)
		}
	}
	logger.OrDiscard(p.log).Error("questdb pipeline: DAY fenced", args...)
}

// coldFenceReason maps a DAY-fence error onto the closed reason vocabulary.
func coldFenceReason(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "other"
	}
}

// NewPipeline creates a pipeline that batches closed candles for cold-store writes.
// bufferCap controls the channel capacity; flushInterval is the maximum delay between flushes.
func NewPipeline(store candle.ColdStore, bufferCap int, flushInterval time.Duration, logs ...*slog.Logger) *Pipeline {
	if bufferCap <= 0 {
		// NOT RETENTION: the capacity of the in-memory channel between the producer and the
		// flush, not the depth of a stored series.
		bufferCap = 16384
	}
	if flushInterval <= 0 {
		flushInterval = 5 * time.Second
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &Pipeline{
		log:    logger.OrDiscard(logs...),
		store:  store,
		buffer: make(chan candleEntry, bufferCap),
		// Keep series aggregated while the DAY boundary limits non-preemptible WAL work.
		// The interval bounds collection latency, not the database's apply duration.
		batchSize:        8192,
		interval:         flushInterval,
		ctx:              ctx,
		cancel:           cancel,
		changed:          make(chan struct{}),
		admissionTimeout: 30 * time.Second,
		admissionClock:   realAdmissionClock{},
		fenceJitterSeed:  time.Now().UnixNano(),
		fenceRetryBase:   coldFenceRetryBase,
		fenceRetryCap:    coldFenceRetryCap,
	}
}

func (p *Pipeline) nextFenceRetry(streak int) time.Duration {
	return fenceRetryDelay(streak, p.fenceRetryBase, p.fenceRetryCap, p.fenceJitterSeed+int64(streak))
}

// recordFenceError increments the consecutive-fence streak and arms the retry cooldown.
func (p *Pipeline) recordFenceError() {
	p.stateMu.Lock()
	defer p.stateMu.Unlock()
	p.fenceStreak++
	p.fenceRetryAt = time.Now().Add(p.nextFenceRetry(p.fenceStreak))
}

// fenceCooldown reports whether the cooldown is active and when it ends.
func (p *Pipeline) fenceCooldown(now time.Time) (active bool, retryAt time.Time) {
	p.stateMu.Lock()
	defer p.stateMu.Unlock()
	if p.fenceRetryAt.IsZero() {
		return false, time.Time{}
	}
	return now.Before(p.fenceRetryAt), p.fenceRetryAt
}

func (p *Pipeline) resetFenceBackoff() {
	p.stateMu.Lock()
	defer p.stateMu.Unlock()
	p.fenceStreak = 0
	p.fenceRetryAt = time.Time{}
}

func (p *Pipeline) fenceSnapshot() (streak int, retryAt time.Time) {
	p.stateMu.Lock()
	defer p.stateMu.Unlock()
	return p.fenceStreak, p.fenceRetryAt
}

// ColdID identifies the closed candle an Enqueue refused, so the caller can mark it and
// schedule a targeted repair without opening a second cold writer.
type ColdID struct {
	Exchange   string
	MarketType string
	Symbol     string
	Timeframe  string
	Timestamp  int64
}

// Enqueue adds a closed candle to the pipeline buffer and reports whether it was admitted.
// Non-blocking: if the buffer is full, the candle is refused and its identity returned so the
// caller can mark it not-durable; the drop is counted and the first one logged.
func (p *Pipeline) Enqueue(exchange, marketType, symbol, timeframe string, c candle.Candle) (bool, ColdID) {
	p.lastEnqueueAt.Store(time.Now().UnixMilli())
	entry := candleEntry{
		Exchange:   exchange,
		MarketType: marketType,
		Symbol:     symbol,
		Timeframe:  timeframe,
		Candle:     c,
	}
	id := ColdID{
		Exchange:   exchange,
		MarketType: marketType,
		Symbol:     symbol,
		Timeframe:  timeframe,
		Timestamp:  c.Timestamp,
	}

	select {
	case p.buffer <- entry:
		return true, id
	default:
		dropped := p.dropped.Add(1)
		p.metrics.incColdPipelineDropped(exchange, marketType)
		if dropped%100 == 1 {
			logger.OrDiscard(p.log).Warn("questdb pipeline: buffer full; dropped candle",
				"exchange", exchange,
				"market_type", marketType,
				"symbol", symbol,
				"timeframe", timeframe,
				"total_dropped", dropped)
		}
		return false, id
	}
}

// EnqueueClosedBlocking adds a CLOSED candle to the pipeline buffer, BLOCKING with
// backpressure until there is room (or ctx / pipeline shutdown). Used by the seed /
// backfill path — which runs in a worker and may block — so a mass re-add cannot
// silently DROP the authoritative closed candles the non-blocking Enqueue would. All
// cold writes still serialize through the single flush loop (single-writer invariant).
func (p *Pipeline) EnqueueClosedBlocking(ctx context.Context, exchange, marketType, symbol, timeframe string, c candle.Candle) error {
	entry := candleEntry{
		Exchange:          exchange,
		MarketType:        marketType,
		Symbol:            symbol,
		Timeframe:         timeframe,
		Candle:            c,
		coldNoopCandidate: true,
	}
	registered := false
	defer func() {
		if !registered {
			return
		}
		p.stateMu.Lock()
		p.waiters--
		if p.waiters == 0 {
			p.stallSince = time.Time{}
		}
		p.stateMu.Unlock()
	}()
	for {
		p.stateMu.Lock()
		if err := ctx.Err(); err != nil {
			p.stateMu.Unlock()
			return err
		}
		if err := p.ctx.Err(); err != nil {
			p.stateMu.Unlock()
			return err
		}
		if p.blockedPhase != "" {
			phase := p.blockedPhase
			p.stateMu.Unlock()
			return fmt.Errorf("cold pipeline fenced: %s", phase)
		}
		now := p.admissionClock.Now()
		if !p.stallSince.IsZero() && now.Sub(p.stallSince) >= p.admissionTimeout {
			p.stateMu.Unlock()
			return fmt.Errorf("cold pipeline admission made no confirmed progress: %w", context.DeadlineExceeded)
		}
		select {
		case p.buffer <- entry:
			p.stateMu.Unlock()
			return nil
		default:
		}
		if p.stallSince.IsZero() {
			p.stallSince = now
		}
		if !registered {
			p.waiters++
			registered = true
		}
		remaining := p.admissionTimeout - now.Sub(p.stallSince)
		changed := p.changed
		timer := p.admissionClock.NewTimer(remaining)
		p.stateMu.Unlock()
		select {
		case <-ctx.Done():
		case <-p.ctx.Done():
		case <-changed:
		case <-timer.C():
		}
		if !timer.Stop() {
			select {
			case <-timer.C():
			default:
			}
		}
	}
}

// signalLocked wakes admission waiters without storing candle payloads.
func (p *Pipeline) signalLocked() {
	if p.waiters == 0 {
		return
	}
	close(p.changed)
	p.changed = make(chan struct{})
}

func (p *Pipeline) signalCapacity() {
	p.stateMu.Lock()
	p.signalLocked()
	p.stateMu.Unlock()
}

func (p *Pipeline) confirmedProgressLocked() {
	if !p.stallSince.IsZero() {
		now := p.admissionClock.Now()
		// A confirmation cannot revive a wait that has already expired.
		if now.Sub(p.stallSince) < p.admissionTimeout {
			if len(p.pendingDays) == 0 && len(p.buffer) == 0 {
				p.stallSince = time.Time{}
			} else {
				p.stallSince = now
			}
		}
	}
	p.signalLocked()
}

// Start launches the background goroutine that drains the buffer and flushes batches.
func (p *Pipeline) Start() {
	p.wg.Add(1)
	go p.flushLoop()
	logger.OrDiscard(p.log).Info("questdb pipeline started",
		"batch_size", p.batchSize, "flush_interval", p.interval, "buffer_cap", cap(p.buffer))
}

// Stop cancels the pipeline context, waits for the flush goroutine, and flushes remaining
// entries. ctx bounds that final flush; shutdown passes a detached context so the drain gets
// its full deadline even though the stream context is already canceled.
func (p *Pipeline) Stop(ctx context.Context) {
	p.stateMu.Lock()
	p.cancel()
	p.signalLocked()
	p.stateMu.Unlock()
	p.wg.Wait()

	// The loop owns all unconfirmed work. Stop may make one bounded visibility
	// attempt, but must not replay an acknowledged or outcome-uncertain DAY.
	remaining := p.drain()
	if len(remaining) > 0 || p.retryLen() > 0 {
		flushCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		p.flushBatchesWithContext(flushCtx, remaining)
		cancel()
	}
	retryQueued := p.retryLen()
	stats := p.Stats()
	logger.OrDiscard(p.log).Info("questdb pipeline stopped",
		"flushed", p.flushed.Load(),
		"dropped", p.dropped.Load(),
		"errors", p.errors.Load(),
		"retried", p.retried.Load(),
		"retry_queued", retryQueued,
		"quarantined_days", stats.Quarantined,
		"quarantine_rows", stats.QuarantineRows)
	if retryQueued > 0 {
		logger.OrDiscard(p.log).Error("questdb pipeline shutdown left candles unconfirmed in the cold tier",
			"unconfirmed", retryQueued, "phase", stats.BlockedPhase)
	}
	if stats.Quarantined > 0 {
		logger.OrDiscard(p.log).Error("questdb pipeline shutdown left quarantined DAYs; the REST repair owns their buckets",
			"quarantined_days", stats.Quarantined, "rows", stats.QuarantineRows)
	}
}

// retryLen includes the unconfirmed DAY and its unsent tail, never a confirmed prefix.
// Quarantined DAYs are excluded on purpose: they are never retried, and Stats reports them
// separately so an operator can reconcile them through the REST repair.
func (p *Pipeline) retryLen() int {
	p.stateMu.Lock()
	defer p.stateMu.Unlock()
	return p.pendingRows
}

// Stats returns a snapshot of pipeline metrics.
func (p *Pipeline) Stats() PipelineStats {
	p.stateMu.Lock()
	defer p.stateMu.Unlock()
	return PipelineStats{
		Flushed:        p.flushed.Load(),
		Dropped:        p.dropped.Load(),
		Pending:        len(p.buffer),
		Errors:         p.errors.Load(),
		Retried:        p.retried.Load(),
		RetryLen:       p.pendingRows,
		Blocked:        p.blockedPhase != "",
		BlockedPhase:   p.blockedPhase,
		PendingDays:    p.pendingCount,
		Quarantined:    p.quarantineDays,
		QuarantineRows: p.quarantineRows,
	}
}

// flushLoop runs in a goroutine, accumulating entries and flushing on batchSize or timer.
func (p *Pipeline) flushLoop() {
	defer p.wg.Done()

	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	batch := make([]candleEntry, 0, p.batchSize)
	continueImmediately := false

	for {
		// Do not consume more channel capacity while an unconfirmed DAY is fenced.
		// In particular a timer resumes CAPTURE/APPLY, never replays an acknowledged DAY.
		if len(p.pendingDays) > 0 {
			cooldown, retryAt := p.fenceCooldown(time.Now())
			if continueImmediately && !cooldown {
				select {
				case <-p.ctx.Done():
					return
				default:
				}
				continueImmediately = p.flushWorkerTurn(nil)
				continue
			}
			continueImmediately = false
			if cooldown {
				timer := time.NewTimer(time.Until(retryAt))
				select {
				case <-p.ctx.Done():
					timer.Stop()
					p.pendingDays = appendDayWrites(p.pendingDays, batch)
					return
				case <-timer.C:
				}
				timer.Stop()
				continueImmediately = p.flushWorkerTurn(nil)
				continue
			}
			if !retryAt.IsZero() {
				// Cooldown elapsed while the loop was busy: retry now rather than wait a tick.
				continueImmediately = p.flushWorkerTurn(nil)
				continue
			}
			select {
			case <-p.ctx.Done():
				p.pendingDays = appendDayWrites(p.pendingDays, batch)
				return
			case <-ticker.C:
				continueImmediately = p.flushWorkerTurn(nil)
			}
			continue
		}
		select {
		case <-p.ctx.Done():
			// Stop owns the single final bounded flush after this goroutine exits.
			p.pendingDays = appendDayWrites(p.pendingDays, batch)
			p.publishPending("")
			return

		case entry := <-p.buffer:
			p.signalCapacity()
			batch = append(batch, entry)
			if len(batch) >= p.batchSize {
				continueImmediately = p.flushWorkerTurn(batch)
				batch = batch[:0]
				ticker.Reset(p.interval)
			}

		case <-ticker.C:
			if len(batch) > 0 {
				continueImmediately = p.flushWorkerTurn(batch)
				batch = batch[:0]
			}
		}
	}
}

// drain reads all remaining entries from the buffer channel without blocking.
func (p *Pipeline) drain() []candleEntry {
	var entries []candleEntry
	for {
		select {
		case e := <-p.buffer:
			entries = append(entries, e)
		default:
			return entries
		}
	}
}

// coldDayWrite is a submission and its fixed apply target. A lost ACK has no
// automatic replay: DEDUP cannot prevent an old retry overwriting a newer revision.
type coldDayWrite struct {
	entries      []candleEntry
	acknowledged bool
	target       int64
	targetKnown  bool
	uncertain    bool
	// Durations of this attempt's phases (ms), recorded for the DAY-fence log only.
	submitMs  int64
	captureMs int64
	applyMs   int64
}

// coldQuarantineDays bounds the quarantine list. A quarantined DAY is never resent: the REST
// repair reconstructs its buckets from the hot tier. The list exists only so the loss stays
// visible in Stats while the tier keeps working; oldest payloads are dropped past the bound so
// a long repair window cannot grow memory without limit.
const coldQuarantineDays = 4

// appendDayWrites partitions AFTER the sweep has recombined keys. Equal row identities
// keep admission order. Dates before the Unix epoch use UTC calendar days as well.
func appendDayWrites(existing []*coldDayWrite, entries []candleEntry) []*coldDayWrite {
	byDay := make(map[int64][]candleEntry)
	for _, entry := range entries {
		day := time.UnixMilli(entry.Candle.Timestamp).UTC().Truncate(24 * time.Hour).UnixMilli()
		byDay[day] = append(byDay[day], entry)
	}
	days := make([]int64, 0, len(byDay))
	for day := range byDay {
		days = append(days, day)
	}
	sort.Slice(days, func(i, j int) bool { return days[i] < days[j] })
	// Shutdown can hand off the collected batch before draining the channel.
	// Consolidate only unsent DAYs; an ACKed or uncertain request is immutable.
	mergeable := make(map[int64]int)
	for i, write := range existing {
		if !write.acknowledged && !write.uncertain {
			day := time.UnixMilli(write.entries[0].Candle.Timestamp).UTC().Truncate(24 * time.Hour).UnixMilli()
			mergeable[day] = i
		}
	}
	for _, day := range days {
		if i, ok := mergeable[day]; ok {
			existing[i].entries = append(existing[i].entries, byDay[day]...)
		} else {
			existing = append(existing, &coldDayWrite{entries: byDay[day]})
		}
	}
	return existing
}

func (p *Pipeline) publishPending(phase string) {
	p.publishPendingWithProgress(phase, false)
}

func (p *Pipeline) publishPendingWithProgress(phase string, confirmed bool) {
	rows := 0
	for _, day := range p.pendingDays {
		rows += len(day.entries)
	}
	p.stateMu.Lock()
	p.pendingRows = rows
	p.pendingCount = len(p.pendingDays)
	p.blockedPhase = phase
	if confirmed {
		p.confirmedProgressLocked()
	} else {
		p.signalLocked()
	}
	quarantineDays, quarantineRows := p.quarantineDays, p.quarantineRows
	p.stateMu.Unlock()
	blocked := float64(0)
	if phase != "" {
		blocked = 1
	}
	p.metrics.setColdPipelineBlocked(blocked)
	p.metrics.setColdPipelinePendingRows(float64(rows))
	// Republished on every transition, including the one that clears the phase: a quarantined
	// DAY has left the retry path for good, so this gauge is what keeps the loss visible.
	p.metrics.setColdPipelineQuarantined(float64(quarantineDays), float64(quarantineRows))
}

// quarantineHead removes the head DAY from the retry path and records it for visibility. A
// quarantined DAY is NEVER resent: the REST repair owns its buckets. The flush loop is the only
// caller, so the slice itself needs no lock; the counters Stats exposes do.
func (p *Pipeline) quarantineHead() *coldDayWrite {
	day := p.pendingDays[0]
	p.pendingDays[0] = nil
	p.pendingDays = p.pendingDays[1:]

	p.stateMu.Lock()
	p.quarantined = append(p.quarantined, day)
	if len(p.quarantined) > coldQuarantineDays {
		// Oldest first: the newest loss is the one an operator is most likely to reconcile.
		p.quarantined[0] = nil
		p.quarantined = p.quarantined[1:]
	}
	rows := 0
	for _, held := range p.quarantined {
		rows += len(held.entries)
	}
	p.quarantineDays = len(p.quarantined)
	p.quarantineRows = rows
	days, heldRows := p.quarantineDays, p.quarantineRows
	p.stateMu.Unlock()
	// The DAY leaves the retry path here, and cold_pipeline_blocked is about to return to 0.
	// Publishing at the moment of the loss is what makes the loss outlive that transition.
	p.metrics.setColdPipelineQuarantined(float64(days), float64(heldRows))
	return day
}

// A worker turn confirms at most one DAY, including a retained predecessor.
// Only successful progress permits an immediate next turn with a fresh budget.
func (p *Pipeline) flushWorkerTurn(entries []candleEntry) bool {
	ctx, cancel := context.WithTimeout(p.ctx, 30*time.Second)
	defer cancel()
	turnStarted := time.Now()
	var held *Store
	if len(entries) > 0 && len(p.pendingDays) == 0 {
		p.noopExpected = false
		if q, ok := p.store.(*Store); ok {
			var release func()
			var marked int
			entries, release, p.noopExpectedTarget, marked = q.filterNewColdBatch(ctx, entries)
			if release != nil {
				held = q
				defer release() // the same permit covers comparison and first DAY apply
				p.noopExpected = marked > 0
			}
		}
	}
	p.pendingDays = appendDayWrites(p.pendingDays, entries)
	p.publishPending(p.Stats().BlockedPhase)
	if len(p.pendingDays) == 0 {
		return false
	}
	day := p.pendingDays[0]
	if day.uncertain {
		// An outcome-uncertain DAY can never be replayed, but it must not stop the tier behind
		// it either: leaving it at the head froze the flush loop and every admission behind it.
		p.quarantineHead()
		p.publishPending("QUARANTINE")
		logger.OrDiscard(p.log).Error("questdb pipeline: DAY quarantined; it will not be resent",
			"day", time.UnixMilli(day.entries[0].Candle.Timestamp).UTC().Format("2006-01-02"),
			"rows", len(day.entries),
			"quarantined_days", p.Stats().Quarantined,
			"remaining_days", len(p.pendingDays))
		if len(p.pendingDays) == 0 {
			// Quarantine is not a fence: clear the phase so the channel keeps being drained.
			p.publishPendingWithProgress("", true)
		}
		return true
	}
	if held == nil && p.noopExpected {
		if q, ok := p.store.(*Store); ok {
			release, err := q.acquireCandleDayPermit(ctx)
			if err != nil {
				p.restoreUnsentNoops()
			} else {
				held = q
				defer release()
				// An ACKed DAY is immutable: its omitted rows were already
				// linearized under the prior permit. A pre-send failure is not.
				if q.pendingPlan != nil && (q.pendingPlan.current() != day || !day.acknowledged) {
					p.restoreUnsentNoops()
				} else if !day.acknowledged {
					position, err := q.readColdWALPosition(ctx)
					if err != nil || position.writer != p.noopExpectedTarget || position.sequencer != p.noopExpectedTarget || ctx.Err() != nil {
						p.restoreUnsentNoops()
					}
				}
			}
		} else {
			p.restoreUnsentNoops()
		}
	}
	noopRows := countColdNoopRows(day)
	if noopRows == len(day.entries) {
		if held == nil || ctx.Err() != nil || day.acknowledged {
			p.restoreUnsentNoops()
		} else {
			// A fully identical DAY has no ILP submission or false ACK. Its
			// applied-row proof was read under the same permit, and migration
			// cannot interleave before this confirmation.
			p.metrics.addColdSeedNoopRows(float64(noopRows))
			p.pendingDays[0] = nil
			p.pendingDays = p.pendingDays[1:]
			if !p.hasPendingNoops() {
				p.noopExpected = false
			}
			p.resetFenceBackoff()
			p.metrics.incColdDayAttempt(coldDayPhaseComplete, coldDayResultSuccess)
			p.publishPendingWithProgress("", true)
			return true
		}
		noopRows = 0
	}
	day.submitMs, day.captureMs, day.applyMs = 0, 0, 0
	plan := &coldDayPlan{days: []*coldDayWrite{day}}
	var phase string
	var err error
	if held != nil {
		phase, err = held.applyColdPlanLimitHeld(ctx, plan, true)
	} else {
		phase, err = applyColdPlanStep(ctx, p.store, plan)
	}
	if err != nil {
		p.errors.Add(1)
		p.retried.Add(int64(len(day.entries)))
		p.publishPending(phase)
		p.recordColdDayFence(phase, err)
		p.logColdDayFence(phase, day, err, time.Since(turnStarted))
		p.recordFenceError()
		p.metrics.incColdDayAttempt(phase, coldDayResultFence)
		return false
	}
	p.resetFenceBackoff()
	p.metrics.incColdDayAttempt(coldDayPhaseComplete, coldDayResultSuccess)
	if plan.current() == nil {
		p.flushed.Add(int64(len(day.entries) - noopRows))
		if noopRows > 0 {
			p.metrics.addColdSeedNoopRows(float64(noopRows))
		}
		p.pendingDays[0] = nil
		p.pendingDays = p.pendingDays[1:]
		if p.hasPendingNoops() {
			p.noopExpectedTarget = day.target
			p.noopExpected = day.targetKnown
			if !day.targetKnown {
				p.restoreUnsentNoops()
			}
		} else {
			p.noopExpected = false
		}
	}
	p.publishPendingWithProgress("", true)
	return true
}

func countColdNoopRows(day *coldDayWrite) int {
	count := 0
	for _, entry := range day.entries {
		if entry.coldNoopSkip {
			count++
		}
	}
	return count
}

func (p *Pipeline) hasPendingNoops() bool {
	for _, day := range p.pendingDays {
		if countColdNoopRows(day) > 0 {
			return true
		}
	}
	return false
}

// Keep the original candles in every unsent DAY. An ACKed or uncertain DAY
// cannot be replayed; its no-op decision was already linearized under a permit.
func (p *Pipeline) restoreUnsentNoops() {
	for _, day := range p.pendingDays {
		if day.acknowledged || day.uncertain {
			continue
		}
		for i := range day.entries {
			day.entries[i].coldNoopSkip = false
		}
	}
	p.noopExpected = false
}

// One budget covers the WHOLE sweep. Shutdown supplies its own single bounded
// attempt after canceling the normal one; acknowledgement and target survive both.
func (p *Pipeline) flushBatchesWithContext(ctx context.Context, entries []candleEntry) {
	// This path is used by shutdown and migration tests, outside the protected
	// new-batch turn. Preserve every unsubmitted candle for its final attempt.
	p.restoreUnsentNoops()
	for i := range entries {
		entries[i].coldNoopSkip = false
	}
	p.pendingDays = appendDayWrites(p.pendingDays, entries)
	// A retry in progress retains the previous error until visibility is confirmed.
	p.publishPending(p.Stats().BlockedPhase)
	quarantined := false
	for len(p.pendingDays) > 0 {
		day := p.pendingDays[0]
		if day.uncertain {
			// Shutdown must not spend its bounded budget replaying an unknown outcome, nor
			// let it hide the DAYs behind it: quarantine it and try the next one.
			p.quarantineHead()
			quarantined = true
			logger.OrDiscard(p.log).Error("questdb pipeline: DAY quarantined; it will not be resent",
				"day", time.UnixMilli(day.entries[0].Candle.Timestamp).UTC().Format("2006-01-02"),
				"rows", len(day.entries),
				"quarantined_days", p.Stats().Quarantined,
				"remaining_days", len(p.pendingDays))
			p.publishPending("QUARANTINE")
			continue
		}
		day.submitMs, day.captureMs, day.applyMs = 0, 0, 0
		attemptStarted := time.Now()
		phase, err := applyColdDay(ctx, p.store, day)
		if err != nil {
			p.errors.Add(1)
			p.retried.Add(int64(len(day.entries)))
			p.publishPending(phase)
			p.recordColdDayFence(phase, err)
			p.logColdDayFence(phase, day, err, time.Since(attemptStarted))
			p.metrics.incColdDayAttempt(phase, coldDayResultFence)
			return
		}
		p.metrics.incColdDayAttempt(coldDayPhaseComplete, coldDayResultSuccess)
		noopRows := countColdNoopRows(day)
		p.flushed.Add(int64(len(day.entries) - noopRows))
		if noopRows > 0 {
			p.metrics.addColdSeedNoopRows(float64(noopRows))
		}
		// Release only confirmed rows. A later failure must not replay this prefix.
		p.pendingDays[0] = nil
		p.pendingDays = p.pendingDays[1:]
		p.publishPendingWithProgress("", true)
	}
	if quarantined {
		// The quarantine list is not a fence; the final turn reports a clean phase.
		p.publishPendingWithProgress("", true)
	}
}

// coldBatchWriter is the common submission seam of runtime and sole-copy migration.
type coldBatchWriter interface {
	WriteBatches(context.Context, map[candle.SeriesKey][]candle.Candle) error
}

// coldDayPlan owns an existing bounded sweep and its confirmed cursor. Keeping
// the unsent tail is essential for migration's MIN(timestamp) checkpoint.
type coldDayPlan struct {
	days []*coldDayWrite
	next int
}

func (plan *coldDayPlan) current() *coldDayWrite {
	if plan == nil || plan.next >= len(plan.days) {
		return nil
	}
	return plan.days[plan.next]
}

type coldPlanCoordinator interface {
	applyColdPlan(context.Context, *coldDayPlan) (string, error)
}

type coldPlanStepCoordinator interface {
	applyColdPlanStep(context.Context, *coldDayPlan) (string, error)
}

func applyColdPlanStep(ctx context.Context, store coldBatchWriter, plan *coldDayPlan) (string, error) {
	if coordinator, ok := store.(coldPlanStepCoordinator); ok {
		return coordinator.applyColdPlanStep(ctx, plan)
	}
	return applyColdPlanUncoordinatedLimit(ctx, store, plan, true)
}

func applyColdDay(ctx context.Context, store coldBatchWriter, day *coldDayWrite) (string, error) {
	return applyColdPlan(ctx, store, &coldDayPlan{days: []*coldDayWrite{day}})
}

func applyColdPlan(ctx context.Context, store coldBatchWriter, plan *coldDayPlan) (string, error) {
	if coordinator, ok := store.(coldPlanCoordinator); ok {
		return coordinator.applyColdPlan(ctx, plan)
	}
	return applyColdPlanUncoordinated(ctx, store, plan)
}

func applyColdPlanUncoordinated(ctx context.Context, store coldBatchWriter, plan *coldDayPlan) (string, error) {
	return applyColdPlanUncoordinatedLimit(ctx, store, plan, false)
}

func applyColdPlanUncoordinatedLimit(ctx context.Context, store coldBatchWriter, plan *coldDayPlan, oneDay bool) (string, error) {
	for plan.current() != nil {
		phase, err := applyColdDayUncoordinated(ctx, store, plan.current())
		if err != nil {
			return phase, err
		}
		plan.days[plan.next] = nil
		plan.next++
		if oneDay {
			break
		}
	}
	return "", nil
}

// applyColdDayUncoordinated is the single DAY/ACK/fixed-target state machine.
// QuestDB adds a shared admission guard around it; synchronous adapters need none.
func applyColdDayUncoordinated(ctx context.Context, store coldBatchWriter, day *coldDayWrite) (string, error) {
	if day.uncertain {
		return "UNCERTAIN", &candle.ColdWriteUncertainError{Err: errors.New("reconciliation required before replay")}
	}
	day.submitMs, day.captureMs, day.applyMs = 0, 0, 0
	barrier, hasBarrier := store.(candle.ColdStoreApplyBarrier)
	phase := "SUBMIT"
	if day.acknowledged {
		phase = "CAPTURE"
	}
	if day.targetKnown {
		phase = "APPLY"
	}
	err := ctx.Err()
	if err == nil && !day.acknowledged {
		groups := make(map[candle.SeriesKey][]candle.Candle)
		for _, entry := range day.entries {
			if entry.coldNoopSkip {
				continue
			}
			key, keyErr := candle.SeriesKeyOf(entry.Exchange, entry.MarketType, entry.Symbol, entry.Timeframe)
			if keyErr != nil {
				return "SUBMIT", fmt.Errorf("cold batch identity %s:%s:%s:%s: %w",
					entry.Exchange, entry.MarketType, entry.Symbol, entry.Timeframe, keyErr)
			}
			groups[key] = append(groups[key], entry.Candle)
		}
		if len(groups) == 0 {
			return "NOOP_UNGUARDED", fmt.Errorf("cold no-op DAY requires a held WAL proof")
		}
		started := time.Now()
		err = store.WriteBatches(ctx, groups)
		day.submitMs = time.Since(started).Milliseconds()
		if err == nil {
			day.acknowledged = true
		} else {
			var uncertain *candle.ColdWriteUncertainError
			if errors.As(err, &uncertain) {
				day.uncertain = true
				phase = "UNCERTAIN"
			}
		}
	}
	if err == nil && hasBarrier {
		phase = "CAPTURE"
		if !day.targetKnown {
			started := time.Now()
			day.target, err = barrier.CaptureApplyTarget(ctx)
			day.captureMs = time.Since(started).Milliseconds()
			day.targetKnown = err == nil
		}
		if err == nil {
			phase = "APPLY"
			started := time.Now()
			err = barrier.WaitApplied(ctx, day.target)
			day.applyMs = time.Since(started).Milliseconds()
		}
	}
	return phase, err
}
