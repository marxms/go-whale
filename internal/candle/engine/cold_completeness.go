package engine

import (
	"context"
	"log/slog"
	"sync"
	"time"

	redisstore "github.com/marxms/go-whale/internal/adapters/outbound/redis"
	"github.com/marxms/go-whale/internal/candle"
	logger "github.com/marxms/go-whale/internal/platform/logging"
)

// Cold-tier DATA-completeness gauges. Low cardinality on purpose: labeled by
// exchange/market_type/timeframe only (NOT per-symbol — that would be unbounded). They
// aggregate across symbols so an alert fires on the scope; the operator drills into the
// offending symbol via the ad-hoc GROUP BY query. Without this signal, a multi-hour hole in the
// cold tier goes unreported.
// coldGapScanner is the cold-store capability the monitor needs (one aggregated query
// per scope). The durable adapter implements it.
type coldGapScanner interface {
	// activeSymbols is optional: nil counts every symbol found in the cold tier, while a
	// non-nil set marks which symbols are still subscribed and therefore expected to keep
	// closing buckets. A symbol outside it still reports INTERIOR gaps, never the tail.
	ScanScopeCompleteness(ctx context.Context, exchange, marketType, timeframe string, activeSymbols map[string]struct{}) (candle.ScopeCompleteness, error)
}

// activeSymbolLister lists currently-subscribed symbols. *redisstore.RedisStore implements it.
type activeSymbolLister interface {
	GetAllActiveSymbols(ctx context.Context) ([]redisstore.SymbolInfo, error)
}

// ColdCompletenessMonitor periodically checks the durable tier for missing buckets per
// (exchange, market_type, symbol, timeframe) and exposes the aggregate as Prometheus
// gauges — closing the monitoring blind spot that let a 20h hole go unreported.
type ColdCompletenessMonitor struct {
	cold     coldGapScanner
	lister   activeSymbolLister
	tfReg    *candle.TimeframeRegistry
	interval time.Duration
	metrics  Metrics
	log      *slog.Logger
	wg       sync.WaitGroup

	// gap turns a detected interior gap into a backfill. The staleness backstop
	// cannot see it: a symbol whose head is current but whose history has a hole
	// is "fresh" by the latest timestamp. Without this, a long outage leaves an
	// interior gap that waits for a human.
	gap            gapEnqueuer
	lastGapEnqueue map[[2]string]time.Time
	now            func() time.Time

	// reconcile rebuilds the last closed marked parent of every derived TF from its children.
	// The scan already walks the active fleet on a 5m cadence, so hosting it here costs no new
	// goroutine and no second enumeration of the subscriptions. It returns how many parents it
	// rebuilt so the pass can log one line instead of one per symbol.
	reconcile func(exchange, marketType, symbol string, nowMs int64) int

	// seeds reports symbols whose initial seed is still in flight. The scan skips only those
	// symbols while the seed runs; the seed completion clears the mark and the next pass
	// enqueues whatever is genuinely missing.
	seeds seedInFlightTracker
	// initialScanDelay lets the boot subscribe path clear stale active symbols and register the
	// fleet before the first completeness pass reads Redis; 0 keeps the immediate first scan
	// used by tests and callers that already control ordering.
	initialScanDelay time.Duration
}

// seedInFlightTracker is the read-only seam the app-owned in-flight seed registry implements.
type seedInFlightTracker interface {
	IsSeeding(exchange, marketType, symbol string) bool
}

// ColdGapEnqueueWindow bounds the backfill a detected interior gap triggers. It covers the
// windows the chart and the analyzer serve, not the whole retention.
//
// It stayed at seven days DELIBERATELY. Fourteen was tried and reverted: it swept the
// pre-seed history of every symbol into one repair queue, and the measured effect was that
// the REAL, current holes (CVC 1083, ENJ 1011) waited hours behind that backlog. The
// pre-window class (a head stopped >7d ago, a live row now) stays visible through the
// aggregate and is a follow-up, not a reason to starve today's repairs.
const ColdGapEnqueueWindow = 7 * 24 * time.Hour

// ColdGapEnqueueCooldown keeps one persistent gap from re-enqueuing the scope on every
// scan while the repair is still running.
const ColdGapEnqueueCooldown = 30 * time.Minute

// gapEnqueuer is the recovery seam the monitor needs. It is declared here, not imported
// from recovery, so the engine does not depend on the recovery package.
type gapEnqueuer interface {
	EnqueueBatch(exchangeID, marketType string, symbols []string, disconnectTime, reconnectTime time.Time)
	// EnqueueBoundedBatch names the window END, so a repair of an old block does not re-read
	// the present tail on every attempt.
	EnqueueBoundedBatch(exchangeID, marketType string, symbols []string, disconnectTime, reconnectTime time.Time)
}

// gapBucketScanner names the EXACT missing buckets. The cold adapter implements it; the
// monitor prefers it over the window batch, because re-fetching a whole window per symbol
// is what flooded the cold pipeline.
type gapBucketScanner interface {
	ScanGapBuckets(ctx context.Context, exchange, marketType, timeframe string, from time.Time, activeSymbols map[string]struct{}) ([]candle.GapBucket, error)
}

// emptyBucketChecker tells the scan which buckets the venue already answered "no data" for.
// *recovery.Manager implements it; a gap covered by it is not enqueued again.
type emptyBucketChecker interface {
	BucketConfirmedEmpty(exchangeID, marketType, symbol, timeframe string, bucketMs int64) bool
}

// targetedGapEnqueuer repairs one closed bucket. *recovery.Manager implements it, and it
// also carries the window batch for the large-block fallback.
type targetedGapEnqueuer interface {
	gapEnqueuer
	EnqueueTargetedBucket(exchangeID, marketType, symbol, timeframe string, bucketOpenTime int64)
}

// SetGapEnqueuer injects the backfill seam. The composition root calls it before Start.
func (m *ColdCompletenessMonitor) SetGapEnqueuer(g gapEnqueuer) { m.gap = g }

// SetDerivedReconciler injects the derived-parent reconciliation seam. The composition root
// calls it before Start; a nil reconciler leaves the scan unchanged.
func (m *ColdCompletenessMonitor) SetDerivedReconciler(fn func(exchange, marketType, symbol string, nowMs int64) int) {
	m.reconcile = fn
}

// SetSeedTracker injects the in-flight seed registry. Composition root only; nil leaves the scan unchanged.
func (m *ColdCompletenessMonitor) SetSeedTracker(tracker seedInFlightTracker) { m.seeds = tracker }

// SetInitialScanDelay delays only the first scan; subsequent scans use the normal interval.
func (m *ColdCompletenessMonitor) SetInitialScanDelay(delay time.Duration) {
	m.initialScanDelay = delay
}

// SetMetrics injects the observability port. The composition root calls it before Start.
func (m *ColdCompletenessMonitor) SetMetrics(metrics Metrics) { m.metrics = metrics }

// NewColdCompletenessMonitor builds the monitor. interval <= 0 defaults to 5m.
func NewColdCompletenessMonitor(cold coldGapScanner, lister activeSymbolLister, tfReg *candle.TimeframeRegistry, interval time.Duration, logs ...*slog.Logger) *ColdCompletenessMonitor {
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	return &ColdCompletenessMonitor{
		cold: cold, lister: lister, tfReg: tfReg, interval: interval,
		log: logger.OrDiscard(logs...), lastGapEnqueue: make(map[[2]string]time.Time), now: time.Now,
	}
}

// Start runs the periodic completeness scan in a goroutine until ctx is canceled.
func (m *ColdCompletenessMonitor) Start(ctx context.Context) {
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		if m.initialScanDelay > 0 {
			timer := time.NewTimer(m.initialScanDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		// Immediate first scan (after the optional boot grace) so the gauges reflect
		// reality without waiting a full interval — no cold-start blind spot after a restart.
		if err := m.scanOnce(ctx); err != nil {
			logger.OrDiscard(m.log).Warn("cold completeness: initial scan failed", "error", err)
		}
		ticker := time.NewTicker(m.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := m.scanOnce(ctx); err != nil {
					logger.OrDiscard(m.log).Warn("cold completeness: scan failed", "error", err)
				}
			}
		}
	}()
}

// Wait blocks until the scan loop has exited. Call it after canceling the context passed
// to Start, before the cold store is closed.
func (m *ColdCompletenessMonitor) Wait() { m.wg.Wait() }

// scanOnce runs one full completeness pass (one aggregated query per scope×timeframe)
// and updates the gauges. A per-scope error is logged and skipped so one bad scope never
// aborts the whole scan.

func (m *ColdCompletenessMonitor) scanOnce(ctx context.Context) error {
	symbols, err := m.lister.GetAllActiveSymbols(ctx)
	if err != nil {
		return err
	}

	// A derived parent's mark is its children's claim. Reconcile the last closed parent of every
	// derived TF before measuring, so a mark whose children were all repaired (or that was
	// imported marked from the durable store at boot) does not keep silencing the decisions that
	// read exactly that bucket.
	if m.reconcile != nil {
		nowMs := m.now().UnixMilli()
		reconciled := 0
		for _, s := range symbols {
			reconciled += m.reconcile(s.Exchange, s.MarketType, s.Symbol, nowMs)
		}
		if reconciled > 0 {
			logger.OrDiscard(m.log).Info("cold completeness: derived parent marks reconciled",
				"parents", reconciled, "symbols", len(symbols))
		}
	}

	// Distinct (exchange, market_type) scopes AND their symbol counts. The count is the
	// denominator the absence check needs; it comes from the list already in hand, so
	// detecting "the cold tier answered with nothing" costs no additional query. The symbol
	// SET rides along: the scan needs it to stop counting the tail of a delisted symbol,
	// which would otherwise report a permanent hole.
	scopeSymbols := make(map[[2]string]int)
	activeByScope := make(map[[2]string]map[string]struct{})
	for _, s := range symbols {
		scope := [2]string{s.Exchange, s.MarketType}
		scopeSymbols[scope]++
		if activeByScope[scope] == nil {
			activeByScope[scope] = make(map[string]struct{})
		}
		activeByScope[scope][s.Symbol] = struct{}{}
	}

	for scope, expected := range scopeSymbols {
		var scopeMissing int64
		// Only the symbols with a measured gap enter the repair, not the whole active set.
		gapSymbols := make(map[string]struct{})
		seedingInScope := 0
		if m.seeds != nil {
			for symbol := range activeByScope[scope] {
				if m.seeds.IsSeeding(scope[0], scope[1], symbol) {
					seedingInScope++
				}
			}
		}
		for _, tf := range m.tfReg.All() {
			res, err := m.cold.ScanScopeCompleteness(ctx, scope[0], scope[1], tf, activeByScope[scope])
			if err != nil {
				logger.OrDiscard(m.log).Warn("cold completeness: scope scan failed",
					"exchange", scope[0], "market_type", scope[1], "timeframe", tf, "error", err)
				continue
			}
			scopeMissing += res.MissingBuckets
			for _, sym := range res.GapSymbols {
				gapSymbols[sym] = struct{}{}
			}
			if seedingInScope == 0 {
				m.metrics.setColdMissingBuckets(scope[0], scope[1], tf, float64(res.MissingBuckets))
				m.metrics.setColdSymbolsWithGaps(scope[0], scope[1], tf, float64(res.SymbolsWithGaps))
			}

			// Clamped at zero rather than allowed to go negative: symbols delisted inside the
			// window can still be counted as present (expected 3, present 4 -> absent 0), and
			// under-reporting absent is safer than reporting a phantom outage.
			m.metrics.setColdSymbolsExpected(scope[0], scope[1], tf, float64(expected))
			absent := expected - res.SymbolsPresent
			if seedingInScope > 0 {
				// Symbols still seeding are excluded from the denominator: their missing rows
				// are expected until the seed ends and clears the mark.
				absent = expected - seedingInScope - res.SymbolsPresent
			}
			if absent < 0 {
				absent = 0
			}
			m.metrics.setColdSymbolsAbsent(scope[0], scope[1], tf, float64(absent))

			// The catastrophic case gets a log line, not just a series — a scope where the
			// cold tier answered for NOT ONE subscribed symbol is legible in logs alone.
			if seedingInScope == 0 && expected > 0 && res.SymbolsPresent == 0 {
				logger.OrDiscard(m.log).Error("cold completeness: cold tier holds no rows for any subscribed symbol; the write path is down",
					"exchange", scope[0],
					"market_type", scope[1],
					"timeframe", tf,
					"expected_symbols", expected,
					"lookback", candle.CompletenessLookback)
			}
		}
		// The exact scan runs even when the aggregate reports nothing: a hole that begins
		// before the metric window is invisible to that window but is a real chart gap.
		if !m.enqueueExactGaps(ctx, scope, activeByScope[scope]) {
			m.enqueueGapBackfill(scope, scopeMissing, gapSymbols)
		}
	}
	return nil
}

// exactGapBatchThreshold is the contiguous-gap size above which a WINDOW batch beats
// per-bucket repairs. A seed cut mid-way leaves a block of thousands of buckets; one
// paginated fetch (2 requests) repairs it, while bucket-by-bucket would spend one REST call
// per bar and starve the budget.
const exactGapBatchThreshold = 100

// enqueueExactGaps repairs the measured buckets one by one. It reports false when the
// capability is absent or the scan failed, so the caller falls back to the window batch.
func (m *ColdCompletenessMonitor) enqueueExactGaps(ctx context.Context, scope [2]string, active map[string]struct{}) bool {
	scanner, ok := m.cold.(gapBucketScanner)
	if !ok {
		return false
	}
	enq, ok := m.gap.(targetedGapEnqueuer)
	if !ok {
		return false
	}
	total := 0
	for _, tf := range m.tfReg.All() {
		// THE REPAIR WINDOW IS NOT THE METRIC WINDOW. The completeness metric floors at 48h
		// so it stays cheap and converges; a hole that started five days ago begins BEFORE
		// that window, so the window opens inside the hole and `lead` can never see its left
		// edge — the scan reports nothing while the chart still shows the gap. Repair scans
		// the 7 days the chart serves (wider only for coarse frames).
		from := m.now().Add(-ColdGapEnqueueWindow)
		if lookback := candle.CompletenessLookbackFor(tf); lookback > ColdGapEnqueueWindow {
			from = m.now().Add(-lookback)
		}
		buckets, err := scanner.ScanGapBuckets(ctx, scope[0], scope[1], tf, from, active)
		if err != nil {
			logger.OrDiscard(m.log).Warn("cold completeness: exact gap scan failed; falling back to the window batch",
				"exchange", scope[0], "market_type", scope[1], "timeframe", tf, "error", err)
			return false
		}
		// A weekend on a tokenized stock (or a halt) is not a hole: the venue already said
		// it has nothing. Skipping the marked buckets stops the every-scan re-enqueue.
		seen := len(buckets)
		if checker, ok := enq.(emptyBucketChecker); ok {
			kept := buckets[:0]
			for _, b := range buckets {
				if !checker.BucketConfirmedEmpty(scope[0], scope[1], b.Symbol, tf, b.Timestamp) {
					kept = append(kept, b)
				}
			}
			buckets = kept
		}
		if m.seeds != nil {
			kept := buckets[:0]
			skipped := 0
			skippedSymbols := make(map[string]struct{}, 4)
			for _, b := range buckets {
				if m.seeds.IsSeeding(scope[0], scope[1], b.Symbol) {
					skipped++
					skippedSymbols[b.Symbol] = struct{}{}
					continue
				}
				kept = append(kept, b)
			}
			buckets = kept
			if skipped > 0 {
				logger.OrDiscard(m.log).Info("cold completeness: seed in-flight skipped",
					"exchange", scope[0], "market_type", scope[1], "timeframe", tf,
					"buckets", skipped, "symbols", len(skippedSymbols))
				m.metrics.addColdSeedInflightSkipped(scope[0], scope[1], tf, float64(skipped))
			}
		}
		// The exact scan is authoritative when it succeeds, so the gauges always count the
		// repairable set — including writing 0 when every reported bucket was filtered out.
		symbols := make(map[string]struct{}, 8)
		for _, b := range buckets {
			symbols[b.Symbol] = struct{}{}
		}
		m.metrics.setColdMissingBuckets(scope[0], scope[1], tf, float64(len(buckets)))
		m.metrics.setColdSymbolsWithGaps(scope[0], scope[1], tf, float64(len(symbols)))
		if len(buckets) == 0 {
			continue
		}
		if seen > len(buckets) || seen > 500 {
			logger.OrDiscard(m.log).Info("cold completeness: exact gap scan",
				"exchange", scope[0], "market_type", scope[1], "timeframe", tf,
				"seen", seen, "filtered", seen-len(buckets), "kept", len(buckets))
		}
		tfMs, _ := candle.ParseTimeframeMs(tf)
		bySymbol := make(map[string][]int64, len(buckets))
		for _, b := range buckets {
			bySymbol[b.Symbol] = append(bySymbol[b.Symbol], b.Timestamp)
		}
		for symbol, stamps := range bySymbol {
			if len(stamps) > exactGapBatchThreshold {
				logger.OrDiscard(m.log).Info("cold completeness: large gap measured",
					"exchange", scope[0], "market_type", scope[1], "timeframe", tf,
					"symbol", symbol, "buckets", len(stamps))
			}
			if len(stamps) <= exactGapBatchThreshold {
				for _, ts := range stamps {
					enq.EnqueueTargetedBucket(scope[0], scope[1], symbol, tf, ts)
				}
				total += len(stamps)
				continue
			}
			// A block this size is a seed that was cut, not a handful of reconnects: one
			// window batch is both cheaper and bounded by the fetch pagination.
			low, high := stamps[0], stamps[0]
			for _, ts := range stamps {
				if ts < low {
					low = ts
				}
				if ts > high {
					high = ts
				}
			}
			enq.EnqueueBoundedBatch(scope[0], scope[1], []string{symbol}, time.UnixMilli(low), time.UnixMilli(high+tfMs))
			total += len(stamps)
		}
	}
	if total > 0 {
		logger.OrDiscard(m.log).Info("cold completeness: exact gap buckets enqueued",
			"exchange", scope[0], "market_type", scope[1], "buckets", total)
	}
	return true
}

// enqueueGapBackfill closes the loop the staleness backstop cannot: a symbol with a
// current head and a hole in its history is fresh by the latest timestamp, so the
// periodic pass never enqueues it. The completeness scan is the only signal that sees
// the interior hole; it becomes a bounded backfill here, with a cooldown so one
// persistent gap does not re-enqueue the scope on every scan while the repair runs.
func (m *ColdCompletenessMonitor) enqueueGapBackfill(scope [2]string, missing int64, gaps map[string]struct{}) {
	if missing <= 0 || m.gap == nil || len(gaps) == 0 {
		return
	}
	now := m.now()
	symbols := make([]string, 0, len(gaps))
	skippedSeeds := 0
	for symbol := range gaps {
		if m.seeds != nil && m.seeds.IsSeeding(scope[0], scope[1], symbol) {
			skippedSeeds++
			continue
		}
		symbols = append(symbols, symbol)
	}
	if skippedSeeds > 0 {
		logger.OrDiscard(m.log).Info("cold completeness: seed in-flight skipped fallback",
			"exchange", scope[0], "market_type", scope[1],
			"symbols", skippedSeeds, "remaining", len(symbols))
	}
	if len(symbols) == 0 {
		return
	}
	if last, ok := m.lastGapEnqueue[scope]; ok && now.Sub(last) < ColdGapEnqueueCooldown {
		return
	}
	m.lastGapEnqueue[scope] = now
	m.gap.EnqueueBatch(scope[0], scope[1], symbols, now.Add(-ColdGapEnqueueWindow), now)
	logger.OrDiscard(m.log).Info("cold completeness: interior gap enqueued for backfill",
		"exchange", scope[0],
		"market_type", scope[1],
		"symbols", len(symbols),
		"missing_buckets", missing,
		"window", ColdGapEnqueueWindow)
}
