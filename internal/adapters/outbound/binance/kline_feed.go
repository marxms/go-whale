package binancesdk

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/marxms/go-whale/internal/adapters/outbound/binancews"
	redisstore "github.com/marxms/go-whale/internal/adapters/outbound/redis"
	"github.com/marxms/go-whale/internal/candle"
	logger "github.com/marxms/go-whale/internal/platform/logging"
	"github.com/marxms/go-whale/internal/platform/netdiag"
)

// KlineFeed carries the venue's OWN candle for every subscribed symbol.
//
// # WHY THIS IS A SEPARATE CONNECTION
//
// The aggTrade path attaches handlers by walking `symbols[off:off+len(slice)]`, which is only
// correct while streams are 1:1 with symbols. Adding a second stream per symbol to that URL
// breaks the mapping, and that loop is the most delicate code in the service — it is what a
// fleet-wide partition drop runs through.
//
// So this dials its own sockets. The cost is a few more connections, well inside Binance's 1024
// streams per connection; the gain is that the path which is stable today is not touched at all,
// and a failure here cannot take ingestion down with it.
//
// # WHY ONE INTERVAL IS ENOUGH
//
// Every timeframe this service publishes (15m, 30m, 1h, 2h, 4h, 1d, 1w) is an exact multiple of
// 5m, and the fold is exact: volume and both taker legs SUM, high is a MAX, low is a MIN, open is
// the first and close is the last. A single @kline_5m per symbol is therefore a sufficient source
// for all eight, and the stream count follows the same rule as @aggTrade rather than multiplying
// by the number of timeframes.
// klineFirstFrameDeadline is how long a started feed may run without a single
// frame before it is treated as a configuration failure. A wrong route or
// stream class never delivers, and redialing it only repeats the outage.
const klineFirstFrameDeadline = 60 * time.Second

// KlineFeed owns one venue kline stream: it subscribes, decodes frames and reports
// per-partition liveness to the ingestion layer.
type KlineFeed struct {
	interval   string
	exchange   string
	marketType string
	onCandle   func(symbol string, c candle.Candle)

	// LIVENESS IS PER PARTITION, BECAUSE A FLEET-WIDE SIGNAL CANNOT SEE HALF THE FLEET DIE.
	//
	// A single atomic on the feed, written by EVERY symbol's handler across every partition, lets
	// one dying partition leave the other refreshing the shared clock every few milliseconds —
	// the watchdog sees a healthy feed forever while ~250 symbols stop producing candles on all
	// eight timeframes. 500 symbols dial as 2 partitions (measured in production: "500 symbols
	// over 2 partition(s)"). Ownership silences the tape for the scope, so there is no second
	// writer to cover for them: they simply go stale, and a stale candle differs from Binance's
	// just as surely as a wrong one.
	//
	// A watchdog fed by that shared clock can only ever fire when EVERY partition dies at once,
	// which is the one case that needs no watchdog to notice.
	//
	// So the clock lives on the partition, and the feed reports the WORST of them.

	// muted holds symbols whose frames must be discarded — see Mute.
	//
	// Copy-on-write behind an atomic pointer, because the read is on the hot path (every frame,
	// every symbol) and the write happens only when periodic discovery deranks something, which is
	// rare. Nil until the first derank, so the common case is one atomic load and nothing else.
	muted atomic.Pointer[map[string]struct{}]

	// Operations serialize membership and publication; Stop cancels before
	// waiting for opMu so an in-flight handshake cannot hold shutdown hostage.
	opMu       sync.Mutex
	ctx        context.Context
	cancel     context.CancelFunc
	membership map[string]*klinePartition
	// terminal covers failures retrying cannot fix, such as a dial that never attached the fleet.
	// Transport faults live on the PARTITION (klinePartition.faults).
	terminal        atomic.Bool
	startedAt       atomic.Int64
	framed          atomic.Bool
	configFaultOnce sync.Once

	mu    sync.Mutex
	parts []*klinePartition
	// nextPartitionID is monotonic and never reused. It identifies ONE live connection for the
	// watchdog and the per-partition metrics; the old dialAt base of 0 made the discovery
	// connection share id 0 with the first Start partition, so the watchdog could remove a sister.
	nextPartitionID atomic.Int64
	metrics         Metrics
	log             *slog.Logger
	// wsBasePath is resolved at construction; tests may override it.
	wsBasePath string
	// netdiag correlates this feed's disconnects with the trade transports.
	netdiag *netdiag.Correlator
}

// SetNetdiag injects the cross-venue disconnect correlator.
func (f *KlineFeed) SetNetdiag(correlator *netdiag.Correlator) { f.netdiag = correlator }

// SetMetrics injects the observability port. It is called by the composition root before
// Start; a zero value remains a safe no-op for tests.
func (f *KlineFeed) SetMetrics(m Metrics) {
	f.metrics = m
	m.setKlineRoute(f.exchange, f.marketType, routeFor(f.exchange, f.marketType, streamClassKline))
	m.initScope(f.exchange, f.marketType)
	if m.KlineInit != nil {
		m.KlineInit(f.exchange, f.marketType)
	}
}

// klinePartition is one combined-stream connection and the symbols riding on it.
//
// lastFrameAt starts at DIAL time rather than zero, which collapses two cases that would
// otherwise need separate handling: a partition that delivered and stopped, and one that never
// delivered at all. Both are "silent since T", and both are equally fatal for the symbols on
// them. It also removes the "never delivered, so do not restart yet" special case that would let
// a partition which failed to produce anything sit dead forever.
type klinePartition struct {
	client      *binancews.Connection
	lastFrameAt atomic.Int64 // ms UTC; initialized to dial time
	symbols     int
	members     []string
	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup

	frames      atomic.Int64
	lastCloseAt atomic.Int64 // ms UTC of the newest CLOSED kline frame
	reconnects  atomic.Int64
	restores    atomic.Int64
	// redials counts partition-scoped redial attempts for this identity (kept across
	// RestartPartition), clarifying /health's reconnects which counts fleet restarts.
	redials atomic.Int64
	// faults counts THIS partition's consecutive transport errors. A feed-global counter let a
	// healthy sister's frames reset it every few milliseconds, so a partition retrying forever was
	// invisible: the restart verdict could only ever describe the fleet.
	faults atomic.Int32
	// faultedAt is when THIS partition's newest terminal transport error was observed (ms UTC).
	// A frame after the fault clears it: the transport proved it recovered.
	faultedAt atomic.Int64

	// lastClose is the evidence of the newest terminal event, retained for /health. It is written
	// once per connection lifetime, after the watcher classifies the cause.
	lastCloseMu          sync.Mutex
	lastCloseCode        int
	lastCloseCause       string
	lastCloseDialAgeMs   int64
	lastCloseStreams     int
	lastCloseSisterAgeMs int64
	lastCloseAtMs        int64
	// firstCause retains the FIRST terminal cause this partition lifetime saw, so repeated
	// restarts cannot overwrite the original failure.
	firstCause     string
	firstCauseAtMs int64
}

// PartitionStat is one connection's contribution to the feed, published so a
// silent partition is visible without reading the process's sockets.
type PartitionStat struct {
	ID           int
	Symbols      int
	Frames       int64
	LastFrameAge time.Duration
	Reconnects   int64
	Restores     int64
	// LastCloseAtMs is when the newest CLOSED kline frame arrived; zero when none has.
	LastCloseAtMs int64
	// SilentSymbols counts the symbols with no producer: all members when the partition is past
	// the silence limit, zero otherwise. Partition granularity is the finest the feed has.
	SilentSymbols int
	// Evidence of the newest terminal event, so a close is attributable per partition.
	LastCloseCode      int
	LastCloseCause     string
	LastCloseDialAge   time.Duration
	LastCloseStreams   int
	LastCloseSisterAge time.Duration
	// HandlerP99BucketMs is the upper bound (ms) of the p99 data-handler duration bucket for this
	// partition's connection; zero before the first frame. A handler slow enough to block the
	// reader turns into unread frames and a pong timeout the socket did not cause.
	HandlerP99BucketMs int64
	// PongRTTP99Ms is the p99 pong round trip (ms) over this partition's bounded ring; zero before
	// the first answered ping.
	PongRTTP99Ms int64
	// Redials counts partition-scoped redial attempts for this identity. Reconnects above is
	// the legacy fleet-restart count and stays unchanged for compatibility.
	Redials int64
	// LastCloseAge is the age of the newest socket-close evidence; zero when none recorded.
	LastCloseAge time.Duration
	// FirstCause/FirstCauseAge preserve the first terminal cause seen on this partition.
	FirstCause    string
	FirstCauseAge time.Duration
}

// Mute discards a symbol's frames and retains the socket while other symbols use it.
//
// # WHY MUTE INSTEAD OF UNSUBSCRIBE
//
// The SDK's combined-stream connection fixes its stream list at dial time, so dropping one symbol
// means redialling the partition — which would drop the frames of every other symbol on it, to
// stop delivering one. That trade is backwards.
//
// # WHY IT IS NEEDED AT ALL
//
// Periodic discovery deranks a symbol by unsubscribing it and purging its engine buffer and Redis
// keys. The venue feed never heard about any of that and keeps pushing its candle, and UpdateCandle
// recreates the buffer on arrival — so the symbol returns from the dead across all eight
// timeframes, minutes after being deliberately removed. Silencing the frame is what makes the
// derank actually stick until the next restart drops the stream for real.
func (f *KlineFeed) Mute(symbols []string) {
	if len(symbols) == 0 {
		return
	}
	f.opMu.Lock()
	defer f.opMu.Unlock()
	f.mu.Lock()

	next := map[string]struct{}{}
	if cur := f.muted.Load(); cur != nil {
		for s := range *cur {
			next[s] = struct{}{}
		}
	}
	for _, s := range symbols {
		next[s] = struct{}{}
	}
	f.muted.Store(&next)
	// Fully muted partitions have no remaining producer to protect. Retire
	// them instead of letting their silent clocks trigger repeated restarts.
	kept := make([]*klinePartition, 0, len(f.parts))
	var retired []*klinePartition
	for _, p := range f.parts {
		active := false
		for _, symbol := range p.members {
			if _, muted := next[symbol]; !muted {
				active = true
				break
			}
		}
		if active {
			kept = append(kept, p)
		} else {
			retired = append(retired, p)
			for _, symbol := range p.members {
				delete(f.membership, symbol)
			}
		}
	}
	f.parts = kept
	f.mu.Unlock()
	closeKlinePartitions(retired)
	f.reportAttached(0, 0)
}

// Unmute clears a symbol's mute. AddSymbols reconciles its transport membership.
//
// # WHY MUTE ALONE WAS A DEFECT
//
// Discovery is a liquidity-ranked top-500 refreshed every six hours, and the margin at the cut is
// around one percent of 24h volume — so symbols cross the boundary in BOTH directions, routinely.
// Mute shipped without this sibling, which made it monotone: a symbol deranked in one cycle and
// re-promoted in a later one was re-subscribed, re-seeded, counted in klineSymbolsAttached and
// logged as attached, while every frame for it was discarded by the handler's first statement.
//
// With ownership silencing the tape for the whole scope, that symbol had NO producer on any of the
// eight timeframes — the exact state AddSymbols exists to prevent, reached through the door added
// to fix a different instance of it. And the watchdog does not rescue it: a discovery cycle packs
// its symbols onto ONE partition, so a genuinely-new symbol on the same connection keeps that
// partition's clock fresh and the feed never looks silent.
func (f *KlineFeed) Unmute(symbols []string) {
	if len(symbols) == 0 {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	cur := f.muted.Load()
	if cur == nil {
		return
	}
	next := map[string]struct{}{}
	for s := range *cur {
		next[s] = struct{}{}
	}
	for _, s := range symbols {
		delete(next, s)
	}
	f.muted.Store(&next)
}

// isMuted reports whether this symbol's frames should be discarded. One atomic load, and nothing
// more in the overwhelmingly common case where nothing has ever been deranked.
func (f *KlineFeed) isMuted(symbol string) bool {
	m := f.muted.Load()
	if m == nil {
		return false
	}
	_, found := (*m)[symbol]
	return found
}

// NewKlineFeed builds a feed that emits one candle per received frame.
//
// onCandle runs inline on each partition's reader, so the sink must be safe for concurrent
// partitions. It is, because it is the engine, whose
// UpdateCandle takes the write lock and orders venue frames by the venue's own clock rather than
// by arrival.
func NewKlineFeed(parent context.Context, exchange, marketType, interval string, onCandle func(symbol string, c candle.Candle), logs ...*slog.Logger) *KlineFeed {
	if interval == "" {
		interval = "5m"
	}
	ctx, cancel := context.WithCancel(parent)
	feed := &KlineFeed{
		interval: interval, exchange: exchange, marketType: marketType, onCandle: onCandle,
		ctx: ctx, cancel: cancel, membership: make(map[string]*klinePartition), log: logger.OrDiscard(logs...),
		wsBasePath: defaultFuturesWSBasePath(),
		netdiag:    netdiag.New(),
	}
	if isTestnetWSBase(feed.wsBasePath) {
		feed.log.Warn("kline feed: Binance futures TESTNET configured; candle volume is NOT production data",
			"ws_base", feed.wsBasePath,
			"override", "GOWHALE_BINANCE_FUTURES_WS_URL")
	}
	return feed
}

// NeedsRestart reports a closed lifecycle or a failure that retrying THIS feed cannot fix, such
// as a dial that never attached the fleet. An ordinary partition fault is NOT one of those: the
// owner redials that partition in place and must never restart the healthy sisters for it.
// Stop is terminal for this instance; the owner must construct a fresh feed.
func (f *KlineFeed) NeedsRestart() bool {
	return f.terminal.Load() || f.ctx.Err() != nil
}

// noteFrame clears the consecutive-fault count: the transport proved it can
// deliver, so an earlier failure must not accumulate toward a restart.
func (f *KlineFeed) noteFrame(p *klinePartition) {
	p.faults.Store(0)
	p.faultedAt.Store(0)
	f.framed.Store(true)
}

// ConfigFault reports a feed that never delivered a frame within the first-frame
// deadline. The owner must alarm; reconnecting cannot fix a wrong route.
func (f *KlineFeed) ConfigFault(now time.Time) bool {
	started := f.startedAt.Load()
	if started == 0 || f.framed.Load() {
		return false
	}
	if now.Sub(time.UnixMilli(started)) < klineFirstFrameDeadline {
		return false
	}
	f.configFaultOnce.Do(func() {
		logger.OrDiscard(f.log).Error("kline feed: no frame within the first-frame deadline; check the route and stream class",
			"exchange", f.exchange,
			"market_type", f.marketType,
			"route", routeFor(f.exchange, f.marketType, streamClassKline),
			"interval", f.interval)
	})
	return true
}

// SecondsSinceLastFrame reports how long the WORST partition has been silent, and whether there
// is any partition to report on.
//
// The worst, not the newest. Averaging or taking the newest is what made a dead partition
// invisible: with 500 symbols on 2 connections, the survivor refreshes a shared clock every few
// milliseconds while the other half of the fleet goes stale. The feed is only as live as its
// quietest connection, because the symbols on that connection have no other producer.
func (f *KlineFeed) SecondsSinceLastFrame() (float64, bool) {
	f.mu.Lock()
	parts := f.parts
	f.mu.Unlock()
	if len(parts) == 0 {
		return 0, false
	}
	now := time.Now().UnixMilli()
	worst := float64(0)
	for _, p := range parts {
		if s := float64(now-p.lastFrameAt.Load()) / 1000; s > worst {
			worst = s
		}
	}
	return worst, true
}

// QuietestPartition reports the silence of the worst partition and how many symbols ride on it,
// so a restart can say what it is actually rescuing.
func (f *KlineFeed) QuietestPartition() (silentSeconds float64, symbols int) {
	f.mu.Lock()
	parts := f.parts
	f.mu.Unlock()
	now := time.Now().UnixMilli()
	for _, p := range parts {
		if s := float64(now-p.lastFrameAt.Load()) / 1000; s > silentSeconds {
			silentSeconds, symbols = s, p.symbols
		}
	}
	return silentSeconds, symbols
}

// PartitionStats reports one row per live partition: its frames, the age of its
// last frame, and how often it was replaced or restored.
func (f *KlineFeed) PartitionStats() []PartitionStat {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := time.Now().UnixMilli()
	out := make([]PartitionStat, 0, len(f.parts))
	for _, part := range f.parts {
		silent := float64(now-part.lastFrameAt.Load())/1000 >= KlineSilenceLimitSeconds
		out = append(out, partitionStatAt(part, now, silent))
	}
	return out
}

func partitionStatAt(part *klinePartition, now int64, silent bool) PartitionStat {
	evidence := part.closeEvidence()
	silentSymbols := 0
	if silent {
		silentSymbols = part.symbols
	}
	return PartitionStat{
		ID:                 part.client.ID,
		Symbols:            part.symbols,
		Frames:             part.frames.Load(),
		LastFrameAge:       time.Duration(now-part.lastFrameAt.Load()) * time.Millisecond,
		Reconnects:         part.reconnects.Load(),
		Restores:           part.restores.Load(),
		LastCloseAtMs:      part.lastCloseAt.Load(),
		SilentSymbols:      silentSymbols,
		LastCloseCode:      evidence.code,
		LastCloseCause:     evidence.cause,
		LastCloseDialAge:   evidence.dialAge,
		LastCloseStreams:   evidence.streams,
		LastCloseSisterAge: evidence.sisterAge,
		HandlerP99BucketMs: part.client.HandlerP99BucketMs(),
		PongRTTP99Ms:       part.client.PongRTTP99Ms(),
		Redials:            part.redials.Load(),
		LastCloseAge:       durationSince(evidence.closeAtMs, now),
		FirstCause:         evidence.firstCause,
		FirstCauseAge:      durationSince(evidence.firstCauseAtMs, now),
	}
}

func durationSince(ms, nowMs int64) time.Duration {
	if ms <= 0 || nowMs <= ms {
		return 0
	}
	return time.Duration(nowMs-ms) * time.Millisecond
}

// partitionCloseEvidence is the retained terminal-event evidence, copied under the lock.
type partitionCloseEvidence struct {
	code           int
	cause          string
	dialAge        time.Duration
	streams        int
	sisterAge      time.Duration
	closeAtMs      int64
	firstCause     string
	firstCauseAtMs int64
}

// closeEvidence copies the retained terminal-event evidence under the partition lock.
func (p *klinePartition) closeEvidence() partitionCloseEvidence {
	p.lastCloseMu.Lock()
	defer p.lastCloseMu.Unlock()
	return partitionCloseEvidence{
		code:           p.lastCloseCode,
		cause:          p.lastCloseCause,
		dialAge:        time.Duration(p.lastCloseDialAgeMs) * time.Millisecond,
		streams:        p.lastCloseStreams,
		sisterAge:      time.Duration(p.lastCloseSisterAgeMs) * time.Millisecond,
		closeAtMs:      p.lastCloseAtMs,
		firstCause:     p.firstCause,
		firstCauseAtMs: p.firstCauseAtMs,
	}
}

// recordClose retains the terminal evidence for /health. The cause prefers the initiator (our own
// shutdown/renewal is never a venue fault) and falls back to the transport classification.
func (p *klinePartition) recordClose(ws *binancews.Connection) {
	evidence := ws.CloseEvidence()
	// The transport classification is the fact; the initiator is the fallback. Preferring the
	// initiator labelled every 1006 as "remote", erasing the distinction between a venue close,
	// an RST and a frame-less drop that /health exists to expose.
	cause := ""
	if term := ws.TerminalError(); term != nil {
		cause = classifyDisconnect(term)
	}
	if cause == "" || cause == disconnectCauseNone {
		cause = evidence.Initiator
	}
	nowMs := time.Now().UnixMilli()
	p.lastCloseMu.Lock()
	p.lastCloseCode = evidence.Code
	p.lastCloseCause = cause
	p.lastCloseDialAgeMs = evidence.DialAge.Milliseconds()
	p.lastCloseStreams = evidence.Streams
	p.lastCloseSisterAgeMs = evidence.SisterLastFrameAge.Milliseconds()
	p.lastCloseAtMs = nowMs
	if p.firstCause == "" && cause != "" && cause != disconnectCauseNone {
		p.firstCause = cause
		p.firstCauseAtMs = nowMs
	}
	p.lastCloseMu.Unlock()
}

// freshestSisterAge is the age of the freshest OTHER partition's last frame. Zero means no
// sister. It is the comparison the close evidence needs to tell a scoped fault from a fleet one.
func (f *KlineFeed) freshestSisterAge(exclude *klinePartition) time.Duration {
	f.mu.Lock()
	parts := append([]*klinePartition(nil), f.parts...)
	f.mu.Unlock()
	now := time.Now().UnixMilli()
	best := int64(-1)
	for _, part := range parts {
		if part == exclude {
			continue
		}
		age := now - part.lastFrameAt.Load()
		if best < 0 || age < best {
			best = age
		}
	}
	if best < 0 {
		return 0
	}
	return time.Duration(best) * time.Millisecond
}

// SilentPartitionCandidate pairs a silent partition's published stat with its members.
type SilentPartitionCandidate struct {
	Stat    PartitionStat
	Members []string
}

// SilentPartitions reports every partition silent past limitSeconds while at least one sister is
// still delivering, oldest first.
//
// It returns nil when nothing is silent, and ALSO when every partition is silent: that is a fleet
// problem, and restarting one partition would leave the rest dead while the next tick restarts
// another one. The distinction is the whole point. Production measured 11 fleet restarts in 6h,
// each marking 500 buckets while only 334 symbols rode the silent connection — the healthy sister
// was closed, its counters reset and its symbols marked for a fault that was not theirs.
//
// All silent partitions are returned, not only the oldest: deciding that the oldest has no recent
// trade must not hide a second silent partition whose symbols are trading.
func (f *KlineFeed) SilentPartitions(limitSeconds float64) []SilentPartitionCandidate {
	f.mu.Lock()
	parts := append([]*klinePartition(nil), f.parts...)
	f.mu.Unlock()
	if len(parts) < 2 {
		return nil
	}
	now := time.Now().UnixMilli()
	fresh := 0
	silent := make([]*klinePartition, 0, len(parts))
	for _, p := range parts {
		if float64(now-p.lastFrameAt.Load())/1000 < limitSeconds {
			fresh++
			continue
		}
		silent = append(silent, p)
	}
	if len(silent) == 0 || fresh == 0 {
		return nil
	}
	sort.SliceStable(silent, func(i, j int) bool {
		return silent[i].lastFrameAt.Load() < silent[j].lastFrameAt.Load()
	})
	out := make([]SilentPartitionCandidate, 0, len(silent))
	for _, p := range silent {
		out = append(out, SilentPartitionCandidate{
			Stat:    partitionStatAt(p, now, true),
			Members: append([]string(nil), p.members...),
		})
	}
	return out
}

// SilentPartition reports the oldest partition that has been silent past limitSeconds while at
// least one sister is still delivering, together with its members.
func (f *KlineFeed) SilentPartition(limitSeconds float64) (PartitionStat, []string, bool) {
	candidates := f.SilentPartitions(limitSeconds)
	if len(candidates) == 0 {
		return PartitionStat{}, nil, false
	}
	return candidates[0].Stat, candidates[0].Members, true
}

// FaultedPartition reports the ONE partition whose transport ended within maxAgeSeconds and has
// not delivered a frame since, while at least one sister has not faulted. Unlike the silence
// watchdog, this reacts to the terminal event itself: the re-dial happens on the next owner tick
// instead of waiting out the 60 s silence limit.
//
// Every partition faulted, or no delivering sister, is a fleet problem: the owner's fleet restart
// handles it, and restarting one partition would leave the rest without a producer.
func (f *KlineFeed) FaultedPartition(maxAgeSeconds float64) (PartitionStat, []string, bool) {
	f.mu.Lock()
	parts := append([]*klinePartition(nil), f.parts...)
	f.mu.Unlock()
	if len(parts) < 2 {
		return PartitionStat{}, nil, false
	}
	now := time.Now().UnixMilli()
	maxAgeMs := int64(maxAgeSeconds * 1000)
	var victim *klinePartition
	delivering := 0
	for _, p := range parts {
		faulted := p.faultedAt.Load()
		// A busy stream closes with its last frame in the SAME millisecond as the terminal
		// error (last_frame_age_ms=0). Strict < made those faults ineligible, so the 332-stream
		// partition fell through to the slow silence path (78–89 s). A frame AFTER the fault
		// clears faultedAt in noteFrame, so <= is safe here.
		if faulted > 0 && now-faulted <= maxAgeMs && p.lastFrameAt.Load() <= faulted {
			if victim == nil || faulted < victim.faultedAt.Load() {
				victim = p
			}
			continue
		}
		delivering++
	}
	if victim == nil || delivering == 0 {
		return PartitionStat{}, nil, false
	}
	evidence := victim.closeEvidence()
	return PartitionStat{
		ID:                 victim.client.ID,
		Symbols:            victim.symbols,
		Frames:             victim.frames.Load(),
		LastFrameAge:       time.Duration(now-victim.lastFrameAt.Load()) * time.Millisecond,
		Reconnects:         victim.reconnects.Load(),
		Restores:           victim.restores.Load(),
		LastCloseAtMs:      victim.lastCloseAt.Load(),
		SilentSymbols:      victim.symbols,
		LastCloseCode:      evidence.code,
		LastCloseCause:     evidence.cause,
		LastCloseDialAge:   evidence.dialAge,
		LastCloseStreams:   evidence.streams,
		LastCloseSisterAge: evidence.sisterAge,
	}, append([]string(nil), victim.members...), true
}

// RestartPartition closes ONE partition and re-dials only its members.
//
// The id identifies ONE live connection and is unique for the life of the feed. The sister keeps
// its connection, its counters and its clock. The victim is matched by the id and removed by
// identity; if two live partitions ever share an id the call refuses instead of guessing, because
// guessing is exactly what removed a sister in production. The first re-dialed partition keeps the victim's id
// (now free); any additional split part gets a fresh id, so no live connection shares an id. On a
// dial failure the victim is kept as the retryable placeholder for that id: the owner retries THIS
// partition later, and no process-wide latch is set.
func (f *KlineFeed) RestartPartition(id int) error {
	f.opMu.Lock()
	defer f.opMu.Unlock()
	if err := f.ctx.Err(); err != nil {
		return err
	}

	f.mu.Lock()
	var victim *klinePartition
	for _, p := range f.parts {
		if p.client == nil || p.client.ID != id {
			continue
		}
		if victim != nil {
			f.mu.Unlock()
			return fmt.Errorf("kline partition id %d is not unique among %d live partitions; refusing to remove the wrong one", id, len(f.parts))
		}
		victim = p
	}
	if victim == nil {
		f.mu.Unlock()
		return fmt.Errorf("kline partition %d is not live", id)
	}
	kept := make([]*klinePartition, 0, len(f.parts)-1)
	for _, p := range f.parts {
		if p != victim {
			kept = append(kept, p)
		}
	}
	f.parts = kept
	members := append([]string(nil), victim.members...)
	for _, symbol := range members {
		if f.membership[symbol] == victim {
			delete(f.membership, symbol)
		}
	}
	f.mu.Unlock()

	closeKlinePartitions([]*klinePartition{victim})
	if len(members) == 0 {
		return nil
	}

	victim.redials.Add(1)
	opened, attached, err := f.dial(members, id)
	if err != nil {
		// The id and its members survive the failed dial so the owner can retry THIS partition
		// instead of latching the whole feed. The victim is already closed; keeping it in the set
		// is what makes the same id live again for RestartPartition.
		f.mu.Lock()
		f.parts = append(f.parts, victim)
		f.mu.Unlock()
		f.registerMembership([]*klinePartition{victim})
		return err
	}
	if len(opened) > 0 {
		// The first replacement keeps the victim's id, so it also inherits the redial count
		// and the first-cause evidence for that identity; split parts start fresh.
		opened[0].redials.Store(victim.redials.Load())
		victim.lastCloseMu.Lock()
		firstCause, firstCauseAt := victim.firstCause, victim.firstCauseAtMs
		victim.lastCloseMu.Unlock()
		opened[0].lastCloseMu.Lock()
		opened[0].firstCause = firstCause
		opened[0].firstCauseAtMs = firstCauseAt
		opened[0].lastCloseMu.Unlock()
	}
	for _, part := range opened {
		part.restores.Store(int64(part.symbols))
	}
	f.registerMembership(opened)
	f.mu.Lock()
	f.parts = append(f.parts, opened...)
	f.mu.Unlock()
	f.reportAttached(attached, len(members))
	return nil
}

// klineStreams maps domain symbols to their kline stream names for this feed's interval.
func (f *KlineFeed) klineStreams(symbols []string) []string {
	out := make([]string, 0, len(symbols))
	for _, sym := range symbols {
		out = append(out, strings.ToLower(strings.ReplaceAll(sym, "/", ""))+"@kline_"+f.interval)
	}
	return out
}

// Start dials the partitions and attaches a handler per symbol.
//
// Partitioning reuses the same budget the aggTrade path uses, because the constraint is a
// property of the connection rather than of the stream type.
func (f *KlineFeed) Start(symbols []string) error {
	f.opMu.Lock()
	defer f.opMu.Unlock()
	if err := f.ctx.Err(); err != nil {
		return err
	}
	f.mu.Lock()
	old := f.parts
	f.parts = nil
	f.mu.Unlock()
	clear(f.membership)
	closeKlinePartitions(old)
	// Old watchers have joined. Any event from this new attempt must remain
	// latched, including one arriving before the full fleet is published.
	f.terminal.Store(false)
	// A FIRST dial is not a reconnect. Reading startedAt AFTER writing it made this always true, so
	// every process start counted its first connection as a recovery and the counter opened at 1 —
	// a feed that never restarted claimed to have recovered from something.
	restarted := f.startedAt.Load() != 0
	f.startedAt.Store(time.Now().UnixMilli())
	f.framed.Store(false)
	f.configFaultOnce = sync.Once{}
	symbols = uniqueKlineSymbols(symbols)
	parts, attached, err := f.dial(symbols, 0)
	if err != nil {
		f.terminal.Store(true)
		f.reportAttached(0, 0)
		return err
	}
	if restarted {
		for _, part := range parts {
			part.reconnects.Add(1)
		}
	}
	f.registerMembership(parts)
	f.mu.Lock()
	f.parts = parts // Start REPLACES the partition set; AddSymbols appends to it.
	f.mu.Unlock()
	f.reportAttached(attached, len(symbols))
	return nil
}

// AddSymbols attaches handlers for symbols discovered after Start.
//
// Without it, periodic discovery creates a scope where ownership has silenced the tape for all
// eight timeframes and the venue feed has never heard of the symbol — so it has NO producer at
// all, permanently, until a restart. That is strictly worse than the two-writer topology this
// design replaced.
//
// New symbols go onto their OWN connection rather than into an existing partition: the SDK's
// combined-stream connection is established with its stream list at dial time, so growing one
// means redialling it, and redialling a live partition to add one symbol would drop the frames of
// every symbol already on it.
func (f *KlineFeed) AddSymbols(symbols []string) error {
	f.opMu.Lock()
	defer f.opMu.Unlock()
	if err := f.ctx.Err(); err != nil {
		return err
	}
	symbols = uniqueKlineSymbols(symbols)
	// Attaching a symbol and silencing it are contradictory instructions, and the mute is the
	// stale one: it was recorded when this symbol was deranked, and discovery has now decided it
	// belongs again. Clearing it here rather than at the caller keeps the pair inseparable — the
	// defect this fixes existed because Mute had a call site and Unmute had none.
	f.Unmute(symbols)
	missing := make([]string, 0, len(symbols))
	for _, symbol := range symbols {
		p, exists := f.membership[symbol]
		if !exists {
			missing = append(missing, symbol)
			continue
		}
		if p.ctx.Err() != nil || p.client == nil || !p.client.Healthy() {
			f.terminal.Store(true)
			return fmt.Errorf("kline symbol %s needs feed restart", symbol)
		}
	}
	parts, attached, err := f.dial(missing, 0)
	if err != nil {
		f.terminal.Store(true)
		f.reportAttached(0, 0)
		return err
	}
	for _, part := range parts {
		part.restores.Store(int64(part.symbols))
	}
	f.registerMembership(parts)
	f.mu.Lock()
	f.parts = append(f.parts, parts...)
	f.mu.Unlock()
	f.reportAttached(attached, len(missing))
	return nil
}

func uniqueKlineSymbols(symbols []string) []string {
	seen := make(map[string]struct{}, len(symbols))
	out := make([]string, 0, len(symbols))
	for _, symbol := range symbols {
		symbol = strings.ToUpper(symbol)
		if _, exists := seen[symbol]; !exists {
			seen[symbol] = struct{}{}
			out = append(out, symbol)
		}
	}
	return out
}

// Caller holds opMu; only fully opened attempts publish membership.
func (f *KlineFeed) registerMembership(parts []*klinePartition) {
	for _, p := range parts {
		for _, symbol := range p.members {
			f.membership[symbol] = p
		}
	}
}

// dial opens the partitions for these symbols and attaches a handler to each, WITHOUT deciding
// what happens to the resulting connections — Start replaces, AddSymbols appends.
//
// Sharing one receiver is what lets membership and the mute set live on one feed. A second
// KlineFeed would carry its own liveness clock (papered over by a wrapping callback) and, once
// symbols could be deranked, its own mute set — so muting a symbol on the real feed would
// silently fail to reach any symbol discovery had added. Sharing one receiver removes the class
// rather than patching this instance of it.
func (f *KlineFeed) dial(symbols []string, preferredID int) ([]*klinePartition, int, error) {
	if len(symbols) == 0 {
		return nil, 0, nil
	}
	streams := f.klineStreams(symbols)
	parts := partitionKlineStreams(streams)

	opened := make([]*klinePartition, 0, len(parts))
	attached := 0
	off := 0
	for i, slice := range parts {
		id := f.newPartitionID()
		if i == 0 && preferredID > 0 {
			id = preferredID
		}
		ctx, cancel := context.WithCancel(f.ctx)
		metrics := f.metrics
		exchange, marketType := f.exchange, f.marketType
		observer := binancews.Observer{
			HandlerDuration: func(d time.Duration) {
				metrics.observeKlineHandlerDuration(exchange, marketType, id, d.Seconds())
			},
			PongRTT: func(d time.Duration) {
				metrics.observeKlinePongRTT(exchange, marketType, id, d.Seconds())
			},
			PongProcessingDelay: func(d time.Duration) {
				metrics.observeKlinePongProcessingDelay(exchange, marketType, id, d.Seconds())
			},
			PingOutstanding: func(active bool) {
				value := 0.0
				if active {
					value = 1
				}
				metrics.setKlinePingOutstanding(exchange, marketType, id, value)
			},
		}
		ws := binancews.NewConnection(id, f.wsBasePath,
			binancews.WithRoute(routeFor(f.exchange, f.marketType, streamClassKline)),
			binancews.WithReadIdle(readIdleFor(f.exchange, f.marketType)),
			binancews.WithComponent("kline"),
			binancews.WithObserver(observer))
		part := symbols[off : off+len(slice)]
		off += len(part)

		conn := &klinePartition{client: ws, symbols: len(slice), ctx: ctx, cancel: cancel}
		handlers := make(map[string]binancews.Handler, len(part))
		for _, symbol := range part {
			symbol := symbol
			stream := strings.ToLower(strings.ReplaceAll(symbol, "/", "")) + "@kline_" + f.interval
			handlers[stream] = func(data []byte) {
				if conn.ctx.Err() != nil || f.isMuted(symbol) {
					return
				}
				var event klineEvent
				if err := json.Unmarshal(data, &event); err != nil {
					f.metrics.incKlineRejected(f.exchange, f.marketType)
					return
				}
				candle, ok := toVenueCandle(event)
				if !ok {
					f.metrics.incKlineRejected(f.exchange, f.marketType)
					return
				}
				f.metrics.incKlineFrame(f.exchange, f.marketType)
				f.metrics.incKlinePartitionFrame(f.exchange, f.marketType, id)
				f.noteFrame(conn)
				nowMs := time.Now().UnixMilli()
				conn.frames.Add(1)
				conn.lastFrameAt.Store(nowMs)
				if event.Kline.Closed != nil && *event.Kline.Closed {
					conn.lastCloseAt.Store(nowMs)
				}
				f.onCandle(symbol, candle)
			}
		}
		if err := connectMarketStream(ctx, f.ctx, ws, handlers); err != nil {
			cancel()
			closeKlinePartitions(opened)
			return nil, 0, fmt.Errorf("kline partition %d/%d (%d streams): %w", i+1, len(parts), len(slice), err)
		}
		conn.lastFrameAt.Store(time.Now().UnixMilli())
		opened = append(opened, conn)
		attached += len(part)
		conn.members = append(conn.members, part...)

		conn.wg.Add(1)
		go func(partitionID int) {
			defer conn.wg.Done()
			watchTransportError(
				conn.ctx, partitionID, ws, f.marketType, f.metrics, f.netdiag,
				func(string) {
					conn.faults.Add(1)
					conn.faultedAt.Store(time.Now().UnixMilli())
				}, f.log,
				// The sibling's age is measured HERE, not in the transport: only the feed knows
				// which connection is the victim and which one is still delivering.
				func() time.Duration { return f.freshestSisterAge(conn) },
			)
			// Retain the evidence for /health even when the watcher returned before the log
			// (context cancellation): the close happened either way.
			conn.recordClose(ws)
		}(id)
	}
	if err := f.ctx.Err(); err != nil {
		closeKlinePartitions(opened)
		return nil, 0, err
	}
	logger.OrDiscard(f.log).Warn("kline feed attached symbols",
		"symbols", attached, "partitions", len(parts), "timeframe", f.interval,
		"route", routeFor(f.exchange, f.marketType, streamClassKline),
		"stream_class", streamClassKline)
	return opened, attached, nil
}

// newPartitionID returns the next id for a live connection. Monotonic, never reused.
func (f *KlineFeed) newPartitionID() int { return int(f.nextPartitionID.Add(1)) }

// MembershipSnapshot is a read-only, bounded copy of the feed's membership truth sources. It
// neither mutates membership nor reconciles anything; the census consumer compares it with the
// subscription list and reports anomalies.
type MembershipSnapshot struct {
	// Slots is the sum of symbols across the live partition rows, matching /health.partitions.
	Slots int
	// LiveProducers maps each symbol to how many partitions with an active context carry a
	// handler for it. A symbol on a retired/closed partition is not counted.
	LiveProducers map[string]int
	// Muted lists the symbols whose frames the feed discards.
	Muted []string
}

// MembershipSnapshot returns the current partition membership, per-symbol producer counts and
// the muted set. A partition whose context is nil or live contributes its members; a closed
// partition's members are not producers. Only the existing membership map, partition list and
// mute set are read.
func (f *KlineFeed) MembershipSnapshot() MembershipSnapshot {
	f.mu.Lock()
	parts := append([]*klinePartition(nil), f.parts...)
	f.mu.Unlock()

	snap := MembershipSnapshot{LiveProducers: make(map[string]int), Muted: nil}
	for _, p := range parts {
		if p == nil {
			continue
		}
		snap.Slots += p.symbols
		if p.ctx != nil && p.ctx.Err() != nil {
			continue
		}
		for _, symbol := range p.members {
			snap.LiveProducers[symbol]++
		}
	}
	if muted := f.muted.Load(); muted != nil && len(*muted) > 0 {
		snap.Muted = make([]string, 0, len(*muted))
		for symbol := range *muted {
			snap.Muted = append(snap.Muted, symbol)
		}
		sort.Strings(snap.Muted)
	}
	return snap
}

// reportAttached publishes the gauge and says so out loud when a symbol ended up with no producer.
//
// Reconciliation reports current active membership, never the number of past dials.
func (f *KlineFeed) reportAttached(attached, requested int) {
	active := 0
	for symbol := range f.membership {
		if !f.isMuted(symbol) {
			active++
		}
	}
	f.metrics.setKlineAttached(f.exchange, f.marketType, float64(active))
	// A per-symbol attach failure inside a successful dial is not fatal, but it is not free either:
	// ownership silences the tape for the whole scope, so a symbol without a handler has NO producer
	// for any timeframe. Logged at WARN so it is visible at production log level.
	if attached < requested {
		logger.OrDiscard(f.log).Warn("kline feed: symbols without a candle producer",
			"attached", attached, "requested", requested, "missing", requested-attached)
	}
}

// Stop permanently cancels this feed, aborts any dial, and joins every partition.
func (f *KlineFeed) Stop() {
	f.cancel()
	f.opMu.Lock()
	defer f.opMu.Unlock()
	f.mu.Lock()
	parts := f.parts
	f.parts = nil
	f.mu.Unlock()
	clear(f.membership)
	closeKlinePartitions(parts)
	f.reportAttached(0, 0)
}

func closeKlinePartitions(parts []*klinePartition) {
	for _, p := range parts {
		if p.cancel != nil {
			p.cancel()
		}
	}
	for _, p := range parts {
		if p.client != nil {
			_ = p.client.Close()
		}
		p.wg.Wait()
	}
}

// toVenueCandle maps the venue's frame onto our contract.
//
// # WHAT IS TRANSPORTED AND WHAT IS DERIVED
//
// open, high, low, close, volume and taker-buy are the venue's own numbers and are copied. The
// sell leg is DERIVED as volume − takerBuy, and on the venue's side that identity is exact by
// construction: every trade has exactly one taker and the venue has no unclassified bucket. It is
// the same derivation the parity gate applies to the exchange side, for the same reason.
//
// KlineEventAt carries the venue's own event clock, which orders frames for the same bucket
// independently of partition replacement and arrival.
//
// A frame missing any field it should carry is DROPPED rather than defaulted. A zero volume that
// means "the venue did not say" is indistinguishable from one that means "nothing traded", and
// this whole activity exists because a fabricated number outlived every attempt to find it.
func toVenueCandle(event klineEvent) (candle.Candle, bool) {
	k := event.Kline
	if k == nil || k.OpenTime == nil || k.Open == nil || k.High == nil ||
		k.Low == nil || k.Close == nil || k.Volume == nil || k.TakerBuyBaseVol == nil {
		return candle.Candle{}, false
	}
	open, err1 := strconv.ParseFloat(*k.Open, 64)
	high, err2 := strconv.ParseFloat(*k.High, 64)
	low, err3 := strconv.ParseFloat(*k.Low, 64)
	cls, err4 := strconv.ParseFloat(*k.Close, 64)
	vol, err5 := strconv.ParseFloat(*k.Volume, 64)
	buy, err6 := strconv.ParseFloat(*k.TakerBuyBaseVol, 64)
	if err1 != nil || err2 != nil || err3 != nil || err4 != nil || err5 != nil || err6 != nil {
		return candle.Candle{}, false
	}

	// The venue publishes only the buy leg; the remainder is the sell leg, exactly.
	sell := vol - buy
	if sell < 0 {
		// Never observed, and if it happens the frame is not internally consistent — dropping it
		// is the only answer that does not publish a number the venue did not state.
		return candle.Candle{}, false
	}

	eventAt := int64(0)
	if event.EventTime != nil {
		eventAt = *event.EventTime
	}
	// Finality is the venue's own statement that this frame is the last for its bucket. Absent
	// `x` means the venue did not say, and a bucket whose final frame never arrives is short —
	// so absence and false are both "not final".
	final := k.Closed != nil && *k.Closed
	return candle.NormalizeOHLC(candle.Candle{
		Timestamp:       *k.OpenTime,
		Open:            open,
		High:            high,
		Low:             low,
		Close:           cls,
		Volume:          vol,
		TakerBuyVolume:  buy,
		TakerSellVolume: sell,
		KlineEventAt:    eventAt,
		Final:           final,
		// The frame is live, so we know whether the venue closed the bucket — including when it
		// did not say (absent x is known-not-final, not unknown).
		FinalKnown: true,
		Source:     string(redisstore.CandleMergeSourceWSKline),
	}), true
}
