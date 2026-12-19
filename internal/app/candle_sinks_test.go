package app

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/adapters/inbound/realtime"
	"github.com/marxms/go-whale/internal/adapters/outbound/questdb"
	"github.com/marxms/go-whale/internal/candle"
	"github.com/marxms/go-whale/internal/candle/engine"
	"github.com/marxms/go-whale/internal/recovery"
)

type recordingHotWriter struct {
	keys []engine.CompositeKey
}

func (r *recordingHotWriter) Enqueue(key engine.CompositeKey, _ candle.Candle) bool {
	r.keys = append(r.keys, key)
	return true
}

func (r *recordingHotWriter) Stop(context.Context) error { return nil }

type recordingPublisher struct {
	channels []string
}

func (p *recordingPublisher) Publish(_ context.Context, channel string, _ []byte) error {
	p.channels = append(p.channels, channel)
	return nil
}

// TestSeedNewestMarkedEnqueuesOneTargetedRepairAcrossSeeds proves the end-to-end bound: the seed
// fold asks onSeedGap for the marked head, the composition root routes it to EnqueueTargetedBucket,
// and the manager's per-bucket dedupe turns a SECOND seed in the same process into zero additional
// enqueues. The engine may report the mark on every fold; the enqueue happens once.
func TestSeedNewestMarkedEnqueuesOneTargetedRepairAcrossSeeds(t *testing.T) {
	t.Parallel()

	ce := engine.NewCandleEngine(nil)
	m := recovery.NewManager(nil, 0, nil)
	a := &App{candleEngine: ce, gapRecovery: m}
	a.wireCandleSinks()

	step := int64(5 * 60 * 1000)
	base := candle.BucketTimestamp(time.Now().Add(-3*time.Hour).UnixMilli(), "15m")
	batch := []candle.Candle{
		{Timestamp: base, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4, Source: string(candle.CandleMergeSourceWSKline)},
		{Timestamp: base + step, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4, Source: string(candle.CandleMergeSourceWSKline), HasGap: true, GapKind: candle.GapProvisional},
	}

	ce.SeedCandles("binance", "future", "SEEDWIRING/USDT", "5m", batch)
	ce.SeedCandles("binance", "future", "SEEDWIRING/USDT", "5m", batch)

	if got := m.Stats().Enqueued; got != 1 {
		t.Fatalf("targeted enqueues = %d after two seeds of the same marked head, want 1 — the "+
			"manager must deduplicate the bucket, not the seed", got)
	}
}

// TestClosedMarkedBucketEnqueuesPostCloseRepairThroughTheSinks proves the post-close wiring end
// to end. The bucket was already requested while open (the boot/seed path), so its normal dedupe
// key is taken; the close must still produce a request, which is only possible because the
// post-close phase has its own key.
func TestClosedMarkedBucketEnqueuesPostCloseRepairThroughTheSinks(t *testing.T) {
	t.Parallel()

	ce := engine.NewCandleEngine(nil)
	m := recovery.NewManager(nil, 0, nil)
	a := &App{candleEngine: ce, gapRecovery: m}
	a.wireCandleSinks()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "CLOSEWIRING/USDT"
		tf       = "5m"
	)
	step := int64(5 * 60 * 1000)
	// A future bucket keeps the first enqueue genuinely in the open phase at wall-clock time;
	// the engine close callbacks below drive the post-close phase for the same identity.
	closedTS := candle.BucketTimestamp(time.Now().Add(10*time.Minute).UnixMilli(), tf)
	m.EnqueueTargetedBucket(exchange, market, symbol, tf, closedTS)
	if got := m.Stats().Enqueued; got != 1 {
		t.Fatalf("open-bucket enqueue = %d, want 1", got)
	}

	ce.UpdateCandle(exchange, market, symbol, tf, candle.Candle{
		Timestamp: closedTS, Open: 1, High: 2, Low: 0.5, Close: 1.5,
		Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
		Source: string(candle.CandleMergeSourceWSKline), Final: true, FinalKnown: true,
		HasGap: true, GapKind: candle.GapProvisional,
	})
	ce.UpdateCandle(exchange, market, symbol, tf, candle.Candle{
		Timestamp: closedTS + step, Open: 1.5, High: 2, Low: 1, Close: 1.8,
		Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
		Source: string(candle.CandleMergeSourceWSKline), Final: true, FinalKnown: true,
	})

	if got := m.Stats().Enqueued; got != 2 {
		t.Fatalf("post-close repair not wired or suppressed: enqueued=%d after the close, want 2", got)
	}
}

func TestSeedRevisionFanoutDoesNotEnqueueColdTwice(t *testing.T) {
	p := questdb.NewPipeline(nil, 8, time.Hour)
	a := &App{qdbPipeline: p}
	key := engine.CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "XPL/USDT", Timeframe: "30m"}
	c := candle.Candle{Timestamp: 1, Close: 1}
	a.onSeedCandleRevised(key, c)
	if got := p.Stats().Pending; got != 0 {
		t.Fatalf("seed fanout enqueued cold independently: %d", got)
	}
	a.onCandleRevised(key, c)
	if got := p.Stats().Pending; got != 1 {
		t.Fatalf("ordinary revision lost its existing cold path: %d", got)
	}
}

// TestOnCandleClose_SurvivesAColdTierThatNeverCameUp is the guard for a coupling that made
// one dependency's failure silently disable four unrelated mechanisms.
//
// # THE COUPLING
//
// Registering both callbacks inside `if qdbErr == nil` means that when QuestDB fails to start the
// process keeps running — deliberately, on Redis alone — and logs exactly one consequence:
// "cold storage DISABLED". The same branch would also carry
//
//	tieredStore.WriteClosedToHot   the hot-tier close write (the -8.85% deficit)
//	checkOpenTimeContinuity        missing-bucket detection
//	realtimeProducer.PublishClose  the outbound event bus
//	hub.IngestClose                the chart WS edge
//	OnCandleRevised (entirely)     the late-correction path, all of it
//
// none of which touch QuestDB. A cold tier that is down is a durability problem; it must not
// become a silent correctness-and-liveness problem for every other consumer in the process.
// QuestDB has failed or been unreachable at boot in production, so this path has been taken.
//
// The test drives the sink directly with a nil pipeline, which is precisely the state a
// failed QuestDB leaves behind.
func TestOnCandleClose_SurvivesAColdTierThatNeverCameUp(t *testing.T) {
	t.Parallel()

	engineInst := engine.NewCandleEngine(map[string]int{"default": 16})
	hub := realtime.NewHub(engineInst, func() int64 { return 0 })

	a := &App{
		qdbPipeline: nil, // QuestDB failed to start — the whole point
		tieredStore: nil, // not wired in this fixture; the nil guard must hold
		hub:         hub,
	}

	key := engine.CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m"}
	closed := candle.Candle{
		Timestamp: 1_700_000_000_000, Close: 100, Volume: 10,
		TakerBuyVolume: 6, TakerSellVolume: 4,
	}

	a.onCandleClose(key, closed)

	// The continuity baseline is the observable proof that the sink ran end to end: it is
	// recorded by the continuity tracker, which the sink must reach regardless of the cold tier.
	got, ok := a.continuityTracker().LatestClosed(key)

	if !ok || got != closed.Timestamp {
		t.Errorf("continuity baseline = %d (present=%t), want %d — gap detection is wired "+
			"inside the close sink, and registering that sink inside the QuestDB branch would mean "+
			"a cold tier that never came up also stops the process noticing missing buckets",
			got, ok, closed.Timestamp)
	}
}

// TestOnCandleRevised_SurvivesAColdTierThatNeverCameUp covers the other half. Registering the
// late-correction path in the same branch would revert the engine to repairing itself in RAM and
// telling nobody — the exact defect that path exists to fix, reachable through an unrelated
// failure.
func TestOnCandleRevised_SurvivesAColdTierThatNeverCameUp(t *testing.T) {
	t.Parallel()

	engineInst := engine.NewCandleEngine(map[string]int{"default": 16})
	hub := realtime.NewHub(engineInst, func() int64 { return 0 })

	a := &App{
		qdbPipeline: nil,
		hub:         hub,
	}
	key := engine.CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m"}
	revised := candle.Candle{
		Timestamp: 1_700_000_000_000, Close: 100, Volume: 279.983,
		TakerBuyVolume: 187.849, TakerSellVolume: 92.134,
	}

	a.onCandleRevised(key, revised)

	// A revision must NOT touch the continuity baseline: that baseline tracks the newest
	// close, and dragging it backwards to an older bucket would make the next genuine close
	// look like a gap and trigger a pointless backfill.
	_, recorded := a.continuityTracker().LatestClosed(key)

	if recorded {
		t.Error("a revision recorded a continuity baseline — that baseline tracks the NEWEST " +
			"close, so feeding it an older bucket drags it backwards and makes the next real " +
			"close read as a gap")
	}
}

// TestOnCandleClose_NilSinksAreAllIndividuallySafe states the degradation contract field by
// field, so a future wiring change cannot quietly reintroduce a shared fate. Each sink is
// optional for its own reason, and none of them may take the others down.
func TestOnCandleClose_NilSinksAreAllIndividuallySafe(t *testing.T) {
	t.Parallel()

	a := &App{}
	key := engine.CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "ETH/USDT", Timeframe: "5m"}
	c := candle.Candle{Timestamp: 1_700_000_000_000, Close: 100, Volume: 1}

	// Everything nil: cold disabled, no tiered store, no realtime producer, no WS edge.
	// This must be a complete no-op rather than a panic on the trade-processing goroutine.
	a.onCandleClose(key, c)
	a.onCandleRevised(key, c)
}

// The close path hands the hot write to the owner instead of writing Redis on the reader.
func TestOnCandleCloseEnqueuesHotWrite(t *testing.T) {
	t.Parallel()

	hot := &recordingHotWriter{}
	a := &App{hotWriter: hot}
	key := engine.CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m"}
	closed := candle.Candle{Timestamp: 1_700_000_000_000, Close: 100, Volume: 10}

	a.onCandleClose(key, closed)

	if len(hot.keys) != 1 || hot.keys[0] != key {
		t.Fatalf("hot writes = %v, want the closed key %v", hot.keys, key)
	}
}

// A correction travels the revised lane and never re-emits a close for the same bar.
func TestOnCandleRevisedDoesNotReemitClose(t *testing.T) {
	t.Parallel()

	published := &recordingPublisher{}
	producer := realtime.NewAsyncProducerWithLogger(
		published,
		"test",
		func() int64 { return time.Now().UnixMilli() },
		realtime.Metrics{},
		slog.Default(),
	)
	a := &App{realtimeProducer: producer}
	key := engine.CompositeKey{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m"}
	revised := candle.Candle{Timestamp: 1_700_000_000_000, Close: 100, Volume: 279.983}

	a.onCandleRevised(key, revised)
	producer.Stop()

	if len(published.channels) == 0 {
		t.Fatal("the revision was not published")
	}
	for _, channel := range published.channels {
		if strings.Contains(channel, "candle.close") {
			t.Fatalf("the revision re-emitted a close on %q", channel)
		}
		if !strings.Contains(channel, "candle.revised") {
			t.Fatalf("unexpected channel %q; want candle.revised", channel)
		}
	}
}

// TestRedisStallDoesNotBlockTheClosePath is the regression guard on the path the reader actually
// calls: the cold_pending marker is written by a bounded owner, so a Redis that never answers
// cannot hold onCandleClose. Before the owner existed, the Set ran inline with a 2s deadline.
func TestRedisStallDoesNotBlockTheClosePath(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	app := &App{
		coldMarkerWrite: func(ctx context.Context, _ string, _ time.Duration) error {
			once.Do(func() { close(started) })
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	defer func() {
		close(release)
		stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		app.stopColdMarkers(stopCtx)
		cancel()
	}()

	id := questdb.ColdID{
		Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT",
		Timeframe: "5m", Timestamp: 1_700_000_000_000,
	}
	done := make(chan struct{})
	go func() {
		app.markColdPending(id)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(250 * time.Millisecond):
		t.Fatal("markColdPending waited on the marker write; the reader is exposed to Redis")
	}

	// The owner did receive the marker and is blocked in the write: the call returned because it
	// only queued, not because the write was skipped.
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("the marker owner never attempted the write")
	}
	if app.coldMarkerDropped.Load() != 0 {
		t.Fatalf("dropped = %d, want the marker admitted", app.coldMarkerDropped.Load())
	}
}
