package redisstore

import (
	"context"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

// closed5mBucketTs returns an aligned 5m bucket timestamp old enough that
// SeedCandlesBatch classifies it as a CLOSED bucket (now - ts >= timeframeMs).
func closed5mBucketTs() int64 {
	const fiveMinMs = int64(300_000)
	return (time.Now().UnixMilli() - 600_000) / fiveMinMs * fiveMinMs
}

// TestSeedCandlesBatch_ClosedBucketPropagatesRESTTaker is the RED guard for the
// SeedCandlesBatch closed-bucket merge dropping order-flow. A merge that copies only OHLCV
// from the incoming REST kline silently DISCARDS the taker/CVD aggregates that
// parseSDKKlineItem derived — so a gap-recovered closed bucket stays CVD-void in Redis even
// when the REST kline carried full fidelity.
func TestSeedCandlesBatch_ClosedBucketPropagatesRESTTaker(t *testing.T) {
	store, _ := newTestRedisStore(t)
	ctx := context.Background()
	ex, mt, sym, tf := "binance", "future", "BTC/USDT", "5m"
	ts := closed5mBucketTs()

	// 1) The existing stored candle is CVD-void (taker=0) — the legacy stored state.
	cvdVoid := candle.Candle{Timestamp: ts, Open: 100, High: 110, Low: 95, Close: 105, Volume: 50}
	if err := store.SeedCandlesBatch(ctx, ex, mt, sym, tf, []candle.Candle{cvdVoid}); err != nil {
		t.Fatalf("seed void: %v", err)
	}

	// 2) A richer REST kline for the SAME closed bucket carries the definitive taker totals.
	rich := candle.Candle{
		Timestamp: ts, Open: 100, High: 112, Low: 94, Close: 106, Volume: 50,
		TakerBuyVolume: 30, TakerSellVolume: 20,
	}
	if err := store.SeedCandlesBatch(ctx, ex, mt, sym, tf, []candle.Candle{rich}); err != nil {
		t.Fatalf("seed rich: %v", err)
	}

	got, err := store.GetCandlesDesc(ctx, ex, mt, sym, tf, 1)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 candle, got %d", len(got))
	}
	c := got[0]
	if c.TakerBuyVolume != 30 || c.TakerSellVolume != 20 {
		t.Fatalf("REST taker must propagate on closed-bucket merge: buy=%v sell=%v (want 30/20, bug => 0/0)",
			c.TakerBuyVolume, c.TakerSellVolume)
	}
}

// TestSeedCandlesBatch_SettledStampedReadClearsTheMark pins the repair contract: a settled,
// stamped REST total is the exchange's own record for the bucket, so it must replace the local
// completeness mark. Preserving the existing mark made it impossible to clear — measured on
// BTC 4h/1d, where hasGap=1|p survived every operator proof while the ring was clear.
func TestSeedCandlesBatch_SettledStampedReadClearsTheMark(t *testing.T) {
	store, _ := newTestRedisStore(t)
	ctx := context.Background()
	ex, mt, sym, tf := "binance", "future", "BTC/USDT", "5m"
	ts := closed5mBucketTs()

	marked := candle.Candle{
		Timestamp: ts, Open: 100, High: 110, Low: 95, Close: 105, Volume: 50,
		HasGap: true, GapKind: candle.GapProvisional,
	}
	if err := store.SeedCandlesBatch(ctx, ex, mt, sym, tf, []candle.Candle{marked}); err != nil {
		t.Fatalf("seed marked: %v", err)
	}

	stamp := time.Now().Add(-time.Minute).UnixMilli()
	settled := candle.Candle{
		Timestamp: ts, Open: 100, High: 112, Low: 94, Close: 106, Volume: 50,
		TakerBuyVolume: 30, TakerSellVolume: 20,
		Source: string(candle.CandleMergeSourceRESTTotal), FetchedAt: stamp, RequestedAt: stamp,
	}
	if err := store.SeedCandlesBatch(ctx, ex, mt, sym, tf, []candle.Candle{settled}); err != nil {
		t.Fatalf("seed settled: %v", err)
	}

	got, err := store.GetCandlesDesc(ctx, ex, mt, sym, tf, 1)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected 1 candle, got %d", len(got))
	}
	c := got[0]
	if c.HasGap || c.GapKind != candle.GapUnknown {
		t.Fatalf("mark survived the settled record: hasGap=%v gapKind=%v, want cleared", c.HasGap, c.GapKind)
	}
	if c.Source != string(candle.CandleMergeSourceRESTTotal) || c.FetchedAt != stamp || c.RequestedAt != stamp {
		t.Fatalf("provenance not adopted: source=%q fetched=%d requested=%d", c.Source, c.FetchedAt, c.RequestedAt)
	}
}

// TestSeedCandlesBatch_NonAuthoritativeRecordKeepsTheMark is the authority control: a stamped
// REST total is NOT enough to clear. A taker-less FetchOHLCV record and a read that lands inside
// the venue's settle grace are still filling in — publishing them as exact would install a short
// bucket. The engine's own rule (IsAuthoritativeClosedTotal) decides, not the presence of stamps.
func TestSeedCandlesBatch_NonAuthoritativeRecordKeepsTheMark(t *testing.T) {
	store, _ := newTestRedisStore(t)
	ctx := context.Background()
	ex, mt, sym, tf := "binance", "future", "ADA/USDT", "5m"
	ts := closed5mBucketTs()

	for _, tc := range []struct {
		name   string
		stamp  int64
		taker  bool
	}{
		{name: "taker-less FetchOHLCV", stamp: time.Now().Add(-time.Minute).UnixMilli(), taker: false},
		{name: "fetch inside the settle grace", stamp: ts + 60_000, taker: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			marked := candle.Candle{
				Timestamp: ts, Open: 1, High: 2, Low: 1, Close: 2, Volume: 10,
				HasGap: true, GapKind: candle.GapProvisional,
			}
			if err := store.SeedCandlesBatch(ctx, ex, mt, sym, tf, []candle.Candle{marked}); err != nil {
				t.Fatalf("seed marked: %v", err)
			}
			record := candle.Candle{
				Timestamp: ts, Open: 1, High: 2, Low: 1, Close: 2, Volume: 10,
				Source: string(candle.CandleMergeSourceRESTTotal), FetchedAt: tc.stamp, RequestedAt: tc.stamp,
			}
			if tc.taker {
				record.TakerBuyVolume, record.TakerSellVolume = 6, 4
			}
			if err := store.SeedCandlesBatch(ctx, ex, mt, sym, tf, []candle.Candle{record}); err != nil {
				t.Fatalf("seed record: %v", err)
			}
			got, err := store.GetCandlesDesc(ctx, ex, mt, sym, tf, 1)
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			if len(got) != 1 || !got[0].HasGap {
				t.Fatalf("a non-authoritative record cleared the mark: %+v", got)
			}
		})
	}
}

// TestSeedCandlesBatch_UnstampedColdSeedKeepsTheMark is the control: a cold-seed row carries
// no stamps, so it can never clear a mark through the repair path.
func TestSeedCandlesBatch_UnstampedColdSeedKeepsTheMark(t *testing.T) {
	store, _ := newTestRedisStore(t)
	ctx := context.Background()
	ex, mt, sym, tf := "binance", "future", "XRP/USDT", "5m"
	ts := closed5mBucketTs()

	marked := candle.Candle{
		Timestamp: ts, Open: 1, High: 2, Low: 1, Close: 2, Volume: 10,
		HasGap: true, GapKind: candle.GapProvisional,
	}
	if err := store.SeedCandlesBatch(ctx, ex, mt, sym, tf, []candle.Candle{marked}); err != nil {
		t.Fatalf("seed marked: %v", err)
	}
	cold := candle.Candle{
		Timestamp: ts, Open: 1, High: 2, Low: 1, Close: 2, Volume: 10,
		TakerBuyVolume: 6, TakerSellVolume: 4, Source: string(candle.CandleMergeSourceRESTTotal),
	}
	if err := store.SeedCandlesBatch(ctx, ex, mt, sym, tf, []candle.Candle{cold}); err != nil {
		t.Fatalf("seed cold: %v", err)
	}

	got, err := store.GetCandlesDesc(ctx, ex, mt, sym, tf, 1)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(got) != 1 || !got[0].HasGap {
		t.Fatalf("an unstamped cold seed cleared the mark: %+v", got)
	}
}

// TestSeedCandlesBatch_ClosedBucketPoorRESTKeepsLiveTaker is the control / no-regression
// guard: an OHLCV-only REST kline (taker=0) over an existing taker-rich row MUST NOT zero
// the live order-flow — the `> 0` gate protects it. OHLCV (volume MAX) still updates.
func TestSeedCandlesBatch_ClosedBucketPoorRESTKeepsLiveTaker(t *testing.T) {
	store, _ := newTestRedisStore(t)
	ctx := context.Background()
	ex, mt, sym, tf := "binance", "future", "ETH/USDT", "5m"
	ts := closed5mBucketTs()

	rich := candle.Candle{
		Timestamp: ts, Open: 100, High: 110, Low: 95, Close: 105, Volume: 50,
		TakerBuyVolume: 30, TakerSellVolume: 20,
	}
	if err := store.SeedCandlesBatch(ctx, ex, mt, sym, tf, []candle.Candle{rich}); err != nil {
		t.Fatalf("seed rich: %v", err)
	}
	poor := candle.Candle{Timestamp: ts, Open: 100, High: 111, Low: 94, Close: 106, Volume: 51}
	if err := store.SeedCandlesBatch(ctx, ex, mt, sym, tf, []candle.Candle{poor}); err != nil {
		t.Fatalf("seed poor: %v", err)
	}

	got, err := store.GetCandlesDesc(ctx, ex, mt, sym, tf, 1)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	c := got[0]
	if c.Volume != 51 {
		t.Fatalf("volume MAX should update to 51, got %v", c.Volume)
	}
}
