package engine

import (
	"context"
	"errors"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

func newTestEngine() *CandleEngine {
	return NewCandleEngine(map[string]int{"default": 100, "5m": 200})
}

func TestUpdateCandle_FirstCandle(t *testing.T) {
	ce := newTestEngine()
	c := candle.Candle{Timestamp: 1000, Open: 100, High: 110, Low: 90, Close: 105, Volume: 50}
	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", c)

	got := ce.GetCandlesDesc("binance", "future", "BTC/USDT", "5m", 1)
	if len(got) != 1 {
		t.Fatalf("expected 1 candle, got %d", len(got))
	}
	if got[0].Open != 100 || got[0].Close != 105 {
		t.Fatalf("unexpected candle: %+v", got[0])
	}
}

func TestUpdateCandle_MergeOpen(t *testing.T) {
	ce := newTestEngine()

	// First update.
	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{
		Timestamp: 1000, Open: 100, High: 110, Low: 90, Close: 105, Volume: 50,
	})

	// Second update same bucket — open candle merge.
	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{
		Timestamp: 1000, Open: 101, High: 115, Low: 88, Close: 112, Volume: 30,
	})

	got := ce.GetCandlesDesc("binance", "future", "BTC/USDT", "5m", 1)
	if len(got) != 1 {
		t.Fatalf("expected 1, got %d", len(got))
	}
	g := got[0]

	// Open stays from first write.
	if g.Open != 100 {
		t.Errorf("Open: expected 100, got %f", g.Open)
	}
	// High = max(110, 115).
	if g.High != 115 {
		t.Errorf("High: expected 115, got %f", g.High)
	}
	// Low = min(90, 88).
	if g.Low != 88 {
		t.Errorf("Low: expected 88, got %f", g.Low)
	}
	// Close = latest.
	if g.Close != 112 {
		t.Errorf("Close: expected 112, got %f", g.Close)
	}
	// Volume = sum.
	if g.Volume != 80 {
		t.Errorf("Volume: expected 80, got %f", g.Volume)
	}
}

func TestUpdateCandle_MergeClosedMaxVolume(t *testing.T) {
	ce := newTestEngine()

	// Seed two candle.
	ce.SeedCandles("binance", "future", "BTC/USDT", "5m", []candle.Candle{
		{Timestamp: 1000, Open: 100, High: 110, Low: 90, Close: 105, Volume: 50},
		{Timestamp: 2000, Open: 106, High: 120, Low: 95, Close: 115, Volume: 60},
	})

	// Historical update with lower volume — should be ignored.
	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{
		Timestamp: 1000, Open: 99, High: 111, Low: 89, Close: 104, Volume: 40,
	})
	got := ce.GetCandlesDesc("binance", "future", "BTC/USDT", "5m", 10)
	// Find the ts=1000 candle.
	var found candle.Candle
	for _, c := range got {
		if c.Timestamp == 1000 {
			found = c
			break
		}
	}
	if found.Volume != 50 {
		t.Errorf("closed candle should keep volume 50, got %f", found.Volume)
	}

	// Historical update with higher volume — should replace.
	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{
		Timestamp: 1000, Open: 99, High: 111, Low: 89, Close: 104, Volume: 70,
	})
	got = ce.GetCandlesDesc("binance", "future", "BTC/USDT", "5m", 10)
	for _, c := range got {
		if c.Timestamp == 1000 {
			found = c
			break
		}
	}
	if found.Volume != 70 {
		t.Errorf("closed candle should now be replaced with volume 70, got %f", found.Volume)
	}
}

func TestOnCandleClose_FiresOnBucketTransition(t *testing.T) {
	ce := newTestEngine()

	var closedKey CompositeKey
	var closedCandle candle.Candle
	callCount := 0

	ce.OnCandleClose(func(key CompositeKey, c candle.Candle) {
		closedKey = key
		closedCandle = c
		callCount++
	})

	// Push first candle.
	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{
		Timestamp: 1000, Open: 100, High: 110, Low: 90, Close: 105, Volume: 50,
	})
	if callCount != 0 {
		t.Fatalf("expected 0 close calls, got %d", callCount)
	}

	// Push candle with new bucket timestamp — should fire close.
	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{
		Timestamp: 2000, Open: 106, High: 120, Low: 95, Close: 115, Volume: 60,
	})
	if callCount != 1 {
		t.Fatalf("expected 1 close call, got %d", callCount)
	}
	if closedCandle.Timestamp != 1000 {
		t.Errorf("closed candle timestamp: expected 1000, got %d", closedCandle.Timestamp)
	}
	if closedKey.Symbol != "BTC/USDT" {
		t.Errorf("closed key symbol: expected BTC/USDT, got %s", closedKey.Symbol)
	}
}

func TestOnCandleClose_DoesNotFireOnSameBucket(t *testing.T) {
	ce := newTestEngine()
	callCount := 0
	ce.OnCandleClose(func(_ CompositeKey, _ candle.Candle) { callCount++ })

	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{
		Timestamp: 1000, Open: 100, High: 110, Low: 90, Close: 105, Volume: 50,
	})
	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{
		Timestamp: 1000, Open: 101, High: 115, Low: 88, Close: 112, Volume: 30,
	})
	if callCount != 0 {
		t.Fatalf("expected 0 close calls for same bucket, got %d", callCount)
	}
}

// A venue kline is a RUNNING TOTAL. When the next bucket arrives and no x=true frame ever settled
// the previous one, the last total we hold is permanently short — the venue never resends a
// finished bucket — so the closed bucket must carry the mark rather than claim to be exact.
func TestUpdateCandle_CloseFinalityDecidesTheGapMark(t *testing.T) {
	const (
		exchange   = "binance"
		marketType = "future"
		symbol     = "FINALITY/USDT"
		tf         = "5m"
		source     = string(candle.CandleMergeSourceWSKline)
		bucket     = int64(1_700_000_000_000)
		fiveMin    = int64(5 * 60 * 1000)
	)

	cases := []struct {
		name       string
		final      bool
		wantMarked bool
	}{
		{name: "final frame keeps the closed bucket clean", final: true},
		{name: "missing final frame marks the closed bucket", final: false, wantMarked: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ce := newTestEngine()
			var closed candle.Candle
			ce.OnCandleClose(func(_ CompositeKey, c candle.Candle) { closed = c })

			ce.UpdateCandle(exchange, marketType, symbol, tf, candle.Candle{
				Timestamp: bucket, Open: 100, High: 110, Low: 90, Close: 105, Volume: 10,
				Source: source, KlineEventAt: 1, Final: tc.final, FinalKnown: true,
			})
			ce.UpdateCandle(exchange, marketType, symbol, tf, candle.Candle{
				Timestamp: bucket + fiveMin, Open: 105, High: 115, Low: 95, Close: 110, Volume: 10,
				Source: source, KlineEventAt: 2, Final: true, FinalKnown: true,
			})

			stored := ce.GetCandleByTimestamp(exchange, marketType, symbol, tf, bucket)
			if stored == nil {
				t.Fatal("the closed bucket vanished")
			}
			if stored.HasGap != tc.wantMarked {
				t.Fatalf("stored HasGap = %v, want %v", stored.HasGap, tc.wantMarked)
			}
			if closed.HasGap != tc.wantMarked {
				t.Fatalf("the close copy HasGap = %v, want %v — the mark must travel with the close",
					closed.HasGap, tc.wantMarked)
			}
			if tc.wantMarked {
				if stored.GapKind != candle.GapUnknown {
					t.Fatalf("GapKind = %v, want the unknown zero value", stored.GapKind)
				}
				if cause := stored.GapCauseName(); cause != "unknown" {
					t.Fatalf("GapCauseName = %q, want unknown", cause)
				}
			}
		})
	}
}

// A final frame for the SAME bucket settles it before the roll: the venue's total covers the whole
// interval, so the bucket must close clean even though earlier frames did not carry the flag.
func TestUpdateCandle_FinalSameBucketFrameSettlesBeforeTheNextBucket(t *testing.T) {
	ce := newTestEngine()
	const (
		exchange   = "binance"
		marketType = "future"
		symbol     = "SETTLED/USDT"
		tf         = "5m"
		source     = string(candle.CandleMergeSourceWSKline)
		bucket     = int64(1_700_000_000_000)
		fiveMin    = int64(5 * 60 * 1000)
	)

	ce.UpdateCandle(exchange, marketType, symbol, tf, candle.Candle{
		Timestamp: bucket, Open: 100, High: 110, Low: 90, Close: 105, Volume: 8,
		Source: source, KlineEventAt: 1, FinalKnown: true,
	})
	ce.UpdateCandle(exchange, marketType, symbol, tf, candle.Candle{
		Timestamp: bucket, Open: 100, High: 112, Low: 89, Close: 108, Volume: 12,
		Source: source, KlineEventAt: 2, Final: true, FinalKnown: true,
	})
	ce.UpdateCandle(exchange, marketType, symbol, tf, candle.Candle{
		Timestamp: bucket + fiveMin, Open: 108, High: 115, Low: 100, Close: 111, Volume: 5,
		Source: source, KlineEventAt: 3, Final: true, FinalKnown: true,
	})

	stored := ce.GetCandleByTimestamp(exchange, marketType, symbol, tf, bucket)
	if stored == nil {
		t.Fatal("the closed bucket vanished")
	}
	if stored.HasGap {
		t.Fatalf("a bucket whose final frame arrived before the next bucket was marked: %+v", *stored)
	}
}

// A bucket restored from storage carries no finality knowledge: `x` is not persisted, so the
// stored record cannot prove whether its last frame was final. Treating that silence as "no final
// frame arrived" marked every symbol on the first live bucket after a restart.
func TestUpdateCandle_StoredBucketWithoutFinalityKnowledgeIsNotMarked(t *testing.T) {
	ce := newTestEngine()
	const (
		exchange   = "binance"
		marketType = "future"
		symbol     = "RESTORED/USDT"
		tf         = "5m"
		source     = string(candle.CandleMergeSourceWSKline)
		bucket     = int64(1_700_000_000_000)
		fiveMin    = int64(5 * 60 * 1000)
	)

	// The shape of a warm-boot restore: the source is ws_kline, but nothing proves finality.
	ce.UpdateCandle(exchange, marketType, symbol, tf, candle.Candle{
		Timestamp: bucket, Open: 100, High: 110, Low: 90, Close: 105, Volume: 10,
		Source: source,
	})
	// The first live bucket after the restart closes it.
	ce.UpdateCandle(exchange, marketType, symbol, tf, candle.Candle{
		Timestamp: bucket + fiveMin, Open: 105, High: 115, Low: 95, Close: 110, Volume: 10,
		Source: source, KlineEventAt: 1, FinalKnown: true,
	})

	got := ce.GetCandleByTimestamp(exchange, marketType, symbol, tf, bucket)
	if got == nil {
		t.Fatal("the restored bucket vanished")
	}
	if got.HasGap {
		t.Fatalf("a restored bucket without finality knowledge was marked on the first live close: "+
			"%+v — x is not persisted, so its absence cannot prove the bucket was short", *got)
	}
}

func TestSeedCandles(t *testing.T) {
	ce := newTestEngine()
	seed := []candle.Candle{
		{Timestamp: 1000, Open: 100, High: 110, Low: 90, Close: 105, Volume: 50},
		{Timestamp: 2000, Open: 106, High: 120, Low: 95, Close: 115, Volume: 60},
		{Timestamp: 3000, Open: 116, High: 130, Low: 105, Close: 125, Volume: 70},
	}
	ce.SeedCandles("binance", "future", "BTC/USDT", "5m", seed)

	got := ce.GetCandlesDesc("binance", "future", "BTC/USDT", "5m", 10)
	if len(got) != 3 {
		t.Fatalf("expected 3, got %d", len(got))
	}
	// Newest first.
	if got[0].Timestamp != 3000 {
		t.Errorf("first should be 3000, got %d", got[0].Timestamp)
	}
	if got[2].Timestamp != 1000 {
		t.Errorf("last should be 1000, got %d", got[2].Timestamp)
	}
}

func TestGetCandlesDesc_Limit(t *testing.T) {
	ce := newTestEngine()
	ce.SeedCandles("binance", "future", "BTC/USDT", "5m", []candle.Candle{
		{Timestamp: 1000}, {Timestamp: 2000}, {Timestamp: 3000},
	})
	got := ce.GetCandlesDesc("binance", "future", "BTC/USDT", "5m", 2)
	if len(got) != 2 {
		t.Fatalf("expected 2, got %d", len(got))
	}
}

func TestGetCandlesDesc_MissingKey(t *testing.T) {
	ce := newTestEngine()
	got := ce.GetCandlesDesc("binance", "future", "DOGE/USDT", "5m", 10)
	if got != nil {
		t.Fatalf("expected nil for missing key, got %v", got)
	}
}

func TestUpdateCandlesBatch(t *testing.T) {
	ce := newTestEngine()
	batch := []candle.Candle{
		{Timestamp: 1000, Open: 100, High: 110, Low: 90, Close: 105, Volume: 50},
		{Timestamp: 1000, Open: 101, High: 115, Low: 88, Close: 112, Volume: 30},
		{Timestamp: 2000, Open: 113, High: 125, Low: 100, Close: 120, Volume: 40},
	}
	ce.UpdateCandlesBatch("binance", "future", "BTC/USDT", "5m", batch)

	got := ce.GetCandlesDesc("binance", "future", "BTC/USDT", "5m", 10)
	if len(got) != 2 {
		t.Fatalf("expected 2, got %d", len(got))
	}
	// First one should be merged.
	latest := got[1] // oldest = ts:1000
	if latest.Volume != 80 {
		t.Errorf("merged volume: expected 80, got %f", latest.Volume)
	}
}

func TestStats(t *testing.T) {
	ce := newTestEngine()
	ce.SeedCandles("binance", "future", "BTC/USDT", "5m", []candle.Candle{
		{Timestamp: 1000}, {Timestamp: 2000},
	})
	ce.SeedCandles("binance", "future", "ETH/USDT", "1h", []candle.Candle{
		{Timestamp: 3000},
	})

	stats := ce.Stats()
	if stats.TotalBuffers != 2 {
		t.Errorf("TotalBuffers: expected 2, got %d", stats.TotalBuffers)
	}
	if stats.TotalCandles != 3 {
		t.Errorf("TotalCandles: expected 3, got %d", stats.TotalCandles)
	}
	if stats.BuffersByTF["5m"] != 1 || stats.BuffersByTF["1h"] != 1 {
		t.Errorf("BuffersByTF unexpected: %v", stats.BuffersByTF)
	}
}

func TestBufferSizeDefault(t *testing.T) {
	ce := NewCandleEngine(nil)
	sz := ce.bufferSize("5m")
	if sz != defaultBufferSize {
		t.Errorf("expected %d, got %d", defaultBufferSize, sz)
	}
}

func TestBufferSizePerTF(t *testing.T) {
	ce := NewCandleEngine(map[string]int{"5m": 300, "default": 100})
	if ce.bufferSize("5m") != 300 {
		t.Errorf("expected 300 for 5m, got %d", ce.bufferSize("5m"))
	}
	if ce.bufferSize("1h") != 100 {
		t.Errorf("expected 100 fallback for 1h, got %d", ce.bufferSize("1h"))
	}
}

func TestHistoricalInsert_NewCandle(t *testing.T) {
	ce := newTestEngine()
	// Seed with candle at 2000.
	ce.SeedCandles("binance", "future", "BTC/USDT", "5m", []candle.Candle{
		{Timestamp: 2000, Open: 106, High: 120, Low: 95, Close: 115, Volume: 60},
	})
	// Insert historical at 1000 (doesn't exist yet).
	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{
		Timestamp: 1000, Open: 100, High: 110, Low: 90, Close: 105, Volume: 50,
	})

	got := ce.GetCandlesDesc("binance", "future", "BTC/USDT", "5m", 10)
	if len(got) != 2 {
		t.Fatalf("expected 2, got %d", len(got))
	}
	if got[0].Timestamp != 2000 || got[1].Timestamp != 1000 {
		t.Errorf("order wrong: %d, %d", got[0].Timestamp, got[1].Timestamp)
	}
}

func TestConcurrentAccess(t *testing.T) {
	ce := newTestEngine()
	var wg sync.WaitGroup

	// Concurrent writers.
	for i := range 100 {
		wg.Add(1)
		go func(ts int64) {
			defer wg.Done()
			ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{
				Timestamp: ts, Open: 100, High: 110, Low: 90, Close: 105, Volume: 1,
			})
		}(int64(i * 1000))
	}

	// Concurrent readers.
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = ce.GetCandlesDesc("binance", "future", "BTC/USDT", "5m", 10)
			_ = ce.Stats()
		}()
	}

	wg.Wait()

	// Just verify no panic and data exists.
	stats := ce.Stats()
	if stats.TotalCandles == 0 {
		t.Error("expected some candles after concurrent writes")
	}
}

func TestCapacityLimit(t *testing.T) {
	ce := NewCandleEngine(map[string]int{"5m": 5})
	for i := range 10 {
		ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{
			Timestamp: int64(i * 1000), Open: 100, High: 110, Low: 90, Close: 105, Volume: 1,
		})
	}
	got := ce.GetCandlesDesc("binance", "future", "BTC/USDT", "5m", 100)
	if len(got) != 5 {
		t.Fatalf("expected 5 (capacity limit), got %d", len(got))
	}
	// Newest should be 9000.
	if got[0].Timestamp != 9000 {
		t.Errorf("newest: expected 9000, got %d", got[0].Timestamp)
	}
}

func TestMultipleCloseCallbacks(t *testing.T) {
	ce := newTestEngine()
	var closedTimestamps []int64
	ce.OnCandleClose(func(_ CompositeKey, c candle.Candle) {
		closedTimestamps = append(closedTimestamps, c.Timestamp)
	})

	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{Timestamp: 1000, Open: 100, High: 110, Low: 90, Close: 105, Volume: 10})
	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{Timestamp: 2000, Open: 106, High: 120, Low: 95, Close: 115, Volume: 20})
	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{Timestamp: 3000, Open: 116, High: 130, Low: 105, Close: 125, Volume: 30})

	if len(closedTimestamps) != 2 {
		t.Fatalf("expected 2 close callbacks, got %d", len(closedTimestamps))
	}
	if closedTimestamps[0] != 1000 || closedTimestamps[1] != 2000 {
		t.Errorf("unexpected closed timestamps: %v", closedTimestamps)
	}
}

// ============================================================================
// BUG-001 FIX: GetLatestTimestamp Redis fallback tests
// ============================================================================

// mockRedisStore is a minimal in-memory implementation of RedisLatestTimestampStore for testing.
type mockRedisStore struct {
	data map[string][]candle.Candle
}

func newMockRedisStore() *mockRedisStore {
	return &mockRedisStore{data: make(map[string][]candle.Candle)}
}

func (m *mockRedisStore) SeedCandle(exchange, marketType, symbol, tf string, c candle.Candle) {
	key := exchange + ":" + marketType + ":" + symbol + ":" + tf
	m.data[key] = append(m.data[key], c)
	// Sort descending by timestamp
	sort.Slice(m.data[key], func(i, j int) bool {
		return m.data[key][i].Timestamp > m.data[key][j].Timestamp
	})
}

func (m *mockRedisStore) GetCandlesDesc(_ context.Context, exchange, marketType, symbol, timeframe string, limit int) ([]candle.Candle, error) {
	key := exchange + ":" + marketType + ":" + symbol + ":" + timeframe
	candles := m.data[key]
	if limit > 0 && limit < len(candles) {
		return candles[:limit], nil
	}
	return candles, nil
}

// TestGetLatestTimestamp_BufferHit verifies buffer returns latest timestamp.
func TestGetLatestTimestamp_BufferHit(t *testing.T) {
	ce := newTestEngine()
	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{Timestamp: 1779058800000})

	ts, ok := ce.GetLatestTimestamp(t.Context(), "binance", "future", "BTC/USDT", "5m")
	if !ok {
		t.Fatal("expected timestamp from buffer")
	}
	if ts != 1779058800000 {
		t.Errorf("expected 1779058800000, got %d", ts)
	}
}

// TestGetLatestTimestamp_BufferMiss_RedisFallback verifies Redis fallback when buffer is empty.
func TestGetLatestTimestamp_BufferMiss_RedisFallback(t *testing.T) {
	mockStore := newMockRedisStore()
	mockStore.SeedCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{Timestamp: 1779058800000})

	ce := newTestEngine()
	ce.SetRedisStore(mockStore)

	ts, ok := ce.GetLatestTimestamp(t.Context(), "binance", "future", "BTC/USDT", "5m")
	if !ok {
		t.Fatal("expected timestamp from Redis fallback")
	}
	if ts != 1779058800000 {
		t.Errorf("expected 1779058800000, got %d", ts)
	}
}

// TestGetLatestTimestamp_BufferEmpty_RedisFallback verifies fallback when buffer exists but is empty.
func TestGetLatestTimestamp_BufferEmpty_RedisFallback(t *testing.T) {
	mockStore := newMockRedisStore()
	mockStore.SeedCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{Timestamp: 1779058500000})

	ce := newTestEngine()
	ce.SetRedisStore(mockStore)

	// Buffer is created on first UpdateCandle, but we don't call it — so no buffer
	ts, ok := ce.GetLatestTimestamp(t.Context(), "binance", "future", "BTC/USDT", "5m")
	if !ok {
		t.Fatal("expected timestamp from Redis fallback")
	}
	if ts != 1779058500000 {
		t.Errorf("expected 1779058500000, got %d", ts)
	}
}

// TestGetLatestTimestamp_NoBufferNoRedis verifies (0, false) when both are empty.
func TestGetLatestTimestamp_NoBufferNoRedis(t *testing.T) {
	ce := newTestEngine()
	// No Redis store configured

	_, ok := ce.GetLatestTimestamp(t.Context(), "binance", "future", "BTC/USDT", "5m")
	if ok {
		t.Error("expected false when no buffer and no Redis")
	}
}

// TestGetLatestTimestamp_RedisEmpty verifies graceful handling when Redis is empty.
func TestGetLatestTimestamp_RedisEmpty(t *testing.T) {
	mockStore := newMockRedisStore()

	ce := newTestEngine()
	ce.SetRedisStore(mockStore)

	_, ok := ce.GetLatestTimestamp(t.Context(), "binance", "future", "BTC/USDT", "5m")
	if ok {
		t.Error("expected false when Redis is empty")
	}
}

// cancelAwareRedisStore records the context its read actually receives. A store built on
// context.Background() would see a deadline error after the 3s fallback ceiling; the caller's
// canceled context must reach the read immediately instead.
type cancelAwareRedisStore struct {
	observed error
}

func (s *cancelAwareRedisStore) GetCandlesDesc(ctx context.Context, _, _, _, _ string, _ int) ([]candle.Candle, error) {
	s.observed = ctx.Err()
	if s.observed != nil {
		return nil, s.observed
	}
	<-ctx.Done()
	s.observed = ctx.Err()
	return nil, s.observed
}

func TestGetLatestTimestamp_CallerCancellationReachesRedisRead(t *testing.T) {
	store := &cancelAwareRedisStore{}
	ce := newTestEngine()
	ce.SetRedisStore(store)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	_, ok := ce.GetLatestTimestamp(ctx, "binance", "future", "BTC/USDT", "5m")
	if ok {
		t.Fatal("a canceled read must not report a timestamp")
	}
	if !errors.Is(store.observed, context.Canceled) {
		t.Fatalf("Redis read observed %v, want the caller's context.Canceled — the fallback did not inherit ctx", store.observed)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("GetLatestTimestamp took %v after cancellation; it waited on its own deadline", elapsed)
	}
}

// TestHasBucketReportsOnlyARetainedExactBucket pins the cheap admission check the operator re-proof
// endpoint uses: the ring must hold the EXACT bucket, not merely the key or a neighbour.
func TestHasBucketReportsOnlyARetainedExactBucket(t *testing.T) {
	t.Parallel()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "REPROOF/USDT"
	)
	step := int64(5 * 60 * 1000)
	ts := candle.BucketTimestamp(time.Now().Add(-time.Hour).UnixMilli(), "5m")
	ce := newTestEngine()
	ce.UpdateCandle(exchange, market, symbol, "5m", candle.Candle{Timestamp: ts, Open: 1, Close: 1, Volume: 1})

	if !ce.HasBucket(exchange, market, symbol, "5m", ts) {
		t.Fatal("a retained bucket was reported missing")
	}
	if ce.HasBucket(exchange, market, symbol, "5m", ts-step) {
		t.Fatal("an absent bucket was reported retained")
	}
	if ce.HasBucket(exchange, market, symbol, "15m", ts) {
		t.Fatal("a bucket from another timeframe was reported retained")
	}
	if ce.HasBucket(exchange, market, "OTHER/USDT", "5m", ts) {
		t.Fatal("a bucket from another symbol was reported retained")
	}
}

// TestMarkOfReportsOneRetainedBucketMark pins the cheap mark read the inline proof uses: it names
// the bucket's cause and refuses a timestamp the ring does not hold.
func TestMarkOfReportsOneRetainedBucketMark(t *testing.T) {
	t.Parallel()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "MARKOF/USDT"
		tf       = "5m"
	)
	ts := candle.BucketTimestamp(time.Now().Add(-time.Hour).UnixMilli(), tf)
	ce := newTestEngine()
	ce.UpdateCandle(exchange, market, symbol, tf, candle.Candle{
		Timestamp: ts, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 10,
		HasGap: true, GapKind: candle.GapProvisional,
	})

	mark, ok := ce.MarkOf(exchange, market, symbol, tf, ts)
	if !ok {
		t.Fatal("a retained bucket has no mark")
	}
	if !mark.HasGap || mark.GapKind != candle.GapProvisional || mark.Cause != "provisional" || mark.Timestamp != ts {
		t.Fatalf("mark = %+v, want the retained provisional mark", mark)
	}
	if _, ok := ce.MarkOf(exchange, market, symbol, tf, ts-int64(5*60*1000)); ok {
		t.Fatal("an absent bucket reported a mark")
	}
}

// TestClosedBucketMarkedRequestsPostCloseRepairOnNativeClose pins the native close path: when a
// newer frame pushes a bucket carrying a mark out of the head, the mark gets a targeted post-close
// repair. Without it, a bucket that was open during the boot repair (non-authoritative snapshot,
// no confirmation) stays provisional forever; the next frame only rebuilds its ancestors.
func TestClosedBucketMarkedRequestsPostCloseRepairOnNativeClose(t *testing.T) {
	t.Parallel()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "CLOSEMARK/USDT"
		tf       = "5m"
	)
	step := int64(5 * 60 * 1000)
	closedTS := candle.BucketTimestamp(time.Now().Add(-time.Hour).UnixMilli(), tf)

	for _, tc := range []struct {
		name   string
		marked bool
	}{
		{name: "marked bucket requests", marked: true},
		{name: "clean bucket stays silent", marked: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ce := newTestEngine()
			ce.UpdateCandle(exchange, market, symbol, tf, candle.Candle{
				Timestamp: closedTS, Open: 1, High: 2, Low: 0.5, Close: 1.5,
				Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
				Source: string(candle.CandleMergeSourceWSKline), Final: true, FinalKnown: true,
				HasGap: tc.marked, GapKind: candle.GapProvisional,
			})

			var requested []int64
			ce.OnClosedBucketMarked(func(key CompositeKey, ts int64) {
				if key != (CompositeKey{exchange, market, symbol, tf}) {
					t.Errorf("post-close repair requested for %+v", key)
				}
				requested = append(requested, ts)
			})
			ce.UpdateCandle(exchange, market, symbol, tf, candle.Candle{
				Timestamp: closedTS + step, Open: 1.5, High: 2, Low: 1, Close: 1.8,
				Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
				Source: string(candle.CandleMergeSourceWSKline), Final: true, FinalKnown: true,
			})

			if tc.marked {
				if len(requested) != 1 || requested[0] != closedTS {
					t.Fatalf("post-close requests = %v, want exactly [%d]", requested, closedTS)
				}
				return
			}
			if len(requested) != 0 {
				t.Fatalf("clean bucket requested a post-close repair: %v", requested)
			}
		})
	}
}
