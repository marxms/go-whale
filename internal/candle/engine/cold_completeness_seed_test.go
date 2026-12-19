package engine

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	redisstore "github.com/marxms/go-whale/internal/adapters/outbound/redis"
	"github.com/marxms/go-whale/internal/candle"
)

type fakeSeedTracker struct {
	seeding map[string]bool
}

func (f *fakeSeedTracker) IsSeeding(exchange, marketType, symbol string) bool {
	return f.seeding[strings.ToUpper(exchange+":"+marketType+":"+symbol)]
}

func TestColdCompletenessSkipsSeedInFlightAndRetriesAfterClear(t *testing.T) {
	tfReg := candle.NewTimeframeRegistry([]string{"5m"})
	lister := &fakeLister{symbols: []redisstore.SymbolInfo{
		{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT"},
		{Exchange: "binance", MarketType: "future", Symbol: "STAR/USDT"},
	}}
	scanner := &fakeBucketScanner{
		fakeScanner: &fakeScanner{missing: 2, gaps: 2, present: 2, gapSymbols: []string{"BTC/USDT", "STAR/USDT"}},
		buckets: map[string][]candle.GapBucket{
			"5m": {
				{Symbol: "BTC/USDT", Timestamp: 1796880000000},
				{Symbol: "STAR/USDT", Timestamp: 1796880000000},
			},
		},
	}
	m := NewColdCompletenessMonitor(scanner, lister, tfReg, time.Minute)
	enq := &fakeTargetedEnqueuer{}
	m.SetGapEnqueuer(enq)
	tracker := &fakeSeedTracker{seeding: map[string]bool{"BINANCE:FUTURE:STAR/USDT": true}}
	m.SetSeedTracker(tracker)
	m.now = func() time.Time { return time.Date(2026, 12, 10, 6, 0, 0, 0, time.UTC) }
	var skipped float64
	var gauge float64 = -1
	m.SetMetrics(Metrics{
		ColdSeedInflightSkippedTotal: func(_, _, _ string, n float64) { skipped += n },
		ColdMissingBuckets:           func(_, _, _ string, v float64) { gauge = v },
	})

	if err := m.scanOnce(context.Background()); err != nil {
		t.Fatalf("scanOnce: %v", err)
	}
	if len(enq.targeted) != 1 || enq.targeted[0].symbol != "BTC/USDT" {
		t.Fatalf("targeted during seed = %+v, want only BTC/USDT", enq.targeted)
	}
	if skipped != 1 {
		t.Fatalf("seed inflight skipped metric = %v, want 1", skipped)
	}
	if gauge != 1 {
		t.Fatalf("cold_missing gauge during seed = %v, want 1 (seed bucket excluded)", gauge)
	}
	// Fallback window batch must filter in-flight seeds too.
	fallback := &fakeGapEnqueuer{}
	m.SetGapEnqueuer(fallback)
	m.enqueueGapBackfill([2]string{"binance", "future"}, 2, map[string]struct{}{"STAR/USDT": {}})
	if len(fallback.calls) != 0 {
		t.Fatalf("fallback enqueued while STAR seeding: %+v", fallback.calls)
	}
	// Restore targeted enqueuer for the post-seed scan below.
	m.SetGapEnqueuer(enq)

	// The seed finished (or failed) and cleared the mark: the next scan must see the real gap.
	tracker.seeding = nil
	enq.targeted = nil
	if err := m.scanOnce(context.Background()); err != nil {
		t.Fatalf("scanOnce after seed: %v", err)
	}
	got := map[string]bool{}
	for _, call := range enq.targeted {
		got[call.symbol] = true
	}
	if !got["STAR/USDT"] || !got["BTC/USDT"] {
		t.Fatalf("targeted after seed clear = %+v, want both gaps enqueued", enq.targeted)
	}
}

// TestColdCompletenessSeedClearsStaleGauges covers the second scan after a seeded scope
// settles: the exact scan returning zero repairable buckets must reset the gauges to 0
// rather than leaving the previous scan's non-zero values on the dashboard.
func TestColdCompletenessSeedClearsStaleGauges(t *testing.T) {
	tfReg := candle.NewTimeframeRegistry([]string{"5m"})
	lister := &fakeLister{symbols: []redisstore.SymbolInfo{
		{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT"},
		{Exchange: "binance", MarketType: "future", Symbol: "ETH/USDT"},
		{Exchange: "binance", MarketType: "future", Symbol: "STAR/USDT"},
	}}
	scanner := &fakeBucketScanner{
		fakeScanner: &fakeScanner{missing: 0, gaps: 0, present: 3},
		buckets:     map[string][]candle.GapBucket{},
	}
	m := NewColdCompletenessMonitor(scanner, lister, tfReg, time.Minute)
	m.SetGapEnqueuer(&fakeTargetedEnqueuer{})
	m.now = func() time.Time { return time.Date(2026, 12, 10, 6, 0, 0, 0, time.UTC) }
	var missing, withGaps, absent float64 = -1, -1, -1
	m.SetMetrics(Metrics{
		ColdMissingBuckets:  func(_, _, _ string, v float64) { missing = v },
		ColdSymbolsWithGaps: func(_, _, _ string, v float64) { withGaps = v },
		ColdSymbolsAbsent:   func(_, _, _ string, v float64) { absent = v },
	})

	// First pass with no seeds: two gaps and every symbol present.
	scanner.missing, scanner.gaps, scanner.present = 2, 2, 3
	scanner.buckets["5m"] = []candle.GapBucket{
		{Symbol: "BTC/USDT", Timestamp: 1796880000000},
		{Symbol: "ETH/USDT", Timestamp: 1796880000000},
	}
	if err := m.scanOnce(context.Background()); err != nil {
		t.Fatalf("scanOnce: %v", err)
	}
	if missing != 2 || withGaps != 2 || absent != 0 {
		t.Fatalf("gauges before seed = missing %v / withGaps %v / absent %v, want 2/2/0", missing, withGaps, absent)
	}

	// A seed starts while the gaps are gone: the exact scan returns no buckets and the
	// gauges must drop to 0; seeding symbols leave the absent denominator, so the two
	// non-seeding symbols still count as absent when the tier has no rows.
	tracker := &fakeSeedTracker{seeding: map[string]bool{"BINANCE:FUTURE:STAR/USDT": true}}
	m.SetSeedTracker(tracker)
	scanner.missing, scanner.gaps, scanner.present = 0, 0, 0
	scanner.buckets["5m"] = nil
	if err := m.scanOnce(context.Background()); err != nil {
		t.Fatalf("scanOnce with seed: %v", err)
	}
	if missing != 0 || withGaps != 0 {
		t.Fatalf("gauges during seed = missing %v / withGaps %v, want 0/0 (stale values must reset)", missing, withGaps)
	}
	if absent != 2 {
		t.Fatalf("cold_symbols_absent during seed = %v, want 2 (non-seeding symbols still count)", absent)
	}

	// Seed done: the absent gauge returns to the aggregate measurement.
	tracker.seeding = nil
	scanner.present = 3
	if err := m.scanOnce(context.Background()); err != nil {
		t.Fatalf("scanOnce after seed: %v", err)
	}
	if absent != 0 {
		t.Fatalf("cold_symbols_absent after seed = %v, want 0", absent)
	}
}

type signalLister struct {
	inner  fakeLister
	once   sync.Once
	called chan struct{}
}

func (s *signalLister) GetAllActiveSymbols(ctx context.Context) ([]redisstore.SymbolInfo, error) {
	s.once.Do(func() { close(s.called) })
	return s.inner.GetAllActiveSymbols(ctx)
}

func TestColdCompletenessStartHonorsInitialScanDelay(t *testing.T) {
	lister := &signalLister{
		inner:  fakeLister{symbols: []redisstore.SymbolInfo{{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT"}}},
		called: make(chan struct{}),
	}
	m := NewColdCompletenessMonitor(&fakeScanner{}, lister, candle.NewTimeframeRegistry([]string{"5m"}), time.Hour)
	m.SetInitialScanDelay(30 * time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m.Start(ctx)

	select {
	case <-lister.called:
		t.Fatal("first scan ran before the configured initial delay elapsed")
	case <-time.After(10 * time.Millisecond):
	}
	select {
	case <-lister.called:
	case <-time.After(2 * time.Second):
		t.Fatal("first scan did not run after the initial delay")
	}
	cancel()
	m.Wait()
}

func TestColdCompletenessStartExitsWhenCanceledDuringInitialDelay(t *testing.T) {
	lister := &signalLister{called: make(chan struct{})}
	m := NewColdCompletenessMonitor(&fakeScanner{}, lister, candle.NewTimeframeRegistry([]string{"5m"}), time.Hour)
	m.SetInitialScanDelay(time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	m.Start(ctx)
	cancel()

	done := make(chan struct{})
	go func() {
		m.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not exit when canceled during the initial delay")
	}
	select {
	case <-lister.called:
		t.Fatal("scan ran despite cancellation during the initial delay")
	default:
	}
}
