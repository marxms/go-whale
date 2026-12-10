package engine

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"
	"time"

	redisstore "github.com/marxms/go-whale/internal/adapters/outbound/redis"
	"github.com/marxms/go-whale/internal/candle"
)

func TestExpectedBuckets(t *testing.T) {
	const h = int64(3600000)
	tests := []struct {
		name               string
		min, max, tf, want int64
	}{
		{"single bucket", 1000, 1000, h, 1},
		{"two 1h buckets", 0, h, h, 2},
		{"six 1h buckets", 0, 5 * h, h, 6},
		{"invalid tf returns 0 (no phantom gaps)", 0, h, 0, 0},
		{"max<min returns 0", 5 * h, 0, h, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := candle.ExpectedBuckets(tt.min, tt.max, tt.tf); got != tt.want {
				t.Fatalf("candle.ExpectedBuckets(%d,%d,%d) = %d, want %d", tt.min, tt.max, tt.tf, got, tt.want)
			}
		})
	}
}

type fakeScanner struct {
	calls      int
	missing    int64
	gaps       int
	present    int
	gapSymbols []string
	err        error
	// scopes records the arguments of every call, including the optional active set.
	scopes []scannedScope
}

type scannedScope struct {
	exchange, marketType string
	active               map[string]struct{}
}

func (f *fakeScanner) ScanScopeCompleteness(_ context.Context, exchange, marketType, _ string, active map[string]struct{}) (candle.ScopeCompleteness, error) {
	f.calls++
	f.scopes = append(f.scopes, scannedScope{exchange: exchange, marketType: marketType, active: active})
	return candle.ScopeCompleteness{
		MissingBuckets:  f.missing,
		SymbolsWithGaps: f.gaps,
		SymbolsPresent:  f.present,
		GapSymbols:      f.gapSymbols,
	}, f.err
}

type fakeLister struct {
	symbols []redisstore.SymbolInfo
	err     error
}

func (f *fakeLister) GetAllActiveSymbols(_ context.Context) ([]redisstore.SymbolInfo, error) {
	return f.symbols, f.err
}

func TestColdCompletenessMonitor_scanOnce(t *testing.T) {
	tfReg := candle.NewTimeframeRegistry([]string{"1h", "1d"})

	t.Run("scans each DISTINCT scope x timeframe (symbols dedup by scope)", func(t *testing.T) {
		scanner := &fakeScanner{missing: 3, gaps: 1}
		lister := &fakeLister{symbols: []redisstore.SymbolInfo{
			{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT"},
			{Exchange: "binance", MarketType: "future", Symbol: "ETH/USDT"}, // same scope
			{Exchange: "bingx", MarketType: "swap", Symbol: "SOL/USDT"},     // distinct scope
		}}
		m := NewColdCompletenessMonitor(scanner, lister, tfReg, time.Minute)
		if err := m.scanOnce(context.Background()); err != nil {
			t.Fatalf("scanOnce: %v", err)
		}
		if scanner.calls != 4 { // 2 distinct scopes x 2 timeframes
			t.Fatalf("want 4 scope scans, got %d", scanner.calls)
		}
	})

	t.Run("lister error aborts the scan", func(t *testing.T) {
		m := NewColdCompletenessMonitor(&fakeScanner{}, &fakeLister{err: errors.New("redis down")}, tfReg, time.Minute)
		if err := m.scanOnce(context.Background()); err == nil {
			t.Fatal("expected error from lister")
		}
	})

	t.Run("per-scope scan error is skipped, not fatal", func(t *testing.T) {
		scanner := &fakeScanner{err: errors.New("query failed")}
		lister := &fakeLister{symbols: []redisstore.SymbolInfo{{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT"}}}
		m := NewColdCompletenessMonitor(scanner, lister, tfReg, time.Minute)
		if err := m.scanOnce(context.Background()); err != nil {
			t.Fatalf("per-scope errors should not abort scanOnce, got %v", err)
		}
	})
}

// TestColdCompletenessMonitor_PassesOnlyTheScopesActiveSymbols is the consumer half of the
// delisted-symbol fix. The scan can only exempt an inactive symbol if the monitor tells it
// which symbols are still subscribed; the list is already in hand, so this costs no query.
func TestColdCompletenessMonitor_PassesOnlyTheScopesActiveSymbols(t *testing.T) {
	tfReg := candle.NewTimeframeRegistry([]string{"1h"})
	lister := &fakeLister{symbols: []redisstore.SymbolInfo{
		{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT"},
		{Exchange: "binance", MarketType: "future", Symbol: "ETH/USDT"},
		{Exchange: "bingx", MarketType: "swap", Symbol: "SOL/USDT"},
	}}
	scanner := &fakeScanner{}
	m := NewColdCompletenessMonitor(scanner, lister, tfReg, time.Minute)
	if err := m.scanOnce(context.Background()); err != nil {
		t.Fatalf("scanOnce: %v", err)
	}
	want := map[[2]string][]string{
		{"binance", "future"}: {"BTC/USDT", "ETH/USDT"},
		{"bingx", "swap"}:     {"SOL/USDT"},
	}
	if scanner.calls != len(want) {
		t.Fatalf("scope scans=%d want %d", scanner.calls, len(want))
	}
	for _, scanned := range scanner.scopes {
		got := make([]string, 0, len(scanned.active))
		for symbol := range scanned.active {
			got = append(got, symbol)
		}
		sort.Strings(got)
		if expected := want[[2]string{scanned.exchange, scanned.marketType}]; !reflect.DeepEqual(got, expected) {
			t.Fatalf("scope %s/%s active set=%v want %v (nil would exempt nobody)",
				scanned.exchange, scanned.marketType, got, expected)
		}
	}
}

type fakeGapEnqueuer struct {
	calls   []gapEnqueueCall
	bounded []gapEnqueueCall
}

type gapEnqueueCall struct {
	exchange, marketType string
	symbols              []string
	from, to             time.Time
}

func (f *fakeGapEnqueuer) EnqueueBatch(exchange, marketType string, symbols []string, from, to time.Time) {
	f.calls = append(f.calls, gapEnqueueCall{
		exchange: exchange, marketType: marketType,
		symbols: append([]string(nil), symbols...), from: from, to: to,
	})
}

func (f *fakeGapEnqueuer) EnqueueBoundedBatch(exchange, marketType string, symbols []string, from, to time.Time) {
	f.bounded = append(f.bounded, gapEnqueueCall{
		exchange: exchange, marketType: marketType,
		symbols: append([]string(nil), symbols...), from: from, to: to,
	})
}

// TestColdCompletenessEnqueuesBackfillOnInteriorGap is the "never again" half: a
// current head with a hole in the history is fresh by the latest timestamp, so the
// staleness backstop never sees it. The completeness scan does, and must turn it
// into a bounded backfill with a cooldown.
func TestColdCompletenessEnqueuesBackfillOnInteriorGap(t *testing.T) {
	tfReg := candle.NewTimeframeRegistry([]string{"1h"})
	lister := &fakeLister{symbols: []redisstore.SymbolInfo{
		{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT"},
		{Exchange: "binance", MarketType: "future", Symbol: "ETH/USDT"},
	}}
	scanner := &fakeScanner{missing: 5, gaps: 1, present: 2, gapSymbols: []string{"BTC/USDT"}}
	m := NewColdCompletenessMonitor(scanner, lister, tfReg, time.Minute)
	enq := &fakeGapEnqueuer{}
	m.SetGapEnqueuer(enq)
	fixed := time.Date(2026, 12, 10, 4, 0, 0, 0, time.UTC)
	m.now = func() time.Time { return fixed }

	if err := m.scanOnce(context.Background()); err != nil {
		t.Fatalf("scanOnce: %v", err)
	}
	if len(enq.calls) != 1 {
		t.Fatalf("enqueues=%d want 1", len(enq.calls))
	}
	call := enq.calls[0]
	if call.exchange != "binance" || call.marketType != "future" {
		t.Fatalf("scope=%s:%s want binance:future", call.exchange, call.marketType)
	}
	if len(call.symbols) != 1 || call.symbols[0] != "BTC/USDT" {
		t.Fatalf("symbols=%v want only the symbol the scan measured with a gap", call.symbols)
	}
	if want := fixed.Add(-ColdGapEnqueueWindow); !call.from.Equal(want) || !call.to.Equal(fixed) {
		t.Fatalf("window=[%s,%s] want [%s,%s]", call.from, call.to, want, fixed)
	}

	// Within the cooldown the same persistent gap must not re-enqueue the scope.
	if err := m.scanOnce(context.Background()); err != nil {
		t.Fatalf("scanOnce: %v", err)
	}
	if len(enq.calls) != 1 {
		t.Fatalf("cooldown enqueued again: %d", len(enq.calls))
	}

	fixed = fixed.Add(ColdGapEnqueueCooldown)
	m.now = func() time.Time { return fixed }
	if err := m.scanOnce(context.Background()); err != nil {
		t.Fatalf("scanOnce: %v", err)
	}
	if len(enq.calls) != 2 {
		t.Fatalf("after cooldown enqueues=%d want 2", len(enq.calls))
	}
}

// TestColdCompletenessDoesNotEnqueueWithoutGap keeps the trigger honest: a complete
// scope must never spend REST budget.
func TestColdCompletenessDoesNotEnqueueWithoutGap(t *testing.T) {
	tfReg := candle.NewTimeframeRegistry([]string{"1h"})
	lister := &fakeLister{symbols: []redisstore.SymbolInfo{{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT"}}}
	m := NewColdCompletenessMonitor(&fakeScanner{missing: 0, present: 1}, lister, tfReg, time.Minute)
	enq := &fakeGapEnqueuer{}
	m.SetGapEnqueuer(enq)
	if err := m.scanOnce(context.Background()); err != nil {
		t.Fatalf("scanOnce: %v", err)
	}
	if len(enq.calls) != 0 {
		t.Fatalf("a complete scope enqueued %d backfill(s)", len(enq.calls))
	}
}
