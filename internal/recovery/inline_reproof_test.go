package recovery

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
	"github.com/marxms/go-whale/internal/candle/engine"
)

// sequenceFiller returns one scripted response per Fill call, repeating the last one.
type sequenceFiller struct {
	results []FillResult
	calls   int
}

func (f *sequenceFiller) Name() string { return "sequence" }
func (f *sequenceFiller) Fill(context.Context, HistorySource, FillRequest) (FillResult, error) {
	index := f.calls
	f.calls++
	if index >= len(f.results) {
		index = len(f.results) - 1
	}
	return f.results[index], nil
}

// inlineMarkedEngine builds a 5m series whose newest bucket carries the boot mark, with its 15m
// parent already rebuilt, and returns the engine, the parent base and the marked timestamp.
func inlineMarkedEngine(t *testing.T) (*engine.CandleEngine, int64, int64) {
	t.Helper()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "INLINE/USDT"
		tf       = "5m"
	)
	step := int64(5 * 60 * 1000)
	base := candle.BucketTimestamp(time.Now().Add(-3*time.Hour).UnixMilli(), "15m")
	ce := engine.NewCandleEngine(map[string]int{"default": 64})
	for i := int64(0); i < 3; i++ {
		ce.UpdateCandle(exchange, market, symbol, tf, candle.Candle{
			Timestamp: base + i*step, Open: 100, High: 110, Low: 90, Close: 105,
			Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
			Source: string(candle.CandleMergeSourceWSKline), Final: true, FinalKnown: true,
		})
		ce.FoldUp(exchange, market, symbol, tf, base+i*step)
	}
	markedTS := base + 2*step
	marks := ce.MarkOpenBucketGapped(exchange, market, tf, []string{symbol})
	if len(marks) != 1 || marks[0].Timestamp != markedTS {
		t.Fatalf("boot mark = %+v, want the newest bucket %d", marks, markedTS)
	}
	ce.RepairAncestors(exchange, market, tf, marks)
	return ce, base, markedTS
}

func newInlineReproofManager(t *testing.T, ce *engine.CandleEngine, filler GapFiller) *Manager {
	t.Helper()
	m := NewManager(EngineStorageWriter{Engine: ce, Store: newRecordingWriter()}, 1, nil)
	m.clientPool = fakeClientPool{}
	m.SetFiller(filler)
	m.reproofSettleDelay = time.Millisecond
	return m
}

func settledRead(timestamp int64) candle.Candle {
	return candle.Candle{
		Timestamp: timestamp, Open: 100, High: 120, Low: 90, Close: 118,
		Volume: 25, TakerBuyVolume: 15, TakerSellVolume: 10,
	}
}

// TestReproofInlineClearsWithTwoIdenticalSettledReads is the end-to-end inline proof: the first
// read keeps the mark, the second independent settled read clears it and rebuilds the ancestor.
// The bucket is drawn from the PRIORITY reserve (bulk would be denied there).
func TestReproofInlineClearsWithTwoIdenticalSettledReads(t *testing.T) {
	t.Parallel()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "INLINE/USDT"
		tf       = "5m"
	)
	ce, base, markedTS := inlineMarkedEngine(t)
	read := settledRead(markedTS)
	filler := &sequenceFiller{results: []FillResult{
		{Historical: []candle.Candle{read}},
		{Historical: []candle.Candle{read}},
	}}
	m := newInlineReproofManager(t, ce, filler)

	// At the reserve: a bulk read would be denied, the inline proof must be admitted.
	now := time.Now()
	m.budget = newRESTBudget(1, 8)
	m.budget.now = func() time.Time { return now }
	m.budget.tokens = m.budget.burst * priorityReserveFraction

	result, err := m.ReproofInline(t.Context(), exchange, market, symbol, tf, markedTS)
	if err != nil {
		t.Fatalf("ReproofInline: %v", err)
	}
	if filler.calls != 2 {
		t.Fatalf("filler calls = %d, want the two inline reads", filler.calls)
	}
	if result.First.Source != string(candle.CandleMergeSourceRESTTotal) ||
		result.First.FetchedAt <= 0 || result.First.RequestedAt <= 0 {
		t.Fatalf("first read not stamped: %+v", result.First)
	}
	if result.Second.RequestedAt <= result.First.FetchedAt {
		t.Fatalf("second RequestedAt %d is not after the first FetchedAt %d — the reads are not independent",
			result.Second.RequestedAt, result.First.FetchedAt)
	}
	if result.Second.FetchedAt <= result.First.FetchedAt {
		t.Fatalf("second FetchedAt %d is not after the first %d", result.Second.FetchedAt, result.First.FetchedAt)
	}

	if mark, ok := ce.MarkOf(exchange, market, symbol, tf, markedTS); !ok || mark.HasGap {
		t.Fatalf("mark after two identical reads = %+v ok=%v, want cleared", mark, ok)
	}
	parent := ce.GetCandleByTimestamp(exchange, market, symbol, "15m", base)
	if parent == nil || parent.Volume != 45 || parent.HasGap {
		t.Fatalf("15m parent = %+v, want volume 45 rebuilt clean", parent)
	}
}

// TestReproofInlineDivergenceKeepsTheMark proves the clearing rule is unchanged: a different
// second record is reported and the mark survives.
func TestReproofInlineDivergenceKeepsTheMark(t *testing.T) {
	t.Parallel()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "INLINE/USDT"
		tf       = "5m"
	)
	ce, _, markedTS := inlineMarkedEngine(t)
	first := settledRead(markedTS)
	diverged := first
	diverged.Close = 117
	filler := &sequenceFiller{results: []FillResult{
		{Historical: []candle.Candle{first}},
		{Historical: []candle.Candle{diverged}},
	}}
	// The store write is what the proof's `confirmed` gate governs: a divergence must NEVER be
	// promoted to the durable tier, where the analyzer reads it.
	store := newRecordingWriter()
	m := NewManager(EngineStorageWriter{Engine: ce, Store: store}, 1, nil)
	m.clientPool = fakeClientPool{}
	m.SetFiller(filler)
	m.reproofSettleDelay = time.Millisecond

	result, err := m.ReproofInline(t.Context(), exchange, market, symbol, tf, markedTS)
	if err != nil {
		t.Fatalf("ReproofInline: %v", err)
	}
	if result.First.Close == result.Second.Close {
		t.Fatalf("the result does not report the observed divergence: %+v", result)
	}
	if mark, ok := ce.MarkOf(exchange, market, symbol, tf, markedTS); !ok || !mark.HasGap {
		t.Fatalf("mark after a divergent second read = %+v ok=%v, want it kept", mark, ok)
	}
	if store.seededBatch != 0 {
		t.Fatalf("a divergent proof wrote %d candles to the durable store, want none", store.seededBatch)
	}
}

// TestReproofInlineBudgetDenied proves the inline proof takes the priority token up front and
// returns the named denial without any fetch when the bucket is empty.
func TestReproofInlineBudgetDenied(t *testing.T) {
	t.Parallel()

	ce, _, markedTS := inlineMarkedEngine(t)
	filler := &sequenceFiller{results: []FillResult{{Historical: []candle.Candle{settledRead(markedTS)}}}}
	m := newInlineReproofManager(t, ce, filler)
	now := time.Now()
	m.budget = newRESTBudget(1, 8)
	m.budget.now = func() time.Time { return now }
	m.budget.tokens = 0

	if _, err := m.ReproofInline(t.Context(), "binance", "future", "INLINE/USDT", "5m", markedTS); !errors.Is(err, ErrReproofBudgetDenied) {
		t.Fatalf("err = %v, want ErrReproofBudgetDenied", err)
	}
	if filler.calls != 0 {
		t.Fatalf("filler calls = %d, want none under a denied budget", filler.calls)
	}
}

// TestReproofInlineHonoursTheDeadline proves the settle spacing is cancellable: the request
// deadline ends the proof between the two reads instead of hanging the HTTP handler.
func TestReproofInlineHonoursTheDeadline(t *testing.T) {
	t.Parallel()

	ce, _, markedTS := inlineMarkedEngine(t)
	filler := &sequenceFiller{results: []FillResult{
		{Historical: []candle.Candle{settledRead(markedTS)}},
		{Historical: []candle.Candle{settledRead(markedTS)}},
	}}
	m := newInlineReproofManager(t, ce, filler)
	m.reproofSettleDelay = 200 * time.Millisecond

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := m.ReproofInline(ctx, "binance", "future", "INLINE/USDT", "5m", markedTS); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if filler.calls != 1 {
		t.Fatalf("filler calls = %d, want the first read before the deadline", filler.calls)
	}
}
