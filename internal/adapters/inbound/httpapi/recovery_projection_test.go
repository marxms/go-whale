package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
	"github.com/marxms/go-whale/internal/candle/engine"
	"github.com/marxms/go-whale/internal/recovery"
)

type projectionSymbols struct {
	symbols []string
	err     error
}

func (s projectionSymbols) GetActiveSymbols(_ context.Context, _, _ string) ([]string, error) {
	return s.symbols, s.err
}

type projectionMarks struct {
	marks       []engine.NewestBucketMark
	gotExchange string
	gotMarket   string
	gotSymbols  []string
	gotTF       []string
}

func (m *projectionMarks) NewestBucketMarks(exchange, marketType string, symbols, timeframes []string) []engine.NewestBucketMark {
	m.gotExchange, m.gotMarket = exchange, marketType
	m.gotSymbols, m.gotTF = symbols, timeframes
	return m.marks
}

type projectionRepairs struct {
	snapshot    recovery.PendingRepairSnapshot
	gotExchange string
	gotMarket   string
	gotLimit    int
}

func (r *projectionRepairs) PendingRepairs(exchange, marketType string, limit int) recovery.PendingRepairSnapshot {
	r.gotExchange, r.gotMarket, r.gotLimit = exchange, marketType, limit
	return r.snapshot
}

func projectionRouter(
	t *testing.T,
	symbols []string,
	marks *projectionMarks,
	repairs *projectionRepairs,
) http.Handler {
	t.Helper()
	return NewRouterWithMetrics(
		ReadPorts{
			Symbols:        projectionSymbols{symbols: symbols},
			RecoveryMarks:  marks,
			PendingRepairs: repairs,
		},
		"binance", "future", nil,
		nil, nil, nil,
		candle.NewTimeframeRegistry([]string{"5m"}),
		nil, nil, nil,
	)
}

// countsTotal is the property the operator reads: the state counts partition the whole grid.
func countsTotal(c RecoveryProjectionCounts) int {
	return c.Proven + c.InRepair + c.Unproven + c.NoData
}

func projectionGet(t *testing.T, h http.Handler, target string) (int, RecoveryProjectionResponse) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, target, nil))

	var body RecoveryProjectionResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("GET %s returned %d with unreadable body %q: %v", target, rec.Code, rec.Body.String(), err)
	}
	return rec.Code, body
}

// The payload is a sparse projection: PROVEN and NO_DATA are counts only, UNPROVEN and IN_REPAIR
// are cells, and a pending repair on an older bucket is a cell of its own rather than a second
// state for the newest bucket.
func TestRecoveryProjectionCountsAndSparseCells(t *testing.T) {
	now := time.Now().UnixMilli()
	marks := &projectionMarks{marks: []engine.NewestBucketMark{
		{Symbol: "BTC/USDT", Timeframe: "5m", Timestamp: now - 60*60_000},
		{Symbol: "ETH/USDT", Timeframe: "5m", Timestamp: now - 30*60_000, HasGap: true, Cause: "provisional"},
	}}
	nextAttempt := time.Now().Add(10 * time.Second)
	repairs := &projectionRepairs{snapshot: recovery.PendingRepairSnapshot{
		Repairs: []recovery.PendingRepair{{
			ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m",
			Bucket: now - 90*60_000, State: recovery.PendingRepairDelayed, NextAttemptAt: nextAttempt,
		}},
		Total: 1,
	}}

	h := projectionRouter(t, []string{"BTC/USDT", "ETH/USDT", "SOL/USDT"}, marks, repairs)
	code, body := projectionGet(t, h, "/api/recovery/projection?exchange=binance&marketType=future")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	if body.Exchange != "binance" || body.MarketType != "future" || body.Limit != 50 {
		t.Fatalf("scope = %s:%s limit=%d, want binance:future limit=50", body.Exchange, body.MarketType, body.Limit)
	}
	// The counts are a partition of the GRID (3 symbols × 1 timeframe). The repair names an older
	// bucket, so it is not a grid state: it is reported separately as pendingRepairs.
	wantCounts := RecoveryProjectionCounts{Proven: 1, Unproven: 1, NoData: 1}
	if body.Counts != wantCounts {
		t.Fatalf("counts = %+v, want %+v", body.Counts, wantCounts)
	}
	if got := countsTotal(body.Counts); got != 3 {
		t.Fatalf("counts sum = %d, want the grid 3 (3 symbols × 1 timeframe)", got)
	}
	if body.PendingRepairs != 1 {
		t.Fatalf("pendingRepairs = %d, want 1: the old-bucket repair is outside the grid", body.PendingRepairs)
	}
	if len(body.Cells) != 2 {
		t.Fatalf("cells = %d, want the UNPROVEN and IN_REPAIR cells only: %+v", len(body.Cells), body.Cells)
	}

	inRepair := body.Cells[0]
	if inRepair.State != "IN_REPAIR" || inRepair.Symbol != "BTC/USDT" || inRepair.Bucket != now-90*60_000 {
		t.Fatalf("first cell = %+v, want the older IN_REPAIR bucket worst-first", inRepair)
	}
	if inRepair.NextAttemptAt != nextAttempt.UnixMilli() {
		t.Fatalf("nextAttemptAt = %d, want %d", inRepair.NextAttemptAt, nextAttempt.UnixMilli())
	}

	unproven := body.Cells[1]
	if unproven.State != "UNPROVEN" || unproven.Symbol != "ETH/USDT" || unproven.Cause != "provisional" {
		t.Fatalf("second cell = %+v, want ETH/USDT UNPROVEN provisional", unproven)
	}
	// The handler stamps now at request time, so a few milliseconds of test latency are
	// expected; the age must still be the bucket's, not the request's.
	if unproven.AgeMs < 30*60_000 || unproven.AgeMs > 30*60_000+5_000 {
		t.Fatalf("ageMs = %d, want the 30-minute bucket age", unproven.AgeMs)
	}

	if marks.gotExchange != "binance" || marks.gotMarket != "future" {
		t.Fatalf("mark source scope = %s:%s, want binance:future", marks.gotExchange, marks.gotMarket)
	}
	if len(marks.gotSymbols) != 3 || len(marks.gotTF) != 1 || marks.gotTF[0] != "5m" {
		t.Fatalf("mark source fleet = %v x %v, want the three symbols and the configured timeframe", marks.gotSymbols, marks.gotTF)
	}
	if repairs.gotExchange != "binance" || repairs.gotMarket != "future" {
		t.Fatalf("repair source scope = %s:%s, want binance:future", repairs.gotExchange, repairs.gotMarket)
	}

	// The new field is additive and named for the operator; a tag typo would hide it.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		"/api/recovery/projection?exchange=binance&marketType=future", nil))
	var raw map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("raw projection body: %v", err)
	}
	if raw["pendingRepairs"] != float64(1) {
		t.Fatalf("JSON pendingRepairs = %v, want 1", raw["pendingRepairs"])
	}
}

// TestRecoveryProjectionCountsPartitionTheGrid pins the arithmetic the production over-count
// broke: the four counts sum EXACTLY to symbols × timeframes. A repair on an older bucket is a
// cell and a pendingRepairs entry, never a fifth grid state; a repair on the newest bucket is the
// grid cell's IN_REPAIR.
func TestRecoveryProjectionCountsPartitionTheGrid(t *testing.T) {
	now := time.Now().UnixMilli()
	symbols := []string{"A/USDT", "B/USDT"}
	timeframes := []string{"5m", "15m", "1h"}
	marks := []engine.NewestBucketMark{
		{Symbol: "A/USDT", Timeframe: "5m", Timestamp: now - 5*60_000},
		{Symbol: "A/USDT", Timeframe: "15m", Timestamp: now - 15*60_000, HasGap: true, Cause: "provisional"},
		{Symbol: "B/USDT", Timeframe: "5m", Timestamp: now - 5*60_000, HasGap: true, Cause: "provisional"},
	}
	repairs := recovery.PendingRepairSnapshot{Repairs: []recovery.PendingRepair{
		// Older bucket: outside the grid.
		{ExchangeID: "binance", MarketType: "future", Symbol: "A/USDT", Timeframe: "5m", Bucket: now - 60*60_000},
		// Newest bucket: the grid cell for B/5m.
		{ExchangeID: "binance", MarketType: "future", Symbol: "B/USDT", Timeframe: "5m", Bucket: now - 5*60_000},
	}}

	body := buildRecoveryProjection("binance", "future", symbols, timeframes, marks, repairs, 50, now)

	// A/5m PROVEN, A/15m UNPROVEN, B/5m IN_REPAIR (its newest repair claims the cell), and the
	// three unmarked pairs NO_DATA. The old-bucket repair is outside the grid.
	want := RecoveryProjectionCounts{Proven: 1, InRepair: 1, Unproven: 1, NoData: 3}
	if body.Counts != want {
		t.Fatalf("counts = %+v, want %+v", body.Counts, want)
	}
	if got := countsTotal(body.Counts); got != len(symbols)*len(timeframes) {
		t.Fatalf("counts sum = %d, want the grid %d (2 symbols × 3 timeframes)", got, len(symbols)*len(timeframes))
	}
	if body.PendingRepairs != 1 {
		t.Fatalf("pendingRepairs = %d, want 1 older-bucket repair outside the grid", body.PendingRepairs)
	}
	if len(body.Cells) != 3 {
		t.Fatalf("cells = %d, want 3 (1 UNPROVEN + 1 newest IN_REPAIR + 1 outside-grid repair): %+v",
			len(body.Cells), body.Cells)
	}
}

// A pending repair that names the newest bucket IS the state of that cell: the bucket must not be
// counted as UNPROVEN and the repair must not appear twice.
func TestRecoveryProjectionPendingRepairClaimsTheNewestBucket(t *testing.T) {
	now := time.Now().UnixMilli()
	bucket := now - 5*60_000
	nextAttempt := time.Now().Add(15 * time.Second)
	marks := &projectionMarks{marks: []engine.NewestBucketMark{{
		Symbol: "BTC/USDT", Timeframe: "5m", Timestamp: bucket, HasGap: true, Cause: "provisional",
	}}}
	repairs := &projectionRepairs{snapshot: recovery.PendingRepairSnapshot{
		Repairs: []recovery.PendingRepair{{
			ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m",
			Bucket: bucket, State: recovery.PendingRepairDelayed, NextAttemptAt: nextAttempt,
		}},
		Total: 1,
	}}

	h := projectionRouter(t, []string{"BTC/USDT"}, marks, repairs)
	code, body := projectionGet(t, h, "/api/recovery/projection?exchange=binance&marketType=future")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	if body.Counts.InRepair != 1 || body.Counts.Unproven != 0 || body.Counts.Proven != 0 {
		t.Fatalf("counts = %+v, want the cell counted once as IN_REPAIR", body.Counts)
	}
	if got := countsTotal(body.Counts); got != 1 {
		t.Fatalf("counts sum = %d, want the grid 1 (1 symbol × 1 timeframe)", got)
	}
	if body.PendingRepairs != 0 {
		t.Fatalf("pendingRepairs = %d, want 0: the newest bucket IS the grid cell", body.PendingRepairs)
	}
	if len(body.Cells) != 1 {
		t.Fatalf("cells = %d, want one: %+v", len(body.Cells), body.Cells)
	}
	cell := body.Cells[0]
	if cell.State != "IN_REPAIR" || cell.Cause != "provisional" || cell.NextAttemptAt != nextAttempt.UnixMilli() {
		t.Fatalf("cell = %+v, want IN_REPAIR with the known cause and next attempt", cell)
	}
}

// Worst-first means the oldest bucket leads, because that is the cell that has been unproven the
// longest.
func TestRecoveryProjectionOrdersCellsWorstFirstByAge(t *testing.T) {
	now := time.Now().UnixMilli()
	marks := &projectionMarks{marks: []engine.NewestBucketMark{
		{Symbol: "A/USDT", Timeframe: "5m", Timestamp: now - 10*60_000, HasGap: true, Cause: "provisional"},
		{Symbol: "B/USDT", Timeframe: "5m", Timestamp: now - 50*60_000, HasGap: true, Cause: "provisional"},
		{Symbol: "C/USDT", Timeframe: "5m", Timestamp: now - 30*60_000, HasGap: true, Cause: "provisional"},
	}}

	h := projectionRouter(t, []string{"A/USDT", "B/USDT", "C/USDT"}, marks, &projectionRepairs{})
	_, body := projectionGet(t, h, "/api/recovery/projection?exchange=binance&marketType=future")
	if len(body.Cells) != 3 {
		t.Fatalf("cells = %d, want 3", len(body.Cells))
	}
	want := []string{"B/USDT", "C/USDT", "A/USDT"}
	for i, symbol := range want {
		if body.Cells[i].Symbol != symbol {
			t.Fatalf("cells[%d] = %s, want %s (worst-first)", i, body.Cells[i].Symbol, symbol)
		}
	}
	for i := 1; i < len(body.Cells); i++ {
		if body.Cells[i-1].AgeMs <= body.Cells[i].AgeMs {
			t.Fatalf("ages are not descending: %d <= %d", body.Cells[i-1].AgeMs, body.Cells[i].AgeMs)
		}
	}
}

// The payload is capped: the default keeps the detail short, and a caller asking for more than
// the hard cap still receives at most 500 cells while the counts report the whole fleet.
func TestRecoveryProjectionClampsTheLimit(t *testing.T) {
	now := time.Now().UnixMilli()
	cases := []struct {
		name      string
		query     string
		symbols   int
		wantLimit int
	}{
		{name: "default", query: "", symbols: 60, wantLimit: 50},
		{name: "hard cap", query: "&limit=1000", symbols: 600, wantLimit: 500},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			symbols := make([]string, tc.symbols)
			marks := make([]engine.NewestBucketMark, tc.symbols)
			for i := range symbols {
				symbols[i] = fmt.Sprintf("S%d/USDT", i)
				marks[i] = engine.NewestBucketMark{
					Symbol: symbols[i], Timeframe: "5m", Timestamp: now - int64(i+1)*60_000,
					HasGap: true, Cause: "provisional",
				}
			}

			h := projectionRouter(t, symbols, &projectionMarks{marks: marks}, &projectionRepairs{})
			code, body := projectionGet(t, h,
				"/api/recovery/projection?exchange=binance&marketType=future"+tc.query)
			if code != http.StatusOK {
				t.Fatalf("status = %d, want 200", code)
			}
			if body.Limit != tc.wantLimit {
				t.Fatalf("limit = %d, want %d", body.Limit, tc.wantLimit)
			}
			if len(body.Cells) != tc.wantLimit {
				t.Fatalf("cells = %d, want %d", len(body.Cells), tc.wantLimit)
			}
			if body.Counts.Unproven != tc.symbols {
				t.Fatalf("unproven = %d, want the whole fleet of %d", body.Counts.Unproven, tc.symbols)
			}
			if !body.Truncated {
				t.Fatal("Truncated = false, want true when cells were cut")
			}
		})
	}
}

func TestRecoveryProjectionRejectsAMissingOrInvalidScope(t *testing.T) {
	h := projectionRouter(t, []string{"BTC/USDT"}, &projectionMarks{}, &projectionRepairs{})
	cases := []string{
		"/api/recovery/projection?marketType=future",
		"/api/recovery/projection?exchange=binance",
		"/api/recovery/projection?exchange=binance&marketType=banana",
	}
	for _, target := range cases {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, target, nil))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("GET %s = %d, want 400: %s", target, rec.Code, rec.Body.String())
		}
	}
}

func TestRecoveryProjectionServesAnEmptyScope(t *testing.T) {
	h := projectionRouter(t, nil, &projectionMarks{}, &projectionRepairs{})
	code, body := projectionGet(t, h, "/api/recovery/projection?exchange=binance&marketType=future")
	if code != http.StatusOK {
		t.Fatalf("status = %d, want 200", code)
	}
	if body.Counts != (RecoveryProjectionCounts{}) {
		t.Fatalf("counts = %+v, want all zero", body.Counts)
	}
	if len(body.Cells) != 0 {
		t.Fatalf("cells = %d, want none", len(body.Cells))
	}
	if body.Truncated {
		t.Fatal("Truncated = true, want false")
	}
}

// Without both read sources the route must not exist; a half-wired endpoint would report an empty
// fleet as a proven one.
func TestRecoveryProjectionRouteIsNotMountedWithoutItsSources(t *testing.T) {
	h := NewRouterWithMetrics(
		ReadPorts{Symbols: projectionSymbols{symbols: []string{"BTC/USDT"}}},
		"binance", "future", nil,
		nil, nil, nil,
		candle.NewTimeframeRegistry([]string{"5m"}),
		nil, nil, nil,
	)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		"/api/recovery/projection?exchange=binance&marketType=future", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 when the projection is not wired: %s", rec.Code, rec.Body.String())
	}
}
