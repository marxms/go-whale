package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/marxms/go-whale/internal/candle"
	"github.com/marxms/go-whale/internal/derivatives"
	logger "github.com/marxms/go-whale/internal/platform/logging"
)

// Expected immature/coarse-series unavailability is declared absence, not an incident: it must
// stay below ERROR and still increment the bounded counter and surface a bounded symbol sample.
func TestDerivativesBatchExpectedCoarseUnavailabilityLogsBelowErrorAndCounts(t *testing.T) {
	store := &canonicalRouteStore{
		mockDerivativesStore: mockDerivativesStore{priceIncrementValue: new(float64)},
	}
	log, sink := logger.NewCapture(logger.LevelDebug)
	var gotTF, gotReason []string
	h := NewMarketDataHandler(store, store, store, "binance", "future",
		candle.NewTimeframeRegistry([]string{"1d"}), log).
		WithMetrics(MarketDataMetrics{SeriesUnavailableTotal: func(timeframe, reason string) {
			gotTF = append(gotTF, timeframe)
			gotReason = append(gotReason, reason)
		}})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		"/api/batch/derivatives-series?timeframe=1d&limit=3&symbols=BTC/USDT", nil)
	rec := httptest.NewRecorder()
	h.GetBatchDerivativesSeries(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", rec.Code, rec.Body.String())
	}
	if len(gotTF) != 1 || gotTF[0] != "1d" || gotReason[0] != "series_unavailable" {
		t.Fatalf("series unavailable metric = %v/%v, want one 1d series_unavailable", gotTF, gotReason)
	}
	found := false
	for _, record := range sink.Records() {
		if !strings.Contains(record.Message, "derivatives batch: symbols failed") {
			continue
		}
		found = true
		if record.Level == logger.LevelError {
			t.Fatalf("expected coarse-series unavailability logged at ERROR: %s", record)
		}
		if v, ok := record.Attr("sample_symbols"); !ok || !strings.Contains(v.String(), "BTC/USDT") {
			t.Fatalf("sample_symbols missing or wrong: %v (ok=%v)", v, ok)
		}
	}
	if !found {
		t.Fatalf("no batch failure log emitted: %v", sink.Records())
	}
}

// A deadline failure keeps ERROR severity.
func TestDerivativesBatchDeadlineRemainsError(t *testing.T) {
	store := &deadlineBatchStore{}
	log, sink := logger.NewCapture(logger.LevelDebug)
	h := NewMarketDataHandler(store, store, store, "binance", "future",
		candle.NewTimeframeRegistry([]string{"1d"}), log)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		"/api/batch/derivatives-series?timeframe=1d&limit=3&symbols=BTC/USDT", nil)
	rec := httptest.NewRecorder()
	h.GetBatchDerivativesSeries(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	level, ok := sink.LevelOf("derivatives batch: symbols failed")
	if !ok || level != logger.LevelError {
		t.Fatalf("deadline log level = %s ok=%v, want ERROR", level, ok)
	}
}

type deadlineBatchStore struct{ mockDerivativesStore }

func (s *deadlineBatchStore) GetSnapshotSeries(context.Context, string, string, string, string, int) ([]*derivatives.DerivativesSnapshot, error) {
	return nil, context.DeadlineExceeded
}

func TestDerivativesMetricTimeframeIsBoundedToRegistry(t *testing.T) {
	h1 := NewMarketDataHandler(nil, nil, nil, "", "", candle.NewTimeframeRegistry([]string{"1d"}))
	if got := h1.derivativesMetricTimeframe("1d"); got != "1d" {
		t.Fatalf("supported timeframe = %q, want 1d", got)
	}
	if got := h1.derivativesMetricTimeframe("arbitrary-cardinality"); got != "invalid" {
		t.Fatalf("unsupported timeframe = %q, want invalid", got)
	}
	h2 := NewMarketDataHandler(nil, nil, nil, "", "", nil)
	if got := h2.derivativesMetricTimeframe(""); got != "unknown" {
		t.Fatalf("empty timeframe = %q, want unknown", got)
	}
	if got := h2.derivativesMetricTimeframe("1d"); got != "invalid" {
		t.Fatalf("timeframe without registry = %q, want invalid", got)
	}

	var gotLabel string
	h := NewMarketDataHandler(&deadlineBatchStore{}, &deadlineBatchStore{}, &deadlineBatchStore{},
		"binance", "future", candle.NewTimeframeRegistry([]string{"1d"})).
		WithMetrics(MarketDataMetrics{SeriesUnavailableTotal: func(timeframe, _ string) {
			gotLabel = timeframe
		}})
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		"/api/batch/derivatives-series?timeframe=evil-label&limit=3&symbols=BTC/USDT", nil)
	rec := httptest.NewRecorder()
	h.GetBatchDerivativesSeries(rec, req)
	if rec.Code != http.StatusOK || gotLabel != "invalid" {
		t.Fatalf("status=%d metric timeframe=%q, want 200 and invalid", rec.Code, gotLabel)
	}
}
