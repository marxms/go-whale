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
