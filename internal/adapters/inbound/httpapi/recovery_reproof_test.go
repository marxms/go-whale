package httpapi

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
	"github.com/marxms/go-whale/internal/candle/engine"
	logger "github.com/marxms/go-whale/internal/platform/logging"
	"github.com/marxms/go-whale/internal/recovery"
)

type reproofEngineFake struct {
	retained  bool
	mark      engine.NewestBucketMark
	gotSymbol string
	gotBucket int64
	calls     int
}

func (e *reproofEngineFake) HasBucket(_, _, symbol, _ string, bucket int64) bool {
	e.calls++
	e.gotSymbol = symbol
	e.gotBucket = bucket
	return e.retained
}

func (e *reproofEngineFake) MarkOf(_, _, _, _ string, _ int64) (engine.NewestBucketMark, bool) {
	if !e.retained {
		return engine.NewestBucketMark{}, false
	}
	return e.mark, true
}

type reproofInlineFake struct {
	result recovery.InlineReproofResult
	err    error
	calls  int
	block  bool
}

func (f *reproofInlineFake) ReproofInline(ctx context.Context, _, _, _, _ string, _ int64) (recovery.InlineReproofResult, error) {
	f.calls++
	if f.block {
		<-ctx.Done()
		return recovery.InlineReproofResult{}, ctx.Err()
	}
	return f.result, f.err
}

type reproofEnqueuerFake struct {
	enqueued  bool
	err       error
	calls     int
	gotReason string
	gotBucket int64
	gotSymbol string
}

func (e *reproofEnqueuerFake) RequestReproof(_, _, symbol, _ string, bucket int64, reason string) (bool, error) {
	e.calls++
	e.gotSymbol = symbol
	e.gotBucket = bucket
	e.gotReason = reason
	return e.enqueued, e.err
}

func reproofRouter(log *slog.Logger, engine ReproofEngine, enqueuer ReproofEnqueuer) http.Handler {
	return NewRouterWithMetricsAndLogger(
		ReadPorts{ReproofEngine: engine, ReproofEnqueuer: enqueuer},
		"binance", "future", nil,
		nil, nil, nil,
		candle.NewTimeframeRegistry([]string{"5m"}),
		nil, nil, nil,
		log,
	)
}

func reproofInlineRouter(log *slog.Logger, engine ReproofEngine, inline ReproofInlineRunner) http.Handler {
	return NewRouterWithMetricsAndLogger(
		ReadPorts{ReproofEngine: engine, ReproofInline: inline},
		"binance", "future", nil,
		nil, nil, nil,
		candle.NewTimeframeRegistry([]string{"5m"}),
		nil, nil, nil,
		log,
	)
}

const reproofBody = `{"exchange":"binance","marketType":"future","symbol":"PAYP/USDT","timeframe":"5m","bucket":1790000100000,"reason":"stuck provisional"}`

const reproofInlineBody = `{"exchange":"binance","marketType":"future","symbol":"PAYP/USDT","timeframe":"5m","bucket":1790000100000,"reason":"stuck provisional","wait":true}`

func reproofPost(t *testing.T, h http.Handler, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/recovery/reproof", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(rec, req)
	return rec
}

// TestRecoveryReproofEnqueuesAndAudits pins the happy path: the engine retains the bucket, one
// targeted repair is requested with the operator's reason, and an INFO audit line names the scope,
// the bucket, the reason and the enqueue result.
func TestRecoveryReproofEnqueuesAndAudits(t *testing.T) {
	log, sink := logger.NewCapture(logger.LevelInfo)
	engine := &reproofEngineFake{retained: true}
	enqueuer := &reproofEnqueuerFake{enqueued: true}
	h := reproofRouter(log, engine, enqueuer)

	rec := reproofPost(t, h, reproofBody)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202: %s", rec.Code, rec.Body.String())
	}
	var body RecoveryReproofResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if !body.Enqueued || body.State != "enqueued" {
		t.Fatalf("body = %+v, want the enqueued state", body)
	}
	if engine.calls != 1 || engine.gotSymbol != "PAYP/USDT" || engine.gotBucket != 1_790_000_100_000 {
		t.Fatalf("engine admission = calls=%d symbol=%q bucket=%d", engine.calls, engine.gotSymbol, engine.gotBucket)
	}
	if enqueuer.calls != 1 || enqueuer.gotReason != "stuck provisional" || enqueuer.gotBucket != 1_790_000_100_000 {
		t.Fatalf("enqueue = calls=%d reason=%q bucket=%d", enqueuer.calls, enqueuer.gotReason, enqueuer.gotBucket)
	}

	level, ok := sink.LevelOf("recovery reproof")
	if !ok || level != logger.LevelInfo {
		t.Fatalf("audit line level = %v ok=%v, want INFO", level, ok)
	}
	audited := false
	for _, record := range sink.Records() {
		text := record.Text()
		if strings.Contains(text, "PAYP/USDT") && strings.Contains(text, "1790000100000") &&
			strings.Contains(text, "stuck provisional") && strings.Contains(text, "enqueued=true") {
			audited = true
		}
	}
	if !audited {
		t.Fatalf("audit line does not name scope/bucket/reason/result: %+v", sink.Records())
	}
}

// TestRecoveryReproofRefusesAnUnretainedBucket pins 409 with a named error and no enqueue.
func TestRecoveryReproofRefusesAnUnretainedBucket(t *testing.T) {
	log, sink := logger.NewCapture(logger.LevelInfo)
	engine := &reproofEngineFake{retained: false}
	enqueuer := &reproofEnqueuerFake{enqueued: true}
	h := reproofRouter(log, engine, enqueuer)

	rec := reproofPost(t, h, reproofBody)
	if rec.Code != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %s", rec.Code, rec.Body.String())
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body[responseKeyError] != "bucket_not_retained" {
		t.Fatalf("error = %q, want the named refusal", body[responseKeyError])
	}
	if enqueuer.calls != 0 {
		t.Fatalf("unretained bucket reached the enqueuer %d times", enqueuer.calls)
	}
	found := false
	for _, record := range sink.Records() {
		if strings.Contains(record.Text(), "recovery reproof") && strings.Contains(record.Text(), "outcome=not_retained") {
			found = true
		}
	}
	if !found {
		t.Fatalf("unretained refusal was not audited: %+v", sink.Records())
	}
}

// TestRecoveryReproofRejectsInvalidInput pins strict validation: a malformed or incomplete body is
// 400 and never reaches the engine or the enqueuer.
func TestRecoveryReproofRejectsInvalidInput(t *testing.T) {
	log, _ := logger.NewCapture(logger.LevelInfo)
	engine := &reproofEngineFake{retained: true}
	enqueuer := &reproofEnqueuerFake{enqueued: true}
	h := reproofRouter(log, engine, enqueuer)

	valid := map[string]string{
		"exchange":   `"exchange":"binance"`,
		"marketType": `"marketType":"future"`,
		"symbol":     `"symbol":"PAYP/USDT"`,
		"timeframe":  `"timeframe":"5m"`,
		"bucket":     `"bucket":1790000100000`,
		"reason":     `"reason":"stuck"`,
	}
	without := func(key string) string {
		parts := make([]string, 0, len(valid)-1)
		for k, v := range valid {
			if k != key {
				parts = append(parts, v)
			}
		}
		return "{" + strings.Join(parts, ",") + "}"
	}

	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "malformed JSON", body: `{"exchange":`},
		{name: "missing exchange", body: without("exchange")},
		{name: "missing marketType", body: without("marketType")},
		{name: "missing symbol", body: without("symbol")},
		{name: "missing timeframe", body: without("timeframe")},
		{name: "missing bucket", body: without("bucket")},
		{name: "zero bucket", body: strings.Replace(reproofBody, `1790000100000`, `0`, 1)},
		{name: "missing reason", body: without("reason")},
		{name: "invalid marketType", body: strings.Replace(reproofBody, `"future"`, `"banana"`, 1)},
		{name: "invalid timeframe", body: strings.Replace(reproofBody, `"5m"`, `"banana"`, 1)},
		{name: "unaligned bucket", body: strings.Replace(reproofBody, `1790000100000`, `1790000100001`, 1)},
		{name: "unknown field", body: strings.Replace(reproofBody, `"reason"`, `"operator":"x","reason"`, 1)},
		{name: "body too large", body: strings.Replace(reproofBody, `"stuck provisional"`, `"`+strings.Repeat("x", recoveryReproofMaxBodyBytes)+`"`, 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine.calls, enqueuer.calls = 0, 0
			rec := reproofPost(t, h, tc.body)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400: %s", rec.Code, rec.Body.String())
			}
			if engine.calls != 0 || enqueuer.calls != 0 {
				t.Fatalf("invalid input reached engine/enqueuer: engine=%d enqueuer=%d", engine.calls, enqueuer.calls)
			}
		})
	}
}

// TestRecoveryReproofUnwired returns 503: an operator must be able to tell "not wired" from a
// wrong path, so the route exists without its ports.
func TestRecoveryReproofUnwired(t *testing.T) {
	log, _ := logger.NewCapture(logger.LevelInfo)
	h := reproofRouter(log, nil, nil)

	rec := reproofPost(t, h, reproofBody)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503: %s", rec.Code, rec.Body.String())
	}
}

// TestRecoveryReproofInlineClearsAndAudits is the immediate operator proof: wait=true runs both
// reads inside the request, reports the observed values, and audits the cleared outcome.
func TestRecoveryReproofInlineClearsAndAudits(t *testing.T) {
	t.Parallel()

	log, sink := logger.NewCapture(logger.LevelInfo)
	ce := &reproofEngineFake{retained: true, mark: engine.NewestBucketMark{HasGap: false}}
	observed := candle.Candle{
		Timestamp: 1_790_000_100_000, Open: 1, High: 2, Low: 0.5, Close: 1.5,
		Volume: 3, TakerBuyVolume: 2, TakerSellVolume: 1, Source: "rest_total",
	}
	inline := &reproofInlineFake{result: recovery.InlineReproofResult{First: observed, Second: observed}}
	h := reproofInlineRouter(log, ce, inline)

	rec := reproofPost(t, h, reproofInlineBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var body RecoveryReproofResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.State != "cleared" || body.Cleared == nil || !*body.Cleared {
		t.Fatalf("body = %+v, want the cleared state", body)
	}
	if body.First == nil || body.Second == nil || body.First.Timestamp != observed.Timestamp || body.Second.Close != observed.Close {
		t.Fatalf("observed values missing from the response: %+v", body)
	}
	if inline.calls != 1 {
		t.Fatalf("inline calls = %d, want 1", inline.calls)
	}
	assertReproofAudit(t, sink, "cleared")
}

// TestRecoveryReproofInlineDivergenceKeepsTheMark proves the operator sees the mismatch and the
// mark is not declared cleared.
func TestRecoveryReproofInlineDivergenceKeepsTheMark(t *testing.T) {
	t.Parallel()

	log, sink := logger.NewCapture(logger.LevelInfo)
	ce := &reproofEngineFake{retained: true, mark: engine.NewestBucketMark{HasGap: true, Cause: "provisional"}}
	first := candle.Candle{Timestamp: 1_790_000_100_000, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 3, Source: "rest_total"}
	second := first
	second.Close = 1.4
	inline := &reproofInlineFake{result: recovery.InlineReproofResult{First: first, Second: second}}
	h := reproofInlineRouter(log, ce, inline)

	rec := reproofPost(t, h, reproofInlineBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var body RecoveryReproofResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.State != "diverged" || body.Cleared == nil || *body.Cleared {
		t.Fatalf("body = %+v, want the diverged state with the mark kept", body)
	}
	if body.First == nil || body.Second == nil || body.First.Close == body.Second.Close {
		t.Fatalf("observed divergence not returned: %+v", body)
	}
	assertReproofAudit(t, sink, "diverged")
}

// TestRecoveryReproofInlineBudgetDenied maps the manager's priority-reserve denial to 429.
func TestRecoveryReproofInlineBudgetDenied(t *testing.T) {
	t.Parallel()

	log, sink := logger.NewCapture(logger.LevelInfo)
	ce := &reproofEngineFake{retained: true}
	inline := &reproofInlineFake{err: recovery.ErrReproofBudgetDenied}
	h := reproofInlineRouter(log, ce, inline)

	rec := reproofPost(t, h, reproofInlineBody)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429: %s", rec.Code, rec.Body.String())
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body[responseKeyError] != "reproof_budget_denied" {
		t.Fatalf("error = %q, want the named budget denial", body[responseKeyError])
	}
	assertReproofAudit(t, sink, "budget_denied")
}

// TestRecoveryReproofInlineTimeout bounds the inline proof: an expired request deadline answers 504.
func TestRecoveryReproofInlineTimeout(t *testing.T) {
	log, sink := logger.NewCapture(logger.LevelInfo)
	ce := &reproofEngineFake{retained: true}
	inline := &reproofInlineFake{block: true}
	h := reproofInlineRouter(log, ce, inline)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/recovery/reproof", strings.NewReader(reproofInlineBody))
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504: %s", rec.Code, rec.Body.String())
	}
	assertReproofAudit(t, sink, "timeout")
}

// TestRecoveryReproofWaitFalseStaysQueued keeps the queued behavior as the explicit default.
func TestRecoveryReproofWaitFalseStaysQueued(t *testing.T) {
	t.Parallel()

	log, _ := logger.NewCapture(logger.LevelInfo)
	ce := &reproofEngineFake{retained: true}
	enqueuer := &reproofEnqueuerFake{enqueued: true}
	inline := &reproofInlineFake{}
	h := NewRouterWithMetricsAndLogger(
		ReadPorts{ReproofEngine: ce, ReproofEnqueuer: enqueuer, ReproofInline: inline},
		"binance", "future", nil,
		nil, nil, nil,
		candle.NewTimeframeRegistry([]string{"5m"}),
		nil, nil, nil,
		log,
	)

	body := strings.Replace(reproofBody, "}", `,"wait":false}`, 1)
	rec := reproofPost(t, h, body)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202: %s", rec.Code, rec.Body.String())
	}
	if enqueuer.calls != 1 || inline.calls != 0 {
		t.Fatalf("wait=false routed enqueuer=%d inline=%d, want the queued path", enqueuer.calls, inline.calls)
	}
}

func assertReproofAudit(t *testing.T, sink *logger.Sink, outcome string) {
	t.Helper()
	for _, record := range sink.Records() {
		text := record.Text()
		if strings.Contains(text, "recovery reproof") && strings.Contains(text, "outcome="+outcome) &&
			strings.Contains(text, "stuck provisional") {
			if record.Level != logger.LevelInfo {
				t.Fatalf("audit level = %v, want INFO", record.Level)
			}
			return
		}
	}
	t.Fatalf("no INFO audit with outcome=%s and the reason: %+v", outcome, sink.Records())
}
