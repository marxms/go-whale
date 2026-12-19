package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/marxms/go-whale/internal/candle"
	"github.com/marxms/go-whale/internal/candle/engine"
	"github.com/marxms/go-whale/internal/market"
	"github.com/marxms/go-whale/internal/recovery"
)

// recoveryReproofMaxBodyBytes bounds the operator request body. The payload is six short fields;
// anything larger is a mistake or an attack.
const recoveryReproofMaxBodyBytes = 4096

const recoveryReproofNotWired = "recovery reproof is not wired"

// reproofInlineTimeout bounds the inline proof BELOW the HTTP server's 15 s write timeout, so the
// operator receives the 504 instead of a dropped connection. A caller with an earlier request
// deadline gets that earlier bound.
const reproofInlineTimeout = 12 * time.Second

// ReproofEngine is the engine admission and outcome check for an operator re-proof: the ring must
// still retain the exact bucket, and its mark says whether the two inline reads cleared it.
// Implemented by *engine.CandleEngine.
type ReproofEngine interface {
	HasBucket(exchange, marketType, symbol, timeframe string, bucket int64) bool
	MarkOf(exchange, marketType, symbol, timeframe string, bucket int64) (engine.NewestBucketMark, bool)
}

// ReproofEnqueuer enqueues exactly one operator-requested targeted repair. Implemented by
// *recovery.Manager.
type ReproofEnqueuer interface {
	RequestReproof(exchange, marketType, symbol, timeframe string, bucket int64, reason string) (bool, error)
}

// ReproofInlineRunner executes the operator proof inside the request. Implemented by
// *recovery.Manager.
type ReproofInlineRunner interface {
	ReproofInline(ctx context.Context, exchange, marketType, symbol, timeframe string, bucket int64) (recovery.InlineReproofResult, error)
}

// RecoveryReproofRequest is the operator's re-proof request. Wait=true runs the proof inline;
// its absence (or false) keeps the queued behavior.
type RecoveryReproofRequest struct {
	Exchange   string `json:"exchange"`
	MarketType string `json:"marketType"`
	Symbol     string `json:"symbol"`
	Timeframe  string `json:"timeframe"`
	Bucket     int64  `json:"bucket"`
	Reason     string `json:"reason"`
	Wait       bool   `json:"wait,omitempty"`
}

// ReproofObservedCandle is one inline settled read, returned so a divergence is actionable.
type ReproofObservedCandle struct {
	Timestamp       int64   `json:"timestamp"`
	Open            float64 `json:"open"`
	High            float64 `json:"high"`
	Low             float64 `json:"low"`
	Close           float64 `json:"close"`
	Volume          float64 `json:"volume"`
	TakerBuyVolume  float64 `json:"takerBuyVolume"`
	TakerSellVolume float64 `json:"takerSellVolume"`
	Source          string  `json:"source"`
	FetchedAt       int64   `json:"fetchedAt"`
	RequestedAt     int64   `json:"requestedAt"`
}

// RecoveryReproofResponse reports what the request did. State is "enqueued"/"dropped" for the
// queued path, or "cleared"/"diverged" for the inline proof.
type RecoveryReproofResponse struct {
	State    string                 `json:"state"`
	Enqueued bool                   `json:"enqueued,omitempty"`
	Cleared  *bool                  `json:"cleared,omitempty"`
	First    *ReproofObservedCandle `json:"first,omitempty"`
	Second   *ReproofObservedCandle `json:"second,omitempty"`
}

func observedReproofCandle(c candle.Candle) *ReproofObservedCandle {
	return &ReproofObservedCandle{
		Timestamp:       c.Timestamp,
		Open:            c.Open,
		High:            c.High,
		Low:             c.Low,
		Close:           c.Close,
		Volume:          c.Volume,
		TakerBuyVolume:  c.TakerBuyVolume,
		TakerSellVolume: c.TakerSellVolume,
		Source:          c.Source,
		FetchedAt:       c.FetchedAt,
		RequestedAt:     c.RequestedAt,
	}
}

// PostRecoveryReproof serves POST /api/recovery/reproof.
//
// It re-proves a STUCK RETAINED bucket: the engine must still hold the exact bucket, and the job is
// the existing targeted settle-delay repair. The first settled read keeps the mark and the existing
// confirmation schedules the second independent read; the mark clears iff the two agree. The
// endpoint never fabricates state: an unretained bucket is refused (409), invalid input is 400, and
// an unwired recovery engine is 503. One job per request, no loop. The audit line names the scope,
// the bucket, the operator's reason and the enqueue result.
func (h *Handler) PostRecoveryReproof(w http.ResponseWriter, r *http.Request) {
	req, err := decodeRecoveryReproof(w, r)
	if err != nil {
		writeJSON(h.log, w, http.StatusBadRequest, map[string]string{responseKeyError: err.Error()})
		return
	}
	marketType, err := market.ParseMarketType(req.MarketType)
	if err != nil {
		writeJSON(h.log, w, http.StatusBadRequest, map[string]string{responseKeyError: "invalid marketType"})
		return
	}
	tfMs, ok := candle.ParseTimeframeMs(req.Timeframe)
	if !ok || tfMs <= 0 {
		writeJSON(h.log, w, http.StatusBadRequest, map[string]string{responseKeyError: "invalid timeframe"})
		return
	}
	if candle.BucketTimestamp(req.Bucket, req.Timeframe) != req.Bucket {
		writeJSON(h.log, w, http.StatusBadRequest, map[string]string{
			responseKeyError: "bucket is not aligned to the timeframe",
		})
		return
	}
	symbol := market.NormalizeSymbol(req.Symbol)

	if h.reproofEngine == nil {
		writeJSON(h.log, w, http.StatusServiceUnavailable, map[string]string{
			responseKeyError: recoveryReproofNotWired,
		})
		return
	}
	if req.Wait {
		if h.reproofInline == nil {
			writeJSON(h.log, w, http.StatusServiceUnavailable, map[string]string{
				responseKeyError: recoveryReproofNotWired,
			})
			return
		}
	} else if h.reproofEnqueuer == nil {
		writeJSON(h.log, w, http.StatusServiceUnavailable, map[string]string{
			responseKeyError: recoveryReproofNotWired,
		})
		return
	}

	if !h.reproofEngine.HasBucket(req.Exchange, marketType.String(), symbol, req.Timeframe, req.Bucket) {
		h.auditReproof(req, marketType.String(), symbol, "not_retained", false)
		writeJSON(h.log, w, http.StatusConflict, map[string]string{responseKeyError: "bucket_not_retained"})
		return
	}

	if req.Wait {
		h.runInlineReproof(w, r, req, marketType.String(), symbol)
		return
	}

	enqueued, err := h.reproofEnqueuer.RequestReproof(req.Exchange, marketType.String(), symbol, req.Timeframe, req.Bucket, req.Reason)
	if err != nil {
		writeJSON(h.log, w, http.StatusBadRequest, map[string]string{responseKeyError: err.Error()})
		return
	}
	state := "dropped"
	if enqueued {
		state = "enqueued"
	}
	h.auditReproof(req, marketType.String(), symbol, state, enqueued)
	writeJSON(h.log, w, http.StatusAccepted, RecoveryReproofResponse{State: state, Enqueued: enqueued})
}

// runInlineReproof performs the immediate proof inside the request. The context deadline is the
// server-side bound: a timeout answers 504 after the audit, never a hung handler.
func (h *Handler) runInlineReproof(w http.ResponseWriter, r *http.Request, req RecoveryReproofRequest, marketType, symbol string) {
	ctx, cancel := context.WithTimeout(r.Context(), reproofInlineTimeout)
	defer cancel()

	result, err := h.reproofInline.ReproofInline(ctx, req.Exchange, marketType, symbol, req.Timeframe, req.Bucket)
	switch {
	case errors.Is(err, recovery.ErrReproofBudgetDenied):
		h.auditReproof(req, marketType, symbol, "budget_denied", false)
		writeJSON(h.log, w, http.StatusTooManyRequests, map[string]string{responseKeyError: "reproof_budget_denied"})
		return
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		h.auditReproof(req, marketType, symbol, "timeout", false)
		writeJSON(h.log, w, http.StatusGatewayTimeout, map[string]string{responseKeyError: "reproof_timeout"})
		return
	case err != nil:
		h.log.Warn("recovery reproof failed",
			"exchange", req.Exchange,
			"symbol", symbol,
			"timeframe", req.Timeframe,
			"bucket", req.Bucket,
			"error", err)
		h.auditReproof(req, marketType, symbol, "failed", false)
		writeJSON(h.log, w, http.StatusBadGateway, map[string]string{responseKeyError: "reproof_failed"})
		return
	}

	mark, held := h.reproofEngine.MarkOf(req.Exchange, marketType, symbol, req.Timeframe, req.Bucket)
	cleared := held && !mark.HasGap
	state := "diverged"
	if cleared {
		state = "cleared"
	}
	h.auditReproof(req, marketType, symbol, state, false)
	writeJSON(h.log, w, http.StatusOK, RecoveryReproofResponse{
		State:   state,
		Cleared: &cleared,
		First:   observedReproofCandle(result.First),
		Second:  observedReproofCandle(result.Second),
	})
}

// auditReproof is the operator audit line: scope, bucket, reason, outcome and enqueue result.
func (h *Handler) auditReproof(req RecoveryReproofRequest, marketType, symbol, outcome string, enqueued bool) {
	h.log.Info("recovery reproof",
		"exchange", req.Exchange,
		"market_type", marketType,
		"symbol", symbol,
		"timeframe", req.Timeframe,
		"bucket", req.Bucket,
		"reason", req.Reason,
		"outcome", outcome,
		"enqueued", enqueued)
}

// decodeRecoveryReproof strictly decodes and validates the request. Unknown fields, trailing data,
// an oversized body and missing fields are all 400: a re-proof must name exactly one retained
// bucket and why.
func decodeRecoveryReproof(w http.ResponseWriter, r *http.Request) (RecoveryReproofRequest, error) {
	var req RecoveryReproofRequest
	r.Body = http.MaxBytesReader(w, r.Body, recoveryReproofMaxBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return req, errors.New("invalid request body")
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return req, errors.New("invalid request body")
	}
	switch {
	case strings.TrimSpace(req.Exchange) == "":
		return req, errors.New("exchange is required")
	case strings.TrimSpace(req.MarketType) == "":
		return req, errors.New("marketType is required")
	case strings.TrimSpace(req.Symbol) == "":
		return req, errors.New("symbol is required")
	case strings.TrimSpace(req.Timeframe) == "":
		return req, errors.New("timeframe is required")
	case strings.TrimSpace(req.Reason) == "":
		return req, errors.New("reason is required")
	case req.Bucket <= 0:
		return req, errors.New("bucket must be a positive open time in milliseconds")
	}
	return req, nil
}
