package recovery

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/marxms/go-whale/internal/candle"
	"github.com/marxms/go-whale/internal/market"
)

// inlineReproofSettleDelay spaces the two inline settled reads. The operator re-proves a bucket
// that has been closed for a long time, so the only property the spacing must guarantee is
// INDEPENDENCE: the second request must start after the first response (RequestedAt2 >
// FetchedAt1). It is deliberately shorter than TargetedSettleDelay because the whole HTTP request
// must fit inside the server's 15 s write budget.
const inlineReproofSettleDelay = 2 * time.Second

var (
	// ErrReproofBudgetDenied means the PRIORITY reserve of the manager's REST budget had no token.
	ErrReproofBudgetDenied = errors.New("recovery: reproof REST budget denied")
	// ErrReproofNoSettledRead means the filler returned no record for the named bucket.
	ErrReproofNoSettledRead = errors.New("recovery: reproof returned no settled bucket")
)

// InlineReproofResult carries the two observed settled reads, so the caller can report a
// divergence's values and inspect the stamps that prove independence.
type InlineReproofResult struct {
	First  candle.Candle
	Second candle.Candle
}

// validateReproofTarget is the shared admission rule for the queued and inline operator proofs.
func validateReproofTarget(exchange, marketType, symbol, timeframe string, bucket int64) error {
	switch {
	case strings.TrimSpace(exchange) == "":
		return errors.New("recovery: reproof requires exchange")
	case strings.TrimSpace(marketType) == "":
		return errors.New("recovery: reproof requires marketType")
	case strings.TrimSpace(symbol) == "":
		return errors.New("recovery: reproof requires symbol")
	case strings.TrimSpace(timeframe) == "":
		return errors.New("recovery: reproof requires timeframe")
	case bucket <= 0:
		return errors.New("recovery: reproof requires a positive bucket open time")
	}
	return nil
}

// ReproofInline performs the operator proof INSIDE the caller's request: two independent settled
// REST reads of one retained bucket, each stamped and applied through the manager's writer
// (EngineStorageWriter -> ApplyRepair). The engine's existing UnionSeedInto rule decides the
// outcome: the first read keeps the mark, the second clears it only when the two agree.
//
// It takes the PRIORITY reserve of the manager's budget up front (no fleet-queue wait), and does
// NOT enqueue the second read: the inline second ApplyRepair IS the proof. Any confirmation the
// engine fires for the first read may enqueue a redundant job; it no-ops on a clean mark.
func (m *Manager) ReproofInline(ctx context.Context, exchange, marketType, symbol, timeframe string, bucket int64) (InlineReproofResult, error) {
	if err := validateReproofTarget(exchange, marketType, symbol, timeframe, bucket); err != nil {
		return InlineReproofResult{}, err
	}
	mt, err := market.FromConfig(marketType)
	if err != nil {
		return InlineReproofResult{}, fmt.Errorf("recovery: reproof market type: %w", err)
	}
	client, err := m.clientPool.Get(exchange, marketType)
	if err != nil {
		return InlineReproofResult{}, fmt.Errorf("recovery: reproof client: %w", err)
	}
	activeFiller := m.filler
	if activeFiller == nil {
		activeFiller = NewNoOpFiller()
	}
	if f, ok := m.exchangeFillers[exchange]; ok {
		activeFiller = f
	}

	// ONE priority token for the whole proof. The reserve exists so this read is admitted while a
	// saturated bulk sweep is being deferred; no token means the operator is told immediately.
	if !m.budget.allow(true) {
		return InlineReproofResult{}, ErrReproofBudgetDenied
	}

	internalSymbol := market.NormalizeSymbol(symbol)
	internalMarketType := mt.String()
	first, err := m.inlineSettledRead(ctx, client, activeFiller, exchange, internalMarketType, internalSymbol, timeframe, bucket)
	if err != nil {
		return InlineReproofResult{}, err
	}

	delay := m.reproofSettleDelay
	if delay <= 0 {
		delay = inlineReproofSettleDelay
	}
	select {
	case <-time.After(delay):
	case <-ctx.Done():
		return InlineReproofResult{}, ctx.Err()
	}

	second, err := m.inlineSettledRead(ctx, client, activeFiller, exchange, internalMarketType, internalSymbol, timeframe, bucket)
	if err != nil {
		return InlineReproofResult{}, err
	}
	// The two settled reads moved the RING. When the bucket was already confirmed there, the
	// idempotent-repair contract publishes nothing, so the write-behind sinks (Redis, the cold
	// tier) keep whatever they last received. Converge them explicitly with the PROOF's own
	// record — reading the ring here is a race against the boot seed, which re-marks it from the
	// store's marked copy. Only an agreeing, independent second read is promoted.
	confirmed := second.RequestedAt > first.FetchedAt && second.FetchedAt > first.FetchedAt &&
		candle.SameExactSeedValues(first, second)
	if persister, ok := m.writer.(ConfirmedRecordPersister); ok && confirmed {
		writeCtx, cancel := context.WithTimeout(ctx, DefaultWriteTimeout)
		defer cancel()
		if err := persister.PersistConfirmed(writeCtx, exchange, internalMarketType, internalSymbol, timeframe, second); err != nil {
			return InlineReproofResult{}, fmt.Errorf("recovery: reproof persist confirmed: %w", err)
		}
	}
	return InlineReproofResult{First: first, Second: second}, nil
}

// inlineSettledRead fetches EXACTLY the named bucket, stamps it like the targeted path
// (Source=rest_total, FetchedAt, RequestedAt) and applies it through the writer.
func (m *Manager) inlineSettledRead(
	ctx context.Context,
	client HistorySource,
	filler GapFiller,
	exchange, marketType, symbol, timeframe string,
	bucket int64,
) (candle.Candle, error) {
	req := FillRequest{
		ExchangeID:    exchange,
		MarketType:    marketType,
		Symbol:        symbol,
		Timeframe:     timeframe,
		SinceMs:       bucket,
		FetchLimit:    2,
		GapStart:      bucket,
		CurrentBucket: candle.BucketTimestamp(time.Now().UnixMilli(), timeframe),
		UntilMs:       bucket,
	}
	requestedAt := time.Now().UnixMilli()
	result, err := filler.Fill(ctx, client, req)
	if err != nil {
		return candle.Candle{}, fmt.Errorf("recovery: reproof fill: %w", err)
	}
	fetchedAt := time.Now().UnixMilli()

	filtered := make([]candle.Candle, 0, len(result.Historical))
	for _, c := range result.Historical {
		if c.Timestamp == bucket {
			filtered = append(filtered, c)
		}
	}
	prepared, _ := prepareCandles(m.candlesVal, filtered, symbol, timeframe)
	if len(prepared) == 0 {
		return candle.Candle{}, ErrReproofNoSettledRead
	}
	c := prepared[0]
	c.Source = string(candle.CandleMergeSourceRESTTotal)
	c.FetchedAt = fetchedAt
	c.RequestedAt = requestedAt

	writeCtx, cancel := context.WithTimeout(ctx, DefaultWriteTimeout)
	defer cancel()
	if err := m.writer.SeedCandlesBatch(writeCtx, exchange, marketType, symbol, timeframe, []candle.Candle{c}); err != nil {
		return candle.Candle{}, fmt.Errorf("recovery: reproof write: %w", err)
	}
	return c, nil
}
