package recovery

import (
	"context"

	"github.com/marxms/go-whale/internal/candle"
)

// RepairEngine is the in-memory repair surface EngineStorageWriter routes retained buckets
// through. *engine.CandleEngine implements it.
type RepairEngine interface {
	ApplyRepair(exchange, marketType, symbol, timeframe string, c candle.Candle) bool
}

// EngineStorageWriter routes a repair through the engine when the engine retains the bucket and
// leaves every other bucket to the projection store.
//
// THE ENGINE IS THE SOLE IN-MEMORY WRITER. A retained bucket is merged by ApplyRepair, which also
// publishes the revision that carries the corrected value to the projection sinks; handing that
// bucket to the store directly would create a second in-memory truth. A bucket outside the ring
// has no memory to update and is persisted to the projection untouched.
type EngineStorageWriter struct {
	Engine RepairEngine
	Store  storageSeedStore
}

var _ StorageWriter = EngineStorageWriter{}

// SeedCandlesBatch applies every retained repair through the engine and sends only the buckets
// outside the ring to the store. A retry of the whole batch is safe: ApplyRepair is idempotent.
func (w EngineStorageWriter) SeedCandlesBatch(ctx context.Context, exchange, marketType, symbol, timeframe string, candles []candle.Candle) error {
	outside := make([]candle.Candle, 0, len(candles))
	for _, c := range candles {
		if !w.Engine.ApplyRepair(exchange, marketType, symbol, timeframe, c) {
			outside = append(outside, c)
		}
	}
	if len(outside) == 0 {
		return nil
	}
	return w.Store.SeedCandlesBatch(ctx, exchange, marketType, symbol, timeframe, outside)
}

// SeedCurrentBucketCandle routes the open-bucket snapshot the same way.
func (w EngineStorageWriter) SeedCurrentBucketCandle(ctx context.Context, exchange, marketType, symbol, timeframe string, candle candle.Candle) error {
	if w.Engine.ApplyRepair(exchange, marketType, symbol, timeframe, candle) {
		return nil
	}
	return w.Store.SeedCurrentBucketCandle(ctx, exchange, marketType, symbol, timeframe, candle)
}

// ConfirmedRecordPersister writes a record the operator proof CONFIRMED through to the durable
// tier. A repair that confirms a bucket the ring already holds publishes nothing (the
// idempotent-repair contract), so a write-behind sink that missed the original revision keeps
// serving the marked record. Measured 2026-12-12: an operator proof reported cleared from the
// ring while Redis still carried hasGap=1 and the analyzer refused the 1d/1w decisions. The
// record comes from the PROOF, not from the ring: the boot seed re-marks the ring from the
// store's marked copy, and reading the ring here made the convergence a race. Idempotent: the
// store write is a snapshot-total with DEDUP.
type ConfirmedRecordPersister interface {
	PersistConfirmed(ctx context.Context, exchange, marketType, symbol, timeframe string, c candle.Candle) error
}

// PersistConfirmed writes the confirmed record to the store. The caller only invokes it when two
// independent settled reads agreed, so the record is the exchange's own final total.
func (w EngineStorageWriter) PersistConfirmed(ctx context.Context, exchange, marketType, symbol, timeframe string, c candle.Candle) error {
	return w.Store.SeedCandlesBatch(ctx, exchange, marketType, symbol, timeframe, []candle.Candle{c})
}

// GetCandlesByScoreRange delegates to the wrapped store.
func (w EngineStorageWriter) GetCandlesByScoreRange(ctx context.Context, exchange, marketType, symbol, timeframe string, minScore, maxScore int64) ([]candle.Candle, error) {
	return w.Store.GetCandlesByScoreRange(ctx, exchange, marketType, symbol, timeframe, minScore, maxScore)
}

// GetCandlesCount delegates to the wrapped store.
func (w EngineStorageWriter) GetCandlesCount(ctx context.Context, exchange, marketType, symbol, timeframe string) (int64, error) {
	return w.Store.GetCandlesCount(ctx, exchange, marketType, symbol, timeframe)
}
