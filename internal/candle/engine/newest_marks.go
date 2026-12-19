package engine

import "github.com/marxms/go-whale/internal/candle"

// NewestBucketMark is one cell of the read-only recovery projection: the newest bucket a
// (symbol, timeframe) holds, reduced to the provenance the projection publishes.
type NewestBucketMark struct {
	Symbol    string
	Timeframe string
	Timestamp int64
	HasGap    bool
	GapKind   candle.GapKind
	// Cause is the wire name of the mark ("volume_incomplete"/"provisional"/"unknown"), empty
	// for a clean bucket. It is computed here so every reader uses candle's one vocabulary.
	Cause string
}

// NewestBucketMarks reads ONLY the newest bucket per (symbol, timeframe) for the supplied fleet,
// under a single RLock.
//
// The recovery projection is sparse: it must not copy every ring (Snapshot would) just to learn
// whether each key's head is marked. Keys with no buffer or no candles are omitted, which is how
// the caller counts NO_DATA instead of inventing provenance.
func (ce *CandleEngine) NewestBucketMarks(exchange, marketType string, symbols, timeframes []string) []NewestBucketMark {
	ce.mu.RLock()
	defer ce.mu.RUnlock()

	marks := make([]NewestBucketMark, 0, len(symbols)*len(timeframes))
	for _, symbol := range symbols {
		for _, tf := range timeframes {
			buf, ok := ce.buffers[CompositeKey{Exchange: exchange, MarketType: marketType, Symbol: symbol, Timeframe: tf}]
			if !ok {
				continue
			}
			latest, exists := buf.PeekLatest()
			if !exists {
				continue
			}
			marks = append(marks, NewestBucketMark{
				Symbol:    symbol,
				Timeframe: tf,
				Timestamp: latest.Timestamp,
				HasGap:    latest.HasGap,
				GapKind:   latest.GapKind,
				Cause:     latest.GapCauseName(),
			})
		}
	}
	return marks
}
