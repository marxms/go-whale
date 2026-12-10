package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

// A large repair must skip what the cold tier already holds. Without the diff, every retry
// restarts from the head, re-admits the same chunk and never reaches the oldest part of a
// multi-day block.
func TestAppendClosedToCold_SkipsExistingBucketsOnLargeBatch(t *testing.T) {
	const tf = "5m"
	base := time.Now().Add(-240 * 5 * time.Minute).UnixMilli()
	batch := make([]candle.Candle, 0, 200)
	for i := 0; i < 200; i++ {
		batch = append(batch, candle.Candle{Timestamp: base + int64(i)*300_000})
	}
	// The tier already holds the NEWEST 120 buckets; the oldest 80 are the real hole.
	cold := &mockColdStore{candles: append([]candle.Candle(nil), batch[80:]...)}
	appender := &fakeColdAppender{}
	ts := &TieredStore{cold: cold, coldAppender: appender}

	if err := ts.appendClosedToCold(context.Background(), "binance", "future", "BTC/USDT", tf, batch); err != nil {
		t.Fatalf("appendClosedToCold: %v", err)
	}
	if len(appender.got) != 80 {
		t.Fatalf("cold writes = %d, want only the 80 absent buckets", len(appender.got))
	}
	for _, c := range appender.got {
		if c.Timestamp >= base+80*300_000 {
			t.Fatalf("re-admitted an existing bucket %d", c.Timestamp)
		}
	}
}

// A failed diff read must fall back to writing EVERYTHING: not knowing what exists cannot be
// allowed to drop a bar.
func TestAppendClosedToCold_ReadFailureWritesAll(t *testing.T) {
	const tf = "5m"
	base := time.Now().Add(-240 * 5 * time.Minute).UnixMilli()
	batch := make([]candle.Candle, 0, 200)
	for i := 0; i < 200; i++ {
		batch = append(batch, candle.Candle{Timestamp: base + int64(i)*300_000})
	}
	cold := &mockColdStore{queryErr: errors.New("questdb read timeout")}
	appender := &fakeColdAppender{}
	ts := &TieredStore{cold: cold, coldAppender: appender}

	if err := ts.appendClosedToCold(context.Background(), "binance", "future", "BTC/USDT", tf, batch); err != nil {
		t.Fatalf("appendClosedToCold: %v", err)
	}
	if len(appender.got) != 200 {
		t.Fatalf("cold writes = %d, want all 200 on a failed diff read", len(appender.got))
	}
}
