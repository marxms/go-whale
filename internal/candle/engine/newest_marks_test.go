package engine

import (
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

// The recovery projection is sparse: it names one cell per (symbol, timeframe) from the newest
// bucket. Reading the whole ring would both cost O(buffers x depth) and describe buckets the
// operator cannot act on.
func TestNewestBucketMarksReadsOnlyTheNewestBucketPerKey(t *testing.T) {
	ce := NewCandleEngine(map[string]int{"default": 16})
	base := time.Now().UnixMilli() - 30*60_000

	for i := int64(0); i < 3; i++ {
		ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{
			Timestamp: base + i*300_000,
			Open:      100 + float64(i),
			High:      101 + float64(i),
			Low:       99 + float64(i),
			Close:     100.5 + float64(i),
			Volume:    1,
		})
	}

	marks := ce.NewestBucketMarks("binance", "future", []string{"BTC/USDT"}, []string{"5m"})
	if len(marks) != 1 {
		t.Fatalf("marks = %d, want exactly one cell for one (symbol, timeframe)", len(marks))
	}
	mark := marks[0]
	if mark.Symbol != "BTC/USDT" || mark.Timeframe != "5m" {
		t.Fatalf("mark identity = %s/%s, want BTC/USDT/5m", mark.Symbol, mark.Timeframe)
	}
	if want := base + 2*300_000; mark.Timestamp != want {
		t.Fatalf("timestamp = %d, want the newest bucket %d", mark.Timestamp, want)
	}
	if mark.HasGap {
		t.Fatalf("HasGap = true, want a clean newest bucket")
	}
	if mark.Cause != "" {
		t.Fatalf("Cause = %q, want empty for a clean bucket", mark.Cause)
	}
}

// A missing buffer is NO_DATA, not a clean cell. The accessor must omit it so the projection can
// count it separately instead of inventing provenance.
func TestNewestBucketMarksOmitsKeysWithoutABuffer(t *testing.T) {
	ce := NewCandleEngine(map[string]int{"default": 16})
	now := time.Now().UnixMilli()

	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{Timestamp: now - 300_000, Volume: 1})

	marks := ce.NewestBucketMarks("binance", "future",
		[]string{"BTC/USDT", "ETH/USDT"}, []string{"5m", "1h"})
	if len(marks) != 1 {
		t.Fatalf("marks = %d, want one row for the only populated key: %+v", len(marks), marks)
	}
	if marks[0].Symbol != "BTC/USDT" || marks[0].Timeframe != "5m" {
		t.Fatalf("mark = %s/%s, want BTC/USDT/5m", marks[0].Symbol, marks[0].Timeframe)
	}
}

// The cause the projection publishes must be the same wire vocabulary the candle DTO uses:
// volume_incomplete when the bucket can still be completed, provisional when it already closed.
func TestNewestBucketMarksCarryTheGapCause(t *testing.T) {
	now := time.Now().UnixMilli()
	cases := []struct {
		name      string
		timestamp int64
		wantCause string
		wantKind  candle.GapKind
	}{
		{name: "open bucket", timestamp: now, wantCause: "volume_incomplete", wantKind: candle.GapVolumeIncomplete},
		{name: "closed bucket", timestamp: now - 10*60_000, wantCause: "provisional", wantKind: candle.GapProvisional},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ce := NewCandleEngine(map[string]int{"default": 16})
			ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{
				Timestamp: tc.timestamp,
				Volume:    1,
			})
			ce.MarkOpenBucketGapped("binance", "future", "5m", []string{"BTC/USDT"})

			marks := ce.NewestBucketMarks("binance", "future", []string{"BTC/USDT"}, []string{"5m"})
			if len(marks) != 1 {
				t.Fatalf("marks = %d, want one", len(marks))
			}
			if !marks[0].HasGap {
				t.Fatal("HasGap = false, want the mark to travel")
			}
			if marks[0].GapKind != tc.wantKind {
				t.Fatalf("GapKind = %v, want %v", marks[0].GapKind, tc.wantKind)
			}
			if marks[0].Cause != tc.wantCause {
				t.Fatalf("Cause = %q, want %q", marks[0].Cause, tc.wantCause)
			}
		})
	}
}

// Scope is part of the lookup: another exchange's buffer for the same symbol/timeframe must not
// leak into this scope's projection.
func TestNewestBucketMarksRespectsTheExchangeAndMarketScope(t *testing.T) {
	ce := NewCandleEngine(map[string]int{"default": 16})
	now := time.Now().UnixMilli()

	ce.UpdateCandle("binance", "future", "BTC/USDT", "5m", candle.Candle{Timestamp: now - 300_000, Volume: 1})
	ce.UpdateCandle("bingx", "spot", "BTC/USDT", "5m", candle.Candle{Timestamp: now - 600_000, Volume: 1})

	marks := ce.NewestBucketMarks("bingx", "spot", []string{"BTC/USDT"}, []string{"5m"})
	if len(marks) != 1 {
		t.Fatalf("marks = %d, want only the bingx:spot row", len(marks))
	}
	if want := now - 600_000; marks[0].Timestamp != want {
		t.Fatalf("timestamp = %d, want the bingx bucket %d", marks[0].Timestamp, want)
	}
}
