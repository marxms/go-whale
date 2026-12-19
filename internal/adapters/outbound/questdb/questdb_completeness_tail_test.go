package questdb

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"

	"github.com/marxms/go-whale/internal/candle"
)

// completenessWireFields is the shape of the grouped completeness scan: one symbol with the
// bounds and the row count.
func completenessWireFields() []pgproto3.FieldDescription {
	return []pgproto3.FieldDescription{
		{Name: []byte("symbol"), DataTypeOID: 25, DataTypeSize: -1}, // text
		{Name: []byte("min"), DataTypeOID: 1114, DataTypeSize: 8},   // timestamp
		{Name: []byte("max"), DataTypeOID: 1114, DataTypeSize: 8},
		{Name: []byte("count"), DataTypeOID: 20, DataTypeSize: 8}, // int8
	}
}

func TestSettledLastClosedBucketMs_DefersTailByTimeframe(t *testing.T) {
	tests := []struct {
		name      string
		timeframe string
		now       time.Time
		want      time.Time
	}{
		{
			name: "5m at boundary+28s steps back", timeframe: "5m",
			now:  time.Date(2026, 12, 17, 20, 30, 28, 0, time.UTC),
			want: time.Date(2026, 12, 17, 20, 20, 0, 0, time.UTC),
		},
		{
			name: "5m next scan at +5m28 still steps back for the newer bucket", timeframe: "5m",
			now:  time.Date(2026, 12, 17, 20, 35, 28, 0, time.UTC),
			want: time.Date(2026, 12, 17, 20, 25, 0, 0, time.UTC),
		},
		{
			name: "15m at boundary+28s steps back", timeframe: "15m",
			now:  time.Date(2026, 12, 17, 20, 30, 28, 0, time.UTC),
			want: time.Date(2026, 12, 17, 20, 0, 0, 0, time.UTC),
		},
		{
			name: "5m just before settle boundary steps back", timeframe: "5m",
			now:  time.Date(2026, 12, 17, 20, 32, 59, 0, time.UTC),
			want: time.Date(2026, 12, 17, 20, 20, 0, 0, time.UTC),
		},
		{
			name: "5m at exactly settle boundary keeps bucket", timeframe: "5m",
			now:  time.Date(2026, 12, 17, 20, 33, 0, 0, time.UTC),
			want: time.Date(2026, 12, 17, 20, 25, 0, 0, time.UTC),
		},
		{
			name: "15m at +5m28 keeps the settled bucket", timeframe: "15m",
			now:  time.Date(2026, 12, 17, 20, 35, 28, 0, time.UTC),
			want: time.Date(2026, 12, 17, 20, 15, 0, 0, time.UTC),
		},
		{
			name: "1w at boundary+28s steps back", timeframe: "1w",
			now:  time.Date(2026, 12, 14, 0, 0, 28, 0, time.UTC),
			want: time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC),
		},
		{
			name: "1w at +5m28 keeps the settled bucket", timeframe: "1w",
			now:  time.Date(2026, 12, 14, 0, 5, 28, 0, time.UTC),
			want: time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC),
		},
		{
			name: "1m below settle steps back multiple buckets", timeframe: "1m",
			now:  time.Date(2026, 12, 17, 20, 30, 28, 0, time.UTC),
			want: time.Date(2026, 12, 17, 20, 26, 0, 0, time.UTC),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tfMs, ok := candle.ParseTimeframeMs(tt.timeframe)
			if !ok {
				t.Fatalf("unrecognized timeframe %q", tt.timeframe)
			}
			got := settledLastClosedBucketMs(tt.now.UnixMilli(), tt.timeframe, tfMs)
			if got != tt.want.UnixMilli() {
				t.Fatalf("settledLastClosedBucketMs=%s want %s", time.UnixMilli(got).UTC(), tt.want)
			}
		})
	}
}

func TestScanScopeCompleteness_DefersTailBucketInFlight(t *testing.T) {
	const timeframe = "5m"
	lastStored := time.Date(2026, 12, 17, 20, 20, 0, 0, time.UTC)
	stamp := lastStored.Format("2006-01-02 15:04:05")
	store := newColdWireStore(t, coldWireFixture{
		fields: completenessWireFields(),
		rows: [][][]byte{{
			[]byte("BTC/USDT"), []byte(stamp), []byte(stamp), []byte("1"),
		}},
	})
	store.now = func() time.Time { return time.Date(2026, 12, 17, 20, 30, 28, 0, time.UTC) }
	got, err := store.ScanScopeCompleteness(context.Background(), "binance", "future", timeframe, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.SymbolsPresent != 1 || got.SymbolsWithGaps != 0 || got.MissingBuckets != 0 {
		t.Fatalf("recently closed bucket counted as gap: %+v", got)
	}

	store.now = func() time.Time { return time.Date(2026, 12, 17, 20, 35, 28, 0, time.UTC) }
	got, err = store.ScanScopeCompleteness(context.Background(), "binance", "future", timeframe, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.SymbolsPresent != 1 || got.SymbolsWithGaps != 1 || got.MissingBuckets != 1 {
		t.Fatalf("settled missing bucket not reported: %+v", got)
	}
}

// TestScanScopeCompleteness_CountsTailToLastClosedBucket is the guard for the false "0 missing"
// measured while the cold tier was stopped. MIN and MAX stop together when writes stop, so
// expected-minus-present over each symbol's own window returns zero while every bucket after
// MAX is absent. The window must extend to the last CLOSED bucket (now - timeframe).
//
// Premise: a symbol with at least one row inside the lookback is expected to keep closing
// buckets. A symbol that disappears ages out of the lookback instead of being reported absent
// forever, and a symbol with no row at all never enters the measurement.
func TestScanScopeCompleteness_CountsTailToLastClosedBucket(t *testing.T) {
	const timeframe = "5m"
	stopped := time.Now().UTC().Add(-46 * time.Hour).Truncate(5 * time.Minute)
	stamp := stopped.Format("2006-01-02 15:04:05")
	store := newColdWireStore(t, coldWireFixture{
		fields: completenessWireFields(),
		rows: [][][]byte{{
			[]byte("BTC/USDT"), []byte(stamp), []byte(stamp), []byte("1"),
		}},
	})

	got, err := store.ScanScopeCompleteness(context.Background(), "binance", "future", timeframe, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.SymbolsPresent != 1 || got.SymbolsWithGaps != 1 {
		t.Fatalf("frozen series not reported as a gap: %+v", got)
	}
	tfMs, _ := candle.ParseTimeframeMs(timeframe)
	lookbackBuckets := int64(candle.CompletenessLookbackFor(timeframe) / time.Duration(tfMs) / time.Millisecond)
	if got.MissingBuckets < 500 || got.MissingBuckets > lookbackBuckets {
		t.Fatalf("tail missing=%d want the ~46h gap, bounded by the lookback (%d buckets)", got.MissingBuckets, lookbackBuckets)
	}
}

// TestScanScopeCompleteness_DelistedSymbolDoesNotCountTheTail is the guard for a delisted
// symbol that still has rows inside the lookback. Its tail is not a missing bucket: nothing is
// expected to close there. Counting it reported a permanent hole for a symbol the tier is
// correct to stop writing. An ACTIVE symbol frozen at the same instant must still report it.
func TestScanScopeCompleteness_DelistedSymbolDoesNotCountTheTail(t *testing.T) {
	const timeframe = "5m"
	stopped := time.Now().UTC().Add(-46 * time.Hour).Truncate(5 * time.Minute)
	stamp := stopped.Format("2006-01-02 15:04:05")
	store := newColdWireStore(t, coldWireFixture{
		fields: completenessWireFields(),
		rows: [][][]byte{
			{[]byte("BTC/USDT"), []byte(stamp), []byte(stamp), []byte("1")},
			{[]byte("DELISTED/USDT"), []byte(stamp), []byte(stamp), []byte("1")},
		},
	})
	active := map[string]struct{}{"BTC/USDT": {}}

	got, err := store.ScanScopeCompleteness(context.Background(), "binance", "future", timeframe, active)
	if err != nil {
		t.Fatal(err)
	}
	if got.SymbolsWithGaps != 1 {
		t.Fatalf("delisted symbol was reported as gapped: %+v", got)
	}
	if got.MissingBuckets <= 0 {
		t.Fatalf("the active frozen symbol lost its tail: %+v", got)
	}

	// Without the set every symbol with a row counts its tail; the filter is what removes the
	// delisted one, not a change in the interior measurement.
	withoutFilter, err := store.ScanScopeCompleteness(context.Background(), "binance", "future", timeframe, nil)
	if err != nil {
		t.Fatal(err)
	}
	if withoutFilter.SymbolsWithGaps != 2 || withoutFilter.MissingBuckets <= got.MissingBuckets {
		t.Fatalf("active filter changed nothing: filtered=%+v unfiltered=%+v", got, withoutFilter)
	}
}

// TestScanScopeCompleteness_SymbolWithoutRowsDoesNotEnter keeps the tail from inventing a
// symbol: a scope whose grouped result has no row, or a row without measurable bounds, must
// contribute nothing. That is what lets the consumer's SymbolsAbsent gauge, not this counter,
// carry a fully absent scope.
func TestScanScopeCompleteness_SymbolWithoutRowsDoesNotEnter(t *testing.T) {
	tests := []struct {
		name string
		rows [][][]byte
	}{
		{name: "no rows at all"},
		{name: "row without bounds", rows: [][][]byte{{[]byte("DEAD/USDT"), nil, nil, []byte("0")}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := newColdWireStore(t, coldWireFixture{fields: completenessWireFields(), rows: tt.rows})
			got, err := store.ScanScopeCompleteness(context.Background(), "binance", "future", "5m", nil)
			if err != nil {
				t.Fatal(err)
			}
			if got.MissingBuckets != 0 || got.SymbolsPresent != 0 || got.SymbolsWithGaps != 0 || len(got.GapSymbols) != 0 {
				t.Fatalf("a symbol with no measurable row entered the count: %+v", got)
			}
		})
	}
}
