package questdb

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

func gapBucketWireFields() []pgproto3.FieldDescription {
	return []pgproto3.FieldDescription{
		{Name: []byte("symbol"), DataTypeOID: 25, DataTypeSize: -1},  // text
		{Name: []byte("gap_from"), DataTypeOID: 20, DataTypeSize: 8}, // int8 (microseconds)
		{Name: []byte("next_ts"), DataTypeOID: 20, DataTypeSize: 8},
	}
}

// TestScanGapBuckets_ExpandsExactBucketsNewestFirst pins the two properties the repair
// depends on: every absent bucket in the interval is named (not just the endpoints), and the
// slice is newest-first so a bounded pass closes the visible edge before old history.
func TestScanGapBuckets_ExpandsExactBucketsNewestFirst(t *testing.T) {
	const timeframe = "5m"
	tfMs := int64(300_000)
	from := time.Now().UTC().Add(-time.Hour).Truncate(time.Minute)
	// gap [04:00, 04:15) at 5m = 2 missing buckets; a second, older gap [03:00, 03:05).
	base := from.Add(2 * time.Minute).UnixMicro()
	store := newColdWireStore(t, coldWireFixture{
		fields: gapBucketWireFields(),
		rows: [][][]byte{
			{[]byte("BTC/USDT"), []byte(itoa(base)), []byte(itoa(base + 3*tfMs*1000))},
			{[]byte("ETH/USDT"), []byte(itoa(base - 3*tfMs*1000)), []byte(itoa(base - 1*tfMs*1000))},
		},
	})
	got, err := store.ScanGapBuckets(context.Background(), "binance", "future", timeframe, from, map[string]struct{}{
		"BTC/USDT": {}, "ETH/USDT": {},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("buckets=%d want 3: %+v", len(got), got)
	}
	// Newest first: BTC's second bucket, BTC's first, then ETH's older one.
	for i := 1; i < len(got); i++ {
		if got[i].Timestamp > got[i-1].Timestamp {
			t.Fatalf("not newest-first: %+v", got)
		}
	}
	if got[0].Symbol != "BTC/USDT" || got[0].Timestamp != base/1000+2*tfMs {
		t.Fatalf("newest bucket=%+v want BTC/USDT at %d", got[0], base/1000+2*tfMs)
	}
	// A symbol outside the active set is not repaired, even when it has a gap.
	filtered, err := store.ScanGapBuckets(context.Background(), "binance", "future", timeframe, from, map[string]struct{}{
		"BTC/USDT": {},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(filtered) != 2 {
		t.Fatalf("filtered buckets=%d want 2 (only BTC): %+v", len(filtered), filtered)
	}
}

func itoa(v int64) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	buf := make([]byte, 0, 20)
	for v > 0 {
		buf = append(buf, byte('0'+v%10))
		v /= 10
	}
	if neg {
		buf = append(buf, '-')
	}
	out := make([]byte, len(buf))
	for i := range buf {
		out[i] = buf[len(buf)-1-i]
	}
	return string(out)
}
