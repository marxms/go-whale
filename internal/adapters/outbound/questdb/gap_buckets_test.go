package questdb

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

func gapBucketWireFields() []pgproto3.FieldDescription {
	return []pgproto3.FieldDescription{
		{Name: []byte("symbol"), DataTypeOID: 25, DataTypeSize: -1},  // text
		{Name: []byte("gap_from"), DataTypeOID: 20, DataTypeSize: 8}, // int8 (microseconds)
		{Name: []byte("next_ts"), DataTypeOID: 701, DataTypeSize: 8}, // float8 from lead() in QuestDB
		{Name: []byte("is_tail"), DataTypeOID: 20, DataTypeSize: 8},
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
			{[]byte("BTC/USDT"), []byte(itoa(base)), []byte(itoa(base + 3*tfMs*1000)), []byte("0")},
			{[]byte("ETH/USDT"), []byte(itoa(base - 3*tfMs*1000)), []byte(itoa(base - 1*tfMs*1000)), []byte("0")},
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
}

// TestScanGapBuckets_RepairsInactiveInteriorAndSkipsInactiveTail pins the split: a real
// interior hole is a hole worth repairing even when the symbol is no longer subscribed,
// while an inactive symbol's tail is not due and must not consume the expansion budget.
func TestScanGapBuckets_RepairsInactiveInteriorAndSkipsInactiveTail(t *testing.T) {
	const timeframe = "5m"
	tfMs := int64(300_000)
	from := time.Now().UTC().Add(-time.Hour).Truncate(time.Minute)
	base := from.Add(2 * time.Minute).UnixMicro()
	store := newColdWireStore(t, coldWireFixture{
		fields: gapBucketWireFields(),
		rows: [][][]byte{
			{[]byte("BTC/USDT"), []byte(itoa(base - 2*tfMs*1000)), []byte(itoa(base)), []byte("0")},
			{[]byte("GONE/USDT"), []byte(itoa(base - 2*tfMs*1000)), []byte(itoa(base)), []byte("0")},
			// Inactive tail spanning far more than maxScanGapBuckets: must be filtered before expansion.
			{[]byte("GONE/USDT"), []byte(itoa(base - 5000*tfMs*1000)), []byte(itoa(base)), []byte("1")},
			// Active tail is due and expanded.
			{[]byte("BTC/USDT"), []byte(itoa(base)), []byte(itoa(base + 3*tfMs*1000)), []byte("1")},
		},
	})
	active := map[string]struct{}{"BTC/USDT": {}}
	got, err := store.ScanGapBuckets(context.Background(), "binance", "future", timeframe, from, active)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int64{}
	for _, b := range got {
		seen[b.Symbol]++
	}
	if seen["GONE/USDT"] != 1 {
		t.Fatalf("inactive interior buckets=%d, want 1 (tail must be skipped): %+v", seen["GONE/USDT"], got)
	}
	if seen["BTC/USDT"] != 3 {
		t.Fatalf("active buckets=%d, want 3 (1 interior + 2 tail): %+v", seen["BTC/USDT"], got)
	}
	if len(got) >= 4096 {
		t.Fatalf("inactive tail consumed expansion cap: len=%d", len(got))
	}
	// Without the active filter both symbols' tail/interior rows are returned.
	unfiltered, err := store.ScanGapBuckets(context.Background(), "binance", "future", timeframe, from, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(unfiltered) <= len(got) {
		t.Fatalf("unfiltered buckets=%d not greater than filtered=%d", len(unfiltered), len(got))
	}
}

func TestScanGapBuckets_ActiveRowsNotStarvedByInactiveInterior(t *testing.T) {
	const timeframe = "5m"
	tfMs := int64(300_000)
	from := time.Now().UTC().Add(-time.Hour).Truncate(time.Minute)
	base := from.Add(2 * time.Minute).UnixMicro()
	store := newColdWireStore(t, coldWireFixture{
		fields: gapBucketWireFields(),
		rows: [][][]byte{
			// Inactive interior block spanning > maxScanGapBuckets arrives first in UNION ALL.
			{[]byte("GONE/USDT"), []byte(itoa(base - 6000*tfMs*1000)), []byte(itoa(base)), []byte("0")},
			// Active tail must still be expanded before the cap.
			{[]byte("BTC/USDT"), []byte(itoa(base)), []byte(itoa(base + 2*tfMs*1000)), []byte("1")},
		},
	})
	got, err := store.ScanGapBuckets(context.Background(), "binance", "future", timeframe, from, map[string]struct{}{"BTC/USDT": {}})
	if err != nil {
		t.Fatal(err)
	}
	active := 0
	for _, b := range got {
		if b.Symbol == "BTC/USDT" {
			active++
		}
	}
	if active != 1 {
		t.Fatalf("active tail buckets=%d, want 1 (inactive interior must not starve active rows): len=%d", active, len(got))
	}
}

func TestScanGapBuckets_TailUsesSettledBucket(t *testing.T) {
	const timeframe = "5m"
	tfMs := int64(300_000)
	now := time.Date(2026, 12, 17, 20, 30, 28, 0, time.UTC)
	lastStored := time.Date(2026, 12, 17, 20, 20, 0, 0, time.UTC)
	settledLastMs := lastStored.UnixMilli()
	wantNextTsMicros := (settledLastMs + tfMs) * 1000
	queries := make(chan string, 4)
	store := newColdWireStore(t, coldWireFixture{
		fields: gapBucketWireFields(),
		rows: [][][]byte{{
			[]byte("BTC/USDT"), []byte(itoa(lastStored.UnixMicro())), []byte(itoa(wantNextTsMicros)), []byte("1"),
		}},
		queries: queries,
	})
	store.now = func() time.Time { return now }

	got, err := store.ScanGapBuckets(context.Background(), "binance", "future", timeframe, now.Add(-time.Hour), map[string]struct{}{
		"BTC/USDT": {},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("settled tail produced gaps: %+v", got)
	}
	select {
	case query := <-queries:
		want := fmt.Sprintf("as gap_from, %d as next_ts", wantNextTsMicros)
		if !strings.Contains(query, want) {
			t.Fatalf("tail query did not use settled bucket (%s): %s", want, query)
		}
	default:
		t.Fatal("no query captured")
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
