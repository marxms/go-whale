package engine

import (
	"testing"
	"time"

	redisstore "github.com/marxms/go-whale/internal/adapters/outbound/redis"
	"github.com/marxms/go-whale/internal/candle"
)

// A CLOSED parent receives no future frame, so nothing rebuilds it after a gap mark unless the
// repair is invoked explicitly. Without RepairAncestors the parent keeps the value it held before
// the mark AND keeps claiming HasGap=false: a frozen bucket published as clean.
func TestRepairAncestorsRebuildsAClosedParentAfterAGapMark(t *testing.T) {
	const ex, mt, sym = "binance", "future", "REPAIRANCESTOR/USDT"
	ce := NewCandleEngine(map[string]int{"default": 100})
	ce.RegisterDerivedScope(ex, mt, "5m")

	// A complete 30m bucket in the past: six 5m children, every one of them already closed.
	base := candle.BucketTimestamp(time.Now().Add(-2*time.Hour).UnixMilli(), "30m")
	const childMs = int64(5 * 60 * 1000)
	for i := int64(0); i < 6; i++ {
		ce.UpdateCandle(ex, mt, sym, "5m", candle.Candle{
			Timestamp: base + i*childMs, Open: 100, High: 110, Low: 90, Close: 105,
			Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
			Source: string(redisstore.CandleMergeSourceWSKline), Final: true,
		})
		// The live path folds on every frame, not once at the end: each step needs the coarser
		// levels its predecessors produced.
		ce.FoldUp(ex, mt, sym, "5m", base+i*childMs)
	}

	before := ce.GetCandleByTimestamp(ex, mt, sym, "30m", base)
	if before == nil {
		t.Fatal("precondition: the 30m parent was never folded")
	}
	if before.HasGap {
		t.Fatalf("precondition: parent already marked: %+v", before)
	}
	if before.Volume != 60 {
		t.Fatalf("precondition: parent volume = %v, want 60", before.Volume)
	}

	marked := ce.MarkOpenBucketGapped(ex, mt, "5m", []string{sym})
	if len(marked) != 1 {
		t.Fatalf("MarkOpenBucketGapped marked %d buckets, want 1", len(marked))
	}
	ce.RepairAncestors(ex, mt, "5m", marked)

	repaired := ce.GetCandleByTimestamp(ex, mt, sym, "30m", base)
	if repaired == nil {
		t.Fatal("the 30m parent disappeared during the repair")
	}
	if !repaired.HasGap {
		t.Fatal("the closed parent kept HasGap=false after its child was marked incomplete")
	}
	if repaired.Volume != 60 {
		t.Fatalf("parent volume = %v after the repair, want 60 (the children's sum)", repaired.Volume)
	}
}

// TestRepairAncestorsKeepsVolumeIncompleteForOpenAncestors pins the CAUSE traveling with the
// mark. A bucket that is still OPEN when the boot marks it lost only the volume accumulated
// during the hole; its prices are exact, so an ancestor that is also open is volume-incomplete,
// not provisional. Escalating every ancestor to provisional kept large bars unproven for hours
// after a restart (4h until the next boundary, 1d until midnight, 1w until Monday), because only
// the venue's final frame clears a provisional mark.
func TestRepairAncestorsKeepsVolumeIncompleteForOpenAncestors(t *testing.T) {
	t.Parallel()

	const ex, mt, sym = "binance", "future", "OPENANCESTOR/USDT"
	ce := NewCandleEngine(map[string]int{"default": 100})
	now := time.Now().UnixMilli()

	openTS := candle.BucketTimestamp(now, "5m")
	ce.UpdateCandle(ex, mt, sym, "5m", candle.Candle{
		Timestamp: openTS, Open: 100, High: 110, Low: 90, Close: 105,
		Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
		Source: string(redisstore.CandleMergeSourceWSKline),
	})
	ancestors := []string{"15m", "30m", "1h", "2h", "4h", "1d", "1w"}
	for _, tf := range ancestors {
		ce.UpdateCandle(ex, mt, sym, tf, candle.Candle{
			Timestamp: candle.BucketTimestamp(now, tf), Open: 100, High: 110, Low: 90, Close: 105,
			Volume: 60, TakerBuyVolume: 36, TakerSellVolume: 24,
			Source: string(redisstore.CandleMergeSourceWSKline),
		})
	}

	marked := ce.MarkOpenBucketGapped(ex, mt, "5m", []string{sym})
	if len(marked) != 1 {
		t.Fatalf("MarkOpenBucketGapped marked %d buckets, want 1", len(marked))
	}
	ce.RepairAncestors(ex, mt, "5m", marked)

	child := ce.GetCandleByTimestamp(ex, mt, sym, "5m", openTS)
	if child == nil || child.GapKind != candle.GapVolumeIncomplete {
		t.Fatalf("open child mark = %+v, want volume_incomplete", child)
	}
	for _, tf := range ancestors {
		got := ce.GetCandleByTimestamp(ex, mt, sym, tf, candle.BucketTimestamp(now, tf))
		if got == nil {
			t.Fatalf("precondition: the %s ancestor was never folded", tf)
		}
		if !got.HasGap || got.GapKind != candle.GapVolumeIncomplete {
			t.Fatalf("%s ancestor mark = (%v, %v), want (true, volume_incomplete): an OPEN "+
				"ancestor containing an OPEN child lost only volume, and its prices stay exact",
				tf, got.HasGap, got.GapKind)
		}
	}
}

// A 5m bucket that closes without its x=true frame is permanently short, and its parents were
// folded while the frame was still arriving. They keep HasGap=false unless the CLOSE repairs
// them, so a coarser bucket containing a known-incomplete child is published as clean.
func TestCloseWithoutFinalFrameMarksEveryDerivedAncestor(t *testing.T) {
	const ex, mt, sym = "binance", "future", "FINALITYANCESTOR/USDT"
	ce := NewCandleEngine(map[string]int{"default": 100})
	ce.RegisterDerivedScope(ex, mt, "5m")

	base := candle.BucketTimestamp(time.Now().Add(-4*time.Hour).UnixMilli(), "30m")
	const childMs = int64(5 * 60 * 1000)
	// The first five frames carry the venue's final statement; the sixth does not, and the next
	// bucket closes it without ever seeing one.
	for i := int64(0); i < 6; i++ {
		ce.UpdateCandle(ex, mt, sym, "5m", candle.Candle{
			Timestamp: base + i*childMs, Open: 100, High: 110, Low: 90, Close: 105,
			Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
			Source: string(redisstore.CandleMergeSourceWSKline), Final: i < 5, FinalKnown: true,
		})
		ce.FoldUp(ex, mt, sym, "5m", base+i*childMs)
	}
	ce.UpdateCandle(ex, mt, sym, "5m", candle.Candle{
		Timestamp: base + 6*childMs, Open: 105, High: 111, Low: 95, Close: 108, Volume: 10,
		Source: string(redisstore.CandleMergeSourceWSKline), Final: true, FinalKnown: true,
	})

	closed := ce.GetCandleByTimestamp(ex, mt, sym, "5m", base+5*childMs)
	if closed == nil {
		t.Fatal("the last 5m child vanished")
	}
	if !closed.HasGap || closed.GapKind != candle.GapUnknown {
		t.Fatalf("closed child HasGap=%v GapKind=%v, want the unknown mark", closed.HasGap, closed.GapKind)
	}

	for _, parent := range []struct {
		tf string
		ts int64
	}{
		{tf: "15m", ts: base + 15*60*1000},
		{tf: "30m", ts: base},
	} {
		got := ce.GetCandleByTimestamp(ex, mt, sym, parent.tf, parent.ts)
		if got == nil {
			t.Fatalf("precondition: the %s parent at %d was never folded", parent.tf, parent.ts)
		}
		if !got.HasGap {
			t.Fatalf("the %s parent kept HasGap=false while its 5m child is marked incomplete: %+v",
				parent.tf, *got)
		}
	}
}
