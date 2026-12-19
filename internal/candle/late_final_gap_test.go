package candle

import "testing"

// A late venue frame carrying x=true is the bucket's complete statement: it settles a mark that
// only recorded the missing final frame. It must not clear a provisional or volume-only mark,
// nor an out-of-order final.
func TestLateFinalFrameClearsOnlyUnknownGap(t *testing.T) {
	t.Parallel()

	base := Candle{
		Timestamp: mergeValuesBucketTs, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 10,
		Source: string(CandleMergeSourceWSKline), KlineEventAt: 10, FinalKnown: true,
	}
	incoming := Candle{
		Timestamp: mergeValuesBucketTs, Open: 1, High: 2, Low: 0.4, Close: 1.7, Volume: 12,
		Source: string(CandleMergeSourceWSKline), KlineEventAt: 20, Final: true, FinalKnown: true,
	}

	t.Run("unknown mark cleared", func(t *testing.T) {
		stored := base
		stored.HasGap, stored.GapKind = true, GapUnknown
		got := MergeCandleValues(stored, incoming, true)
		if got.HasGap || got.GapKind != GapUnknown {
			t.Fatalf("late final left mark: HasGap=%v GapKind=%v", got.HasGap, got.GapKind)
		}
	})

	t.Run("non-final late frame does not clear", func(t *testing.T) {
		stored := base
		stored.HasGap, stored.GapKind = true, GapUnknown
		late := incoming
		late.Final = false
		if got := MergeCandleValues(stored, late, true); !got.HasGap {
			t.Fatal("x=false cleared an unknown mark")
		}
	})

	t.Run("stale final does not clear", func(t *testing.T) {
		stored := base
		stored.HasGap, stored.GapKind = true, GapUnknown
		old := incoming
		old.KlineEventAt = base.KlineEventAt
		if got := MergeCandleValues(stored, old, true); !got.HasGap {
			t.Fatal("out-of-order final cleared an unknown mark")
		}
	})

	t.Run("incoming mark is not cleared", func(t *testing.T) {
		stored := base
		stored.HasGap, stored.GapKind = true, GapUnknown
		marked := incoming
		marked.HasGap = true
		if got := MergeCandleValues(stored, marked, true); !got.HasGap {
			t.Fatal("a late final that itself carries a gap cleared the mark")
		}
	})

	t.Run("provisional mark survives", func(t *testing.T) {
		stored := base
		stored.HasGap, stored.GapKind = true, GapProvisional
		got := MergeCandleValues(stored, incoming, true)
		if !got.HasGap || got.GapKind != GapProvisional {
			t.Fatalf("late final cleared a provisional mark: HasGap=%v GapKind=%v", got.HasGap, got.GapKind)
		}
	})

	t.Run("volume-only mark survives", func(t *testing.T) {
		stored := base
		stored.HasGap, stored.GapKind = true, GapVolumeIncomplete
		got := MergeCandleValues(stored, incoming, true)
		if !got.HasGap || got.GapKind != GapVolumeIncomplete {
			t.Fatalf("late final cleared a volume-only mark: HasGap=%v GapKind=%v", got.HasGap, got.GapKind)
		}
	})
}
