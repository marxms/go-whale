package candle

import "testing"

// A venue frame replaces the bucket's VALUES, but it says nothing about WHY this process marked
// the bucket. If the merge drops the stored cause, a volume-only mark degrades into an unknown
// one and the fold refuses the child — the derived parent freezes again.
// this feature exists to remove. The cause has to survive the LIVE path, not only the mark that
// set it.
func TestMergeOpenVenueFrame_PreservesTheStoredGapCause(t *testing.T) {
	t.Parallel()

	const bucket = int64(1_785_909_600_000)
	stored := Candle{
		Timestamp: bucket, Open: 1, High: 1.1, Low: 0.9, Close: 1.05, Volume: 10,
		HasGap: true, GapKind: GapVolumeIncomplete, KlineEventAt: 10,
	}
	incoming := Candle{
		Timestamp: bucket, Open: 1, High: 1.2, Low: 0.85, Close: 1.1, Volume: 12,
		Source: string(CandleMergeSourceWSKline), KlineEventAt: 11,
	}

	merged, applied := MergeOpenVenueFrame(stored, incoming, bucket+90_000)
	if !applied {
		t.Fatal("a newer venue reading was rejected")
	}
	if !merged.HasGap {
		t.Fatal("the local mark did not survive the venue frame")
	}
	if merged.GapKind != GapVolumeIncomplete {
		t.Fatalf("GapKind = %v after a venue frame, want GapVolumeIncomplete — erasing the cause "+
			"makes the fold refuse this child, so its parent freezes exactly as it did before the fix",
			merged.GapKind)
	}
}

// The opposite direction must NOT be papered over: a provisional mark (an authoritative record
// that erased a live measurement) may be wrong in the prices, so it stays provisional through the
// venue frame and keeps its parent blocked until the targeted re-read confirms it.
func TestMergeOpenVenueFrame_KeepsAProvisionalMarkProvisional(t *testing.T) {
	t.Parallel()

	const bucket = int64(1_785_909_900_000)
	stored := Candle{
		Timestamp: bucket, Open: 1, High: 1.1, Low: 0.9, Close: 1.05, Volume: 10,
		HasGap: true, GapKind: GapProvisional, KlineEventAt: 10,
	}
	incoming := Candle{
		Timestamp: bucket, Open: 1, High: 1.2, Low: 0.85, Close: 1.1, Volume: 12,
		Source: string(CandleMergeSourceWSKline), KlineEventAt: 11,
	}

	merged, applied := MergeOpenVenueFrame(stored, incoming, bucket+90_000)
	if !applied {
		t.Fatal("a newer venue reading was rejected")
	}
	if merged.GapKind != GapProvisional {
		t.Fatalf("GapKind = %v after a venue frame, want GapProvisional — a provisional price "+
			"must not be laundered into a settled one by a later frame", merged.GapKind)
	}
}

// The venue's final frame is the one statement that settles an open bucket: its total covers the
// whole interval. A mark written earlier — the restart's provisional admission, for example — is
// about how THIS PROCESS treated the bucket, and the venue's own complete total supersedes it.
func TestMergeOpenVenueFrame_FinalFrameClearsAnEarlierMark(t *testing.T) {
	t.Parallel()

	const bucket = int64(1_785_910_200_000)
	cases := []struct {
		name string
		kind GapKind
	}{
		{name: "provisional", kind: GapProvisional},
		{name: "unknown", kind: GapUnknown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			stored := Candle{
				Timestamp: bucket, Open: 1, High: 1.1, Low: 0.9, Close: 1.05, Volume: 10,
				HasGap: true, GapKind: tc.kind, KlineEventAt: 10,
			}
			incoming := Candle{
				Timestamp: bucket, Open: 1, High: 1.2, Low: 0.85, Close: 1.1, Volume: 12,
				Source: string(CandleMergeSourceWSKline), KlineEventAt: 11, Final: true, FinalKnown: true,
			}

			merged, applied := MergeOpenVenueFrame(stored, incoming, bucket+90_000)
			if !applied {
				t.Fatal("the final venue reading was rejected")
			}
			if merged.HasGap || merged.GapKind != GapUnknown {
				t.Fatalf("HasGap=%v GapKind=%v after a final frame, want clean — the venue's own "+
					"complete total supersedes a mark made before it arrived",
					merged.HasGap, merged.GapKind)
			}
			if !merged.FinalKnown {
				t.Fatal("FinalKnown = false after a live final frame")
			}
		})
	}
}

// Finality knowledge is what makes a missing final frame actionable. A live frame teaches it to
// a restored bucket, and once known it is never taken away: a later reading without the knowledge
// must not make the bucket look restored again.
func TestMergeOpenVenueFrame_CarriesFinalityKnowledge(t *testing.T) {
	t.Parallel()

	const bucket = int64(1_785_910_500_000)
	cases := []struct {
		name          string
		storedKnown   bool
		incomingKnown bool
	}{
		{name: "a live frame teaches a restored bucket", storedKnown: false, incomingKnown: true},
		{name: "a known bucket keeps the knowledge", storedKnown: true, incomingKnown: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			stored := Candle{
				Timestamp: bucket, Open: 1, High: 1.1, Low: 0.9, Close: 1.05, Volume: 10,
				KlineEventAt: 10, FinalKnown: tc.storedKnown,
			}
			incoming := Candle{
				Timestamp: bucket, Open: 1, High: 1.2, Low: 0.85, Close: 1.1, Volume: 12,
				Source: string(CandleMergeSourceWSKline), KlineEventAt: 11, FinalKnown: tc.incomingKnown,
			}

			merged, applied := MergeOpenVenueFrame(stored, incoming, bucket+90_000)
			if !applied {
				t.Fatal("a newer venue reading was rejected")
			}
			if !merged.FinalKnown {
				t.Fatalf("FinalKnown = false (stored=%v incoming=%v), want the knowledge to survive",
					tc.storedKnown, tc.incomingKnown)
			}
		})
	}
}
