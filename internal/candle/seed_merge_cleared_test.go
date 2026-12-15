package candle

import "testing"

func TestMergeBatchIntoBufferCountsClearedGapMarks(t *testing.T) {
	bucket := int64(1_799_999_000_000)
	nowMs := bucket + 2_000_000
	stored := Candle{
		Timestamp: bucket, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 10,
		TakerBuyVolume: 4, TakerSellVolume: 6,
		Source: string(CandleMergeSourceRESTTotal), FetchedAt: bucket + 1_000_000,
		RequestedAt: bucket + 900_000, HasGap: true, GapKind: GapProvisional,
	}
	incoming := Candle{
		Timestamp: bucket, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 10,
		TakerBuyVolume: 4, TakerSellVolume: 6,
		Source: string(CandleMergeSourceRESTTotal), FetchedAt: bucket + 1_100_000,
		RequestedAt: bucket + 1_050_000, Final: true,
	}
	buf := NewRingBuffer[Candle](4)
	buf.Push(stored)
	stats := MergeBatchIntoBuffer(buf, []Candle{incoming}, 300_000, nowMs)
	if stats.Cleared != 1 {
		t.Fatalf("stats.Cleared = %d, want 1", stats.Cleared)
	}
	got, _ := buf.At(0)
	if got.HasGap {
		t.Fatalf("stored mark survived a confirmed settled read: %+v", got)
	}
}
