package questdb

import (
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

// The completeness scans must use the venue's bucket grid. Epoch modulo is Thursday-aligned
// and makes Thursday see the OPEN weekly bucket as the last CLOSED one (Monday before it plus
// seven days), enqueueing a phantom repair for every symbol.
func TestLastClosedBucketMs_UsesCandleBucketGrid(t *testing.T) {
	// Thursday 2026-12-17 12:00 UTC: the last closed 1w bucket is Monday 2026-12-07 00:00Z.
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	nowMs := now.UnixMilli()

	cases := []struct {
		timeframe string
		want      time.Time
	}{
		{"5m", time.Date(2026, 12, 17, 11, 55, 0, 0, time.UTC)},
		{"15m", time.Date(2026, 12, 17, 11, 45, 0, 0, time.UTC)},
		{"30m", time.Date(2026, 12, 17, 11, 30, 0, 0, time.UTC)},
		{"1h", time.Date(2026, 12, 17, 11, 0, 0, 0, time.UTC)},
		{"2h", time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)},
		{"4h", time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)},
		{"1d", time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)},
		{"1w", time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)},
	}
	for _, tc := range cases {
		tfMs, ok := candle.ParseTimeframeMs(tc.timeframe)
		if !ok {
			t.Fatalf("ParseTimeframeMs(%q) failed", tc.timeframe)
		}
		if got := lastClosedBucketMs(nowMs, tc.timeframe, tfMs); got != tc.want.UnixMilli() {
			t.Errorf("%s lastClosed=%s want %s", tc.timeframe, time.UnixMilli(got).UTC(), tc.want)
		}
		// For the non-weekly grids the bucket start must equal epoch modulo, proving the
		// change is a no-op there.
		if tc.timeframe != "1w" {
			if got := nowMs - nowMs%tfMs - tfMs; got != tc.want.UnixMilli() {
				t.Errorf("%s epoch grid=%s differs from bucket grid=%s", tc.timeframe,
					time.UnixMilli(got).UTC(), tc.want)
			}
		}
	}
	// Pin the old formula's defect: on Thursday it called Thursday 2026-12-10 the last closed
	// 1w bucket, so the Monday 2026-12-14 (open week) fell inside the tail expansion.
	tfMs, _ := candle.ParseTimeframeMs("1w")
	epochLastClosed := nowMs - nowMs%tfMs - tfMs
	if got := time.UnixMilli(epochLastClosed).UTC(); got != time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC) {
		t.Fatalf("fixture drifted: epoch formula gave %s, want 2026-12-10 (the bug this pins)", got)
	}
}

func TestLastClosedBucketMs_InvalidInput(t *testing.T) {
	if got := lastClosedBucketMs(1_000, "1w", 0); got != 0 {
		t.Fatalf("tfMs=0 gave %d, want 0", got)
	}
}
