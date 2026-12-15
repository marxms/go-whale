package questdb

import (
	"context"
	"testing"
)

func TestRecordColdDayFenceStampsTimestampAndMetric(t *testing.T) {
	var gotPhase, gotReason string
	p := &Pipeline{metrics: Metrics{ColdDayFenceTotal: func(phase, reason string) {
		gotPhase, gotReason = phase, reason
	}}}
	if !p.LastFenceAt().IsZero() {
		t.Fatal("fence timestamp set before any fence")
	}
	p.recordColdDayFence("APPLY", context.DeadlineExceeded)
	if p.LastFenceAt().IsZero() {
		t.Fatal("fence timestamp not recorded")
	}
	if gotPhase != "APPLY" || gotReason != "deadline_exceeded" {
		t.Fatalf("fence metric = %s/%s, want APPLY/deadline_exceeded", gotPhase, gotReason)
	}
}
