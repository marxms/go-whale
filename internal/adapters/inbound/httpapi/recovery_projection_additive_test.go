package httpapi

import (
	"net/http"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/recovery"
)

func TestRecoveryProjectionExposesRepairAttemptAdditiveFields(t *testing.T) {
	now := time.Now().UnixMilli()
	lastAttempt := time.Now().Add(-30 * time.Second)
	marks := &projectionMarks{}
	repairs := &projectionRepairs{snapshot: recovery.PendingRepairSnapshot{
		Repairs: []recovery.PendingRepair{{
			ExchangeID: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m",
			Bucket: now - 90*60_000, State: recovery.PendingRepairRetrying,
			NextAttemptAt: time.Now().Add(10 * time.Second), Attempts: 3,
			LastAttemptAt: lastAttempt, LastFailureCause: "values_mismatch",
		}},
		Total: 1,
	}}
	h := projectionRouter(t, []string{"BTC/USDT"}, marks, repairs)
	code, body := projectionGet(t, h, "/api/recovery/projection?exchange=binance&marketType=future")
	if code != http.StatusOK || len(body.Cells) != 1 {
		t.Fatalf("status=%d cells=%+v", code, body.Cells)
	}
	cell := body.Cells[0]
	if cell.Attempts != 3 || cell.LastAttemptAt != lastAttempt.UnixMilli() || cell.LastFailureCause != "values_mismatch" {
		t.Fatalf("additive cell fields = %+v, want attempts=3 lastAttemptAt=%d lastFailureCause=values_mismatch", cell, lastAttempt.UnixMilli())
	}
	if cell.Bucket != now-90*60_000 {
		t.Fatalf("bucket = %d, want existing bucket field preserved", cell.Bucket)
	}
}
