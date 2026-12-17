package health_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/marxms/go-whale/internal/adapters/inbound/httpapi"
	"github.com/marxms/go-whale/internal/health"
	"github.com/marxms/go-whale/internal/ingestion/streaming"
)

func TestHealthExposesAdditiveMembershipCensusAndColdHealth(t *testing.T) {
	mc := httpapi.NewMetricsCollector(shapeHybridManager{stats: []streaming.ConnectionStats{{
		ExchangeID: "binance", MarketType: "future", Connected: true, Healthy: true, Symbols: 1,
	}}})
	mc.SetMembershipCensus(health.MembershipCensus{
		Scope: "binance:future", Subscribed: 2, Attached: 1, Muted: 0, Monitored: 2,
		PartitionSlotSum: 2, SymbolsWithoutProducer: 1,
		Anomalies: []health.MembershipAnomaly{{Symbol: "ETH/USDT", Kind: "without_producer"}},
	})
	commitAge := int64(12)
	enqueueAge := int64(3)
	fenceAt := int64(1_790_000_100_000)
	fenceAge := int64(45)
	mc.SetColdHealth(func() (health.ColdHealthDetail, bool) {
		return health.ColdHealthDetail{
			LastCommitAgeSeconds: &commitAge, LastEnqueueAgeSeconds: &enqueueAge,
			LastFenceAtMs: &fenceAt, LastFenceAgeSeconds: &fenceAge,
			PendingDays: 2, QuarantinedDays: 1, Blocked: true, BlockedPhase: "APPLY",
		}, true
	})

	rec := httptest.NewRecorder()
	mc.Health(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("HTTP code = %d, want 200", rec.Code)
	}
	var payload struct {
		MembershipCensus *health.MembershipCensus `json:"membership_census"`
		ColdHealth       *health.ColdHealthDetail `json:"cold_health"`
		Partitions       []health.PartitionHealth `json:"partitions"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode /health: %v", err)
	}
	if payload.MembershipCensus == nil || payload.MembershipCensus.SymbolsWithoutProducer != 1 {
		t.Fatalf("membership_census = %+v", payload.MembershipCensus)
	}
	if payload.ColdHealth == nil || payload.ColdHealth.LastEnqueueAgeSeconds == nil ||
		*payload.ColdHealth.LastEnqueueAgeSeconds != 3 || payload.ColdHealth.PendingDays != 2 ||
		payload.ColdHealth.LastFenceAtMs == nil || *payload.ColdHealth.LastFenceAtMs != 1_790_000_100_000 ||
		payload.ColdHealth.LastFenceAgeSeconds == nil || *payload.ColdHealth.LastFenceAgeSeconds != 45 {
		t.Fatalf("cold_health = %+v", payload.ColdHealth)
	}
	if payload.Partitions != nil {
		t.Fatalf("test fixture expected no partitions, got %v", payload.Partitions)
	}
}

func TestPartitionHealthAdditiveRestartEvidenceJSON(t *testing.T) {
	row := health.PartitionHealth{
		ID: 2, Reconnects: 1, Redials: 4, LastCloseCause: "pong_timeout",
		LastCloseAgeMs: 5000, FirstCause: "tcp_reset", FirstCauseAgeMs: 60000,
	}
	raw, err := json.Marshal(row)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if decoded["reconnects"] != float64(1) || decoded["redials"] != float64(4) ||
		decoded["last_close_age_ms"] != float64(5000) || decoded["first_cause"] != "tcp_reset" {
		t.Fatalf("partition JSON = %v", decoded)
	}
}
