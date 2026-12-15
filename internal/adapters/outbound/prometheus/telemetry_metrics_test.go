package prommetrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/marxms/go-whale/internal/health"
)

func TestTelemetryAdditionsExposedWithBoundedLabels(t *testing.T) {
	reg := prometheus.NewRegistry()
	p, err := New(reg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	p.Recovery().TargetedValidationTotal("values_mismatch")
	p.Recovery().TerminalTotal("max_attempts")
	p.QuestDB().ColdDayFenceTotal("APPLY", "deadline_exceeded")
	p.Engine().OpenBucketMarkedIncompleteTotal("binance", "future", "5m", 2)
	p.Engine().GapMarkClearedTotal("confirmed_rest_read")
	p.Redis().GapMarkClearedTotal("confirmed_rest_read")
	p.Binance().KlineHandlerDurationSeconds("binance", "future", 3, 0.01)
	p.Binance().KlinePongRTTSeconds("binance", "future", 3, 0.02)
	p.Binance().KlinePongProcessingDelaySeconds("binance", "future", 3, 0.001)
	p.Binance().KlinePingOutstanding("binance", "future", 3, 1)
	p.Binance().IncKlinePartitionRestart("binance", "future", 3, "pong_timeout")
	p.Binance().IncKlinePartitionRedialFailure("binance", "future", 3, "dial_failed")
	p.MarketDataMetrics().SeriesUnavailableTotal("1d", "series_unavailable")
	p.HealthSink().MembershipCensus(health.MembershipCensus{
		Scope: "binance:future", Subscribed: 4, Attached: 3, Muted: 1, Monitored: 3,
		PartitionSlotSum: 5, SymbolsWithoutProducer: 1, SymbolsWithMultipleProducers: 1,
		AttachedNotSubscribed: 1, SubscribedNotAttached: 1,
	})

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	byName := make(map[string]bool, len(families))
	for _, f := range families {
		byName[f.GetName()] = true
	}
	want := []string{
		"gap_recovery_targeted_validation_total", "gap_recovery_terminal_total",
		"cold_day_fence_total", "kline_open_bucket_marked_incomplete_total",
		"gap_mark_cleared_total", "kline_handler_duration_seconds", "kline_pong_rtt_seconds",
		"kline_pong_processing_delay_seconds", "kline_ping_outstanding",
		"kline_partition_restart_total", "kline_partition_redial_failure_total",
		"derivatives_series_unavailable_total",
		"kline_membership_subscribed", "kline_membership_attached", "kline_membership_muted",
		"kline_membership_monitored", "kline_membership_partition_slot_sum",
		"kline_membership_symbols_without_producer", "kline_membership_symbols_with_multiple_producers",
		"kline_membership_attached_not_subscribed", "kline_membership_subscribed_not_attached",
	}
	for _, name := range want {
		if !byName[name] {
			t.Errorf("%s missing from exposition", name)
		}
	}
	if got := gatherFamily(t, reg, "gap_mark_cleared_total"); got == nil || len(got.GetMetric()) < 1 {
		t.Fatal("gap_mark_cleared_total missing after engine+redis writes")
	}
	// No symbol label on the derivatives counter: cardinality is bounded to timeframe+reason.
	f := gatherFamily(t, reg, "derivatives_series_unavailable_total")
	if f == nil || len(f.GetMetric()) != 1 {
		t.Fatal("derivatives_series_unavailable_total missing")
	}
	for _, label := range f.GetMetric()[0].GetLabel() {
		if label.GetName() == "symbol" {
			t.Fatal("derivatives_series_unavailable_total carries a symbol label")
		}
	}
}
