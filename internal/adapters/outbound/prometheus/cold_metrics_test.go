package prommetrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

// The cold refusal must be observable without reading logs: the drop counter, the pending depth
// and the durability false counter are the three signals the health/alarm path needs.
func TestColdDropMetricsExposed(t *testing.T) {
	reg := prometheus.NewRegistry()
	provider, err := New(reg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	provider.QuestDB().ColdPipelineDropped("binance", "future")
	provider.Engine().ColdPendingDepth("binance", "future", 3)
	provider.Engine().ColdDurableFalse("binance", "future")

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	want := map[string]float64{
		"cold_pipeline_dropped_total": 1,
		"cold_pending_depth":          3,
		"cold_durable_false_total":    1,
	}
	for _, family := range families {
		name := family.GetName()
		expected, ok := want[name]
		if !ok {
			continue
		}
		metrics := family.GetMetric()
		if len(metrics) == 0 {
			t.Fatalf("%s has no metric", name)
		}
		metric := metrics[0]
		got := 0.0
		switch {
		case metric.GetCounter() != nil:
			got = metric.GetCounter().GetValue()
		case metric.GetGauge() != nil:
			got = metric.GetGauge().GetValue()
		default:
			t.Fatalf("%s is neither a counter nor a gauge", name)
		}
		if got != expected {
			t.Fatalf("%s = %v, want %v", name, got, expected)
		}
		labels := map[string]string{}
		for _, label := range metric.GetLabel() {
			labels[label.GetName()] = label.GetValue()
		}
		if labels["exchange"] != "binance" || labels["market_type"] != "future" {
			t.Fatalf("%s labels = %v, want exchange/market_type", name, labels)
		}
		delete(want, name)
	}
	if len(want) != 0 {
		t.Fatalf("missing series: %v", want)
	}
}

// A quarantined DAY leaves the retry path forever, so cold_pipeline_blocked returns to 0 while
// the data is still lost. These gauges are the part of the signal that must NOT return to 0.
func TestColdQuarantineGaugesExposed(t *testing.T) {
	reg := prometheus.NewRegistry()
	provider, err := New(reg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if provider.QuestDB().ColdPipelineQuarantinedDays == nil || provider.QuestDB().ColdPipelineQuarantinedRows == nil {
		t.Fatal("quarantine gauges are not wired to the questdb metrics port")
	}
	provider.QuestDB().ColdPipelineQuarantinedDays(2)
	provider.QuestDB().ColdPipelineQuarantinedRows(7)

	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	want := map[string]float64{
		"cold_pipeline_quarantined_days": 2,
		"cold_pipeline_quarantined_rows": 7,
	}
	for _, family := range families {
		expected, ok := want[family.GetName()]
		if !ok {
			continue
		}
		metrics := family.GetMetric()
		if len(metrics) != 1 || metrics[0].GetGauge() == nil {
			t.Fatalf("%s is not a single gauge: %+v", family.GetName(), metrics)
		}
		if got := metrics[0].GetGauge().GetValue(); got != expected {
			t.Fatalf("%s = %v, want %v", family.GetName(), got, expected)
		}
		delete(want, family.GetName())
	}
	if len(want) != 0 {
		t.Fatalf("missing quarantine series: %v", want)
	}
}
