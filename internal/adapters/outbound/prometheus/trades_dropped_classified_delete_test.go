package prommetrics

import (
	"fmt"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	binancesdk "github.com/marxms/go-whale/internal/adapters/outbound/binance"
	"github.com/marxms/go-whale/internal/adapters/outbound/bingx"
	"github.com/marxms/go-whale/internal/ingestion/streaming"
)

const classifiedDropsFamily = "gowhale_stream_trades_dropped_classified_total"

// classifiedDropsFor counts the classified-drop series that carry this exact symbol.
func classifiedDropsFor(t *testing.T, registry *prometheus.Registry, exchange, marketType, symbol string) int {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	count := 0
	for _, family := range families {
		if family.GetName() != classifiedDropsFamily {
			continue
		}
		for _, metric := range family.GetMetric() {
			if metricMatches(metric, exchange, marketType, symbol) {
				count++
			}
		}
	}
	return count
}

func classifiedDropsTotal(t *testing.T, registry *prometheus.Registry) int {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() == classifiedDropsFamily {
			return len(family.GetMetric())
		}
	}
	return 0
}

func metricMatches(metric *dto.Metric, exchange, marketType, symbol string) bool {
	var gotExchange, gotMarketType, gotSymbol bool
	for _, label := range metric.GetLabel() {
		switch label.GetName() {
		case "exchange":
			gotExchange = label.GetValue() == exchange
		case "market_type":
			gotMarketType = label.GetValue() == marketType
		case "symbol":
			gotSymbol = label.GetValue() == symbol
		}
	}
	return gotExchange && gotMarketType && gotSymbol
}

// seedClassifiedDrop materializes the series a real drop creates while the symbol is
// subscribed: one per (partition, reason), all owned by the same symbol location.
func seedClassifiedDrop(
	t *testing.T,
	inc func(exchange, marketType, symbol string, partition int, reason string),
	exchange, marketType, symbol string,
) {
	t.Helper()
	inc(exchange, marketType, symbol, 0, "buffer_overflow")
	inc(exchange, marketType, symbol, 3, "malformed_frame")
}

// Unsubscribe is the end of a symbol location: its classified-drop series must go with it.
// Left behind, the CounterVec grows with the symbol history instead of the live fleet, and a
// re-subscribed symbol inherits the previous subscription's losses under the same labels.
// Three teardown cycles must not accumulate series, a second Unsubscribe must be a safe
// no-op, and another symbol's series must survive the delete.
func TestUnsubscribeDeletesClassifiedDropSeries(t *testing.T) {
	cases := []struct {
		name       string
		marketType string
		newClient  func() interface {
			SetMetrics(binancesdk.Metrics)
			Unsubscribe(symbol string) error
			Close() error
		}
	}{
		{
			name:       "futures",
			marketType: "future",
			newClient: func() interface {
				SetMetrics(binancesdk.Metrics)
				Unsubscribe(symbol string) error
				Close() error
			} {
				return binancesdk.NewSDKClient(streaming.ClientConfig{})
			},
		},
		{
			name:       "spot",
			marketType: "spot",
			newClient: func() interface {
				SetMetrics(binancesdk.Metrics)
				Unsubscribe(symbol string) error
				Close() error
			} {
				return binancesdk.NewSpotSDKClient(streaming.ClientConfig{})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			registry := prometheus.NewRegistry()
			provider, err := New(registry)
			if err != nil {
				t.Fatalf("New: %v", err)
			}

			client := tc.newClient()
			client.SetMetrics(provider.Binance())
			t.Cleanup(func() { _ = client.Close() })

			// A symbol outside the teardown cycles proves the delete is scoped to one symbol.
			seedClassifiedDrop(t, provider.Binance().TradesDroppedClassified, "binance", tc.marketType, "BTCUSDT")

			for cycle := 0; cycle < 3; cycle++ {
				symbol := fmt.Sprintf("CYCLE%dUSDT", cycle)
				seedClassifiedDrop(t, provider.Binance().TradesDroppedClassified, "binance", tc.marketType, symbol)
				if got := classifiedDropsFor(t, registry, "binance", tc.marketType, symbol); got != 2 {
					t.Fatalf("cycle %d: %s exposes %d series before unsubscribe, want 2", cycle, symbol, got)
				}

				if err := client.Unsubscribe(symbol); err != nil {
					t.Fatalf("cycle %d: unsubscribe: %v", cycle, err)
				}
				if got := classifiedDropsFor(t, registry, "binance", tc.marketType, symbol); got != 0 {
					t.Fatalf("cycle %d: %s still exposes %d classified-drop series after unsubscribe, want 0", cycle, symbol, got)
				}

				// Idempotent teardown: a second Unsubscribe must not panic and must change nothing.
				if err := client.Unsubscribe(symbol); err != nil {
					t.Fatalf("cycle %d: second unsubscribe: %v", cycle, err)
				}
				if got := classifiedDropsFor(t, registry, "binance", tc.marketType, symbol); got != 0 {
					t.Fatalf("cycle %d: %s exposes %d series after a repeated unsubscribe", cycle, symbol, got)
				}
			}

			if got := classifiedDropsFor(t, registry, "binance", tc.marketType, "BTCUSDT"); got != 2 {
				t.Fatalf("unsubscribing another symbol deleted BTCUSDT series: got %d, want 2", got)
			}
			if got := classifiedDropsTotal(t, registry); got != 2 {
				t.Fatalf("classified-drop cardinality = %d after 3 teardown cycles, want 2 (only the live symbol)", got)
			}
		})
	}
}

// BingX incremented the same vec through recordDrop and shipped no teardown hook, so its
// cardinality followed the history of swap symbols instead of the live fleet. The contract
// is identical to Binance's: Unsubscribe ends the symbol location and its series go with
// it. The config says "swap"; the series must carry the canonical "future", so the cleanup
// has to derive the label exactly like the increment does.
func TestBingXUnsubscribeDeletesClassifiedDropSeries(t *testing.T) {
	registry := prometheus.NewRegistry()
	provider, err := New(registry)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	client := bingx.NewBingXClient(streaming.ClientConfig{ExchangeID: "bingx", MarketType: "swap"})
	client.SetMetrics(provider.BingX())
	t.Cleanup(func() { _ = client.Close() })

	inc := provider.BingX().TradesDroppedClassified
	seedClassifiedDrop(t, inc, "bingx", "future", "BTC/USDT")

	for cycle := 0; cycle < 3; cycle++ {
		symbol := fmt.Sprintf("CYCLE%d/USDT", cycle)
		seedClassifiedDrop(t, inc, "bingx", "future", symbol)
		if got := classifiedDropsFor(t, registry, "bingx", "future", symbol); got != 2 {
			t.Fatalf("cycle %d: %s exposes %d series before unsubscribe, want 2", cycle, symbol, got)
		}

		if err := client.Unsubscribe(symbol); err != nil {
			t.Fatalf("cycle %d: unsubscribe: %v", cycle, err)
		}
		if got := classifiedDropsFor(t, registry, "bingx", "future", symbol); got != 0 {
			t.Fatalf("cycle %d: %s still exposes %d classified-drop series after unsubscribe, want 0", cycle, symbol, got)
		}

		// Idempotent teardown: a second Unsubscribe must not panic and must change nothing.
		if err := client.Unsubscribe(symbol); err != nil {
			t.Fatalf("cycle %d: second unsubscribe: %v", cycle, err)
		}
		if got := classifiedDropsFor(t, registry, "bingx", "future", symbol); got != 0 {
			t.Fatalf("cycle %d: %s exposes %d series after a repeated unsubscribe", cycle, symbol, got)
		}
	}

	if got := classifiedDropsFor(t, registry, "bingx", "future", "BTC/USDT"); got != 2 {
		t.Fatalf("unsubscribing another symbol deleted BTC/USDT series: got %d, want 2", got)
	}
	if got := classifiedDropsTotal(t, registry); got != 2 {
		t.Fatalf("classified-drop cardinality = %d after 3 teardown cycles, want 2 (only the live symbol)", got)
	}
}
