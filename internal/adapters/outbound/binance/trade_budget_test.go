package binancesdk

import (
	"fmt"
	"os"
	"strings"
	"testing"
)

// MEASURED 2026-11-25: a venue/network mass close left the 333-stream trade connection
// flapping (10+ short reconnects across distinct edges) while the 164-stream trade and
// 200-stream kline connections recovered. The cap must keep the SAME three trade
// connections (risky + two safe) — growing the connection count was the 2026-11-23
// experiment that reopened in a loop — while keeping the largest connection at 250.
func TestTradeBudgetCapsTheLargestConnectionAt250(t *testing.T) {
	t.Parallel()

	streams := make([]string, 0, 500)
	for index := 0; index < 497; index++ {
		streams = append(streams, fmt.Sprintf("sym%03d@aggTrade", index))
	}
	risky := []string{"币安人生usdt@aggTrade", "哈基米usdt@aggTrade", "牛来usdt@aggTrade"}
	streams = append(streams, risky...)

	parts := partitionStreams(streams)
	if len(parts) != 3 {
		t.Fatalf("partitions = %d, want 3 (risky + 250 + 247): %v", len(parts), sizes(parts))
	}
	if len(parts[0]) != len(risky) {
		t.Fatalf("first partition = %d streams, want the %d risky ones", len(parts[0]), len(risky))
	}
	for index, part := range parts {
		if len(part) > maxStreamsPerConnection {
			t.Fatalf("partition %d has %d streams, over the %d budget", index, len(part), maxStreamsPerConnection)
		}
	}
	if len(parts[1]) != 250 || len(parts[2]) != 247 {
		t.Fatalf("safe partitions = %d/%d, want 250/247", len(parts[1]), len(parts[2]))
	}
}

// The reference is asserted where it is written, so the experiment can change the trade
// budget without touching the kline budget (or the reverse).
func TestTradeBudgetIsDeclaredSeparately(t *testing.T) {
	t.Parallel()

	source, err := os.ReadFile("flags.go")
	if err != nil {
		t.Fatalf("reading flags.go: %v", err)
	}
	text := string(source)
	if !strings.Contains(text, "maxStreamsPerConnection = 250") {
		t.Fatal("the trade budget must carry the measured 250-stream value")
	}
	if !strings.Contains(text, "partitionRiskyFirst(streams, maxStreamsPerConnection)") {
		t.Fatal("partitionStreams no longer reads maxStreamsPerConnection")
	}
	if !strings.Contains(text, "maxKlineStreamsPerConnection = 200") {
		t.Fatal("the kline budget must remain separate and unchanged")
	}
}

func sizes(parts [][]string) []int {
	out := make([]int, len(parts))
	for index, part := range parts {
		out[index] = len(part)
	}
	return out
}
