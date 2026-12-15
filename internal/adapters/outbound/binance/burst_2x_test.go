package binancesdk

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strconv"
	"testing"
	"time"
)

// burstFixture is immutable: it holds a synthetic stress profile derived from a
// measured per-symbol burst, and the test replays exactly 2x that rate. The file
// names the source, symbol and rate; without that origin the number is not a measurement.
type burstFixture struct {
	Source                  string  `json:"source"`
	Exchange                string  `json:"exchange"`
	MarketType              string  `json:"marketType"`
	Symbol                  string  `json:"symbol"`
	Partition               int     `json:"partition"`
	MeasuredPeakBurstPerSec float64 `json:"measuredPeakBurstPerSec"`
	RatePerSec              float64 `json:"ratePerSec"`
	Multiplier              float64 `json:"multiplier"`
	BurstTrades             int     `json:"burstTrades"`
	ResolvedCap             int     `json:"resolvedCap"`
}

// TestBurst2xFromMeasuredPeakHasNoLocalDrops pins the contract at the level where
// local loss happens: the adapter callback fills the symbol buffer. Twice the
// measured peak must fit in the resolved cap and drain in arrival order with zero
// BUFFER_OVERFLOW.
//
// The mutant this test kills is a cap below the burst: halving ResolvedCap in an
// isolated copy of the repository makes the callback classify the excess trades as
// BUFFER_OVERFLOW and fails the test. The production cap is not "generous by
// accident": it is the measured value the fixture records and the test requires.
func TestBurst2xFromMeasuredPeakHasNoLocalDrops(t *testing.T) {
	raw, err := os.ReadFile("testdata/burst-2x.json")
	if err != nil {
		t.Fatalf("burst fixture is missing: %v", err)
	}
	var fixture burstFixture
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatalf("invalid burst fixture: %v", err)
	}
	if fixture.Source == "" || fixture.Exchange == "" || fixture.Symbol == "" {
		t.Fatalf("fixture is missing source/venue/symbol: %+v", fixture)
	}
	if fixture.Multiplier != 2 {
		t.Fatalf("multiplier=%v, want exactly 2", fixture.Multiplier)
	}
	if math.Abs(fixture.RatePerSec-2*fixture.MeasuredPeakBurstPerSec) > 1e-9 {
		t.Fatalf(
			"ratePerSec=%v is not 2x the measured peak %v",
			fixture.RatePerSec,
			fixture.MeasuredPeakBurstPerSec,
		)
	}
	if fixture.BurstTrades < 1 || fixture.ResolvedCap < fixture.BurstTrades {
		t.Fatalf(
			"burst of %d trades does not fit the resolved cap %d: the measured peak was not absorbed",
			fixture.BurstTrades,
			fixture.ResolvedCap,
		)
	}

	client := &SDKClient{buffers: NewBufferManager(fixture.ResolvedCap)}
	sink := &dropCapture{}
	client.metrics = sink.metrics()
	handler := client.tradeCallback(fixture.Symbol, fixture.Partition)

	base := time.Now().Add(-time.Minute).UnixMilli()
	for index := 0; index < fixture.BurstTrades; index++ {
		frame := fmt.Sprintf(
			`{"e":"aggTrade","s":%q,"a":%d,"p":"100.5","q":"1","T":%d,"m":false}`,
			fixture.Symbol,
			index+1,
			base+int64(index),
		)
		handler([]byte(frame))
	}

	if got := client.tradesDropped.Load(); got != 0 {
		t.Fatalf("tradesDropped=%d, want 0 local drops in the 2x burst", got)
	}
	if len(sink.classified) != 0 {
		t.Fatalf("classified drops in burst: %+v", sink.classified)
	}
	if got := client.tradesIn.Load(); got != uint64(fixture.BurstTrades) { //nolint:gosec // G115: fixture.BurstTrades is validated positive above and bounded by the fixture.
		t.Fatalf("tradesIn=%d, want %d", got, fixture.BurstTrades)
	}

	buffer := client.buffers.GetOrCreate(fixture.Symbol)
	stats := buffer.stats()
	if stats.Current != fixture.BurstTrades || stats.Max != fixture.BurstTrades {
		t.Fatalf(
			"fill=%d max=%d, want both %d — the high-water mark proves the whole burst entered",
			stats.Current,
			stats.Max,
			fixture.BurstTrades,
		)
	}

	flushed := buffer.Flush()
	if len(flushed) != fixture.BurstTrades {
		t.Fatalf("flush=%d, want %d", len(flushed), fixture.BurstTrades)
	}
	var volume float64
	var previous int64
	for index, item := range flushed {
		id, err := strconv.ParseInt(item.ID, 10, 64)
		if err != nil {
			t.Fatalf("trade %d has non-numeric id %q", index, item.ID)
		}
		if id <= previous {
			t.Fatalf("order broken at index %d: id %d after %d", index, id, previous)
		}
		previous = id
		volume += item.Amount
	}
	if volume != float64(fixture.BurstTrades) {
		t.Fatalf(
			"drained volume=%v, want %d — order/volume do not match the burst",
			volume,
			fixture.BurstTrades,
		)
	}
}
