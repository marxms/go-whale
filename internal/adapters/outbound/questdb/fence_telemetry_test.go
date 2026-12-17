package questdb

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

type fenceTelemetryStore struct {
	countingColdStore
}

func (s *fenceTelemetryStore) WriteBatches(_ context.Context, _ map[candle.SeriesKey][]candle.Candle) error {
	time.Sleep(2 * time.Millisecond)
	return nil
}

func (s *fenceTelemetryStore) CaptureApplyTarget(context.Context) (int64, error) {
	time.Sleep(2 * time.Millisecond)
	return 7, nil
}

func (s *fenceTelemetryStore) WaitApplied(context.Context, int64) error {
	time.Sleep(2 * time.Millisecond)
	return context.DeadlineExceeded
}

func (s *fenceTelemetryStore) LastColdWALPosition() (int64, int64, int64, bool) {
	return 3, 7, 42, true
}

// A DAY fence must name which phase consumed the turn budget, how long each stage ran, and the
// last observed WAL position — without another query after the deadline already expired.
func TestPipelineDayFenceLogsPhaseElapsedAndWALObservation(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelError}))
	p := NewPipeline(&fenceTelemetryStore{}, 16, time.Hour, log)
	p.flushBatches([]candleEntry{{
		Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m",
		Candle: candle.Candle{Timestamp: 0, Close: 1},
	}})

	var entry map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if strings.Contains(line, "DAY fenced") {
			if err := json.Unmarshal([]byte(line), &entry); err != nil {
				t.Fatalf("decode fence log %q: %v", line, err)
			}
		}
	}
	if entry == nil {
		t.Fatalf("no DAY fenced log captured: %q", buf.String())
	}
	if entry["msg"] != "questdb pipeline: DAY fenced" || entry["phase"] != "APPLY" {
		t.Fatalf("unexpected fence identity: %v", entry)
	}
	if entry["target_known"] != true || entry["target"] != float64(7) {
		t.Fatalf("target fields missing: %v", entry)
	}
	for _, field := range []string{"elapsed_ms", "submit_ms", "capture_ms", "apply_ms"} {
		if value, ok := entry[field].(float64); !ok || value <= 0 {
			t.Fatalf("%s = %v, want > 0 in %v", field, entry[field], entry)
		}
	}
	if entry["wal_writer"] != float64(3) || entry["wal_sequencer"] != float64(7) || entry["wal_observed_age_ms"] != float64(42) {
		t.Fatalf("WAL observation fields = writer=%v sequencer=%v age=%v, want 3/7/42",
			entry["wal_writer"], entry["wal_sequencer"], entry["wal_observed_age_ms"])
	}
}

// The WAL observation survives the deadline because it is recorded during polling, not queried
// again from the already-expired fence context.
func TestStoreLastColdWALPositionSurvivesFenceDeadline(t *testing.T) {
	q := &Store{
		tableName: "candles",
		walPosition: func(context.Context) (coldWALPosition, error) {
			return coldWALPosition{writer: 3, sequencer: 7}, nil
		},
	}
	if _, _, _, ok := q.LastColdWALPosition(); ok {
		t.Fatal("store reported WAL observation before any read")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := q.WaitApplied(ctx, 4); err == nil {
		t.Fatal("WaitApplied succeeded without advancing the writer")
	}
	writer, sequencer, ageMs, ok := q.LastColdWALPosition()
	if !ok || writer != 3 || sequencer != 7 || ageMs < 0 {
		t.Fatalf("LastColdWALPosition = (%d,%d,%d,%v), want (3,7,>=0,true)", writer, sequencer, ageMs, ok)
	}
}
