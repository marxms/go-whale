package recovery

import (
	"context"
	"reflect"
	"testing"

	"github.com/marxms/go-whale/internal/candle"
)

// repairEngineSpy records what the writer offered the engine and answers the retention question
// from a per-timestamp map, so the routing contract is asserted without a real ring.
type repairEngineSpy struct {
	retained map[int64]bool
	applied  []candle.Candle
}

func (s *repairEngineSpy) ApplyRepair(_, _, _, _ string, c candle.Candle) bool {
	s.applied = append(s.applied, c)
	return s.retained[c.Timestamp]
}

// projectionStoreSpy records what reached the projection and supplies the read answers.
type projectionStoreSpy struct {
	batches [][]candle.Candle
	current []candle.Candle
	score   []candle.Candle
	count   int64
}

func (s *projectionStoreSpy) SeedCandlesBatch(_ context.Context, _, _, _, _ string, cs []candle.Candle) error {
	s.batches = append(s.batches, append([]candle.Candle(nil), cs...))
	return nil
}

func (s *projectionStoreSpy) SeedCurrentBucketCandle(_ context.Context, _, _, _, _ string, c candle.Candle) error {
	s.current = append(s.current, c)
	return nil
}

func (s *projectionStoreSpy) GetCandlesByScoreRange(context.Context, string, string, string, string, int64, int64) ([]candle.Candle, error) {
	return s.score, nil
}

func (s *projectionStoreSpy) GetCandlesCount(context.Context, string, string, string, string) (int64, error) {
	return s.count, nil
}

// TestEngineStorageWriter_BatchRoutesByRetention proves the batch rule: every candle is offered
// to the engine, and only the ones the ring does NOT retain reach the projection store.
func TestEngineStorageWriter_BatchRoutesByRetention(t *testing.T) {
	t.Parallel()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "ROUTING/USDT"
		tf       = "5m"
	)
	inRing := candle.Candle{Timestamp: 100, Volume: 1, Source: string(candle.CandleMergeSourceRESTTotal)}
	outOfRing := candle.Candle{Timestamp: 200, Volume: 2, Source: string(candle.CandleMergeSourceRESTTotal)}

	engine := &repairEngineSpy{retained: map[int64]bool{100: true}}
	store := &projectionStoreSpy{}
	writer := EngineStorageWriter{Engine: engine, Store: store}

	if err := writer.SeedCandlesBatch(context.Background(), exchange, market, symbol, tf, []candle.Candle{inRing, outOfRing}); err != nil {
		t.Fatalf("SeedCandlesBatch: %v", err)
	}

	if len(engine.applied) != 2 || engine.applied[0].Timestamp != 100 || engine.applied[1].Timestamp != 200 {
		t.Fatalf("engine was offered %+v, want both buckets in order", engine.applied)
	}
	if len(store.batches) != 1 {
		t.Fatalf("projection received %d batch(es), want 1 with the out-of-ring bucket", len(store.batches))
	}
	if !reflect.DeepEqual(store.batches[0], []candle.Candle{outOfRing}) {
		t.Fatalf("projection batch = %+v, want only the out-of-ring bucket", store.batches[0])
	}
}

// TestEngineStorageWriter_RetainedOnlyBatchSkipsTheProjection is the control: when the engine
// keeps every bucket, the projection must receive nothing (the engine is the sole writer).
func TestEngineStorageWriter_RetainedOnlyBatchSkipsTheProjection(t *testing.T) {
	t.Parallel()

	engine := &repairEngineSpy{retained: map[int64]bool{100: true, 200: true}}
	store := &projectionStoreSpy{}
	writer := EngineStorageWriter{Engine: engine, Store: store}

	err := writer.SeedCandlesBatch(context.Background(), "binance", "future", "ROUTING/USDT", "5m", []candle.Candle{
		{Timestamp: 100}, {Timestamp: 200},
	})
	if err != nil {
		t.Fatalf("SeedCandlesBatch: %v", err)
	}
	if len(store.batches) != 0 {
		t.Fatalf("projection received %+v, want nothing when the engine retains every bucket", store.batches)
	}
}

// TestEngineStorageWriter_CurrentBucketRoutesByRetention covers the single open-bucket repair:
// retained goes through the engine, outside goes to the projection.
func TestEngineStorageWriter_CurrentBucketRoutesByRetention(t *testing.T) {
	t.Parallel()

	for _, retained := range []bool{true, false} {
		name := map[bool]string{true: "retained", false: "outside-the-ring"}[retained]
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			engine := &repairEngineSpy{retained: map[int64]bool{7: retained}}
			store := &projectionStoreSpy{}
			writer := EngineStorageWriter{Engine: engine, Store: store}
			current := candle.Candle{Timestamp: 7, Volume: 3, Source: string(candle.CandleMergeSourceRESTTotal)}

			if err := writer.SeedCurrentBucketCandle(context.Background(), "binance", "future", "ROUTING/USDT", "5m", current); err != nil {
				t.Fatalf("SeedCurrentBucketCandle: %v", err)
			}

			if len(engine.applied) != 1 || engine.applied[0].Timestamp != 7 {
				t.Fatalf("engine was offered %+v, want the current bucket", engine.applied)
			}
			if retained {
				if len(store.current) != 0 {
					t.Fatalf("projection received %+v, want nothing for a retained bucket", store.current)
				}
				return
			}
			if len(store.current) != 1 || store.current[0].Timestamp != 7 {
				t.Fatalf("projection received %+v, want the out-of-ring current bucket", store.current)
			}
		})
	}
}

// TestEngineStorageWriter_PersistConfirmedWritesTheProofRecord pins the operator-proof
// convergence rule: the record the two agreeing reads confirmed goes through to the store so a
// sink that missed the confirming revision stops serving the marked copy.
func TestEngineStorageWriter_PersistConfirmedWritesTheProofRecord(t *testing.T) {
	t.Parallel()

	confirmed := candle.Candle{Timestamp: 100, Volume: 7, Source: string(candle.CandleMergeSourceRESTTotal)}
	store := &projectionStoreSpy{}
	writer := EngineStorageWriter{Engine: &repairEngineSpy{}, Store: store}

	if err := writer.PersistConfirmed(context.Background(), "binance", "future", "ROUTING/USDT", "4h", confirmed); err != nil {
		t.Fatalf("PersistConfirmed: %v", err)
	}
	if len(store.batches) != 1 || !reflect.DeepEqual(store.batches[0], []candle.Candle{confirmed}) {
		t.Fatalf("store received %+v, want the confirmed record", store.batches)
	}
}

// TestEngineStorageWriter_ReadsDelegateToTheStore keeps the validator and the count reads on the
// projection tier the writer was handed.
func TestEngineStorageWriter_ReadsDelegateToTheStore(t *testing.T) {
	t.Parallel()

	want := []candle.Candle{{Timestamp: 42, Volume: 5}}
	store := &projectionStoreSpy{score: want, count: 9}
	writer := EngineStorageWriter{Engine: &repairEngineSpy{}, Store: store}

	got, err := writer.GetCandlesByScoreRange(context.Background(), "binance", "future", "ROUTING/USDT", "5m", 1, 2)
	if err != nil {
		t.Fatalf("GetCandlesByScoreRange: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("GetCandlesByScoreRange = %+v, want the store's %+v", got, want)
	}

	count, err := writer.GetCandlesCount(context.Background(), "binance", "future", "ROUTING/USDT", "5m")
	if err != nil {
		t.Fatalf("GetCandlesCount: %v", err)
	}
	if count != 9 {
		t.Fatalf("GetCandlesCount = %d, want the store's 9", count)
	}
}
