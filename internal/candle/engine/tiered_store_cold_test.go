package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
	"github.com/marxms/go-whale/internal/retention"
)

// fakeColdAppender records what the TieredStore routes to the cold tier.
type fakeColdAppender struct {
	got []candle.Candle
	err error
}

func (f *fakeColdAppender) EnqueueClosedBlocking(_ context.Context, _, _, _, _ string, c candle.Candle) error {
	if f.err != nil {
		return f.err
	}
	f.got = append(f.got, c)
	return nil
}

func TestTieredStore_appendClosedToCold(t *testing.T) {
	ctx := context.Background()
	cs := []candle.Candle{{Timestamp: 1000}, {Timestamp: 2000}, {Timestamp: 3000}}

	t.Run("routes every closed candle when no retention clamp", func(t *testing.T) {
		fake := &fakeColdAppender{}
		ts := &TieredStore{coldAppender: fake}
		if err := ts.appendClosedToCold(ctx, "binance", "future", "BTC/USDT", "1h", cs); err != nil {
			t.Fatalf("unexpected error on full success: %v", err)
		}
		if len(fake.got) != 3 {
			t.Fatalf("want 3 routed to cold, got %d", len(fake.got))
		}
		// NEWEST FIRST: the admission budget is finite and a deep repair window can exceed
		// it. Ascending order spent the budget on history already stored and expired before
		// reaching the head, so the visible tail gap survived every pass.
		if got := []int64{fake.got[0].Timestamp, fake.got[1].Timestamp, fake.got[2].Timestamp}; got[0] != 3000 || got[1] != 2000 || got[2] != 1000 {
			t.Fatalf("cold admission order = %v, want newest first (3000,2000,1000)", got)
		}
	})

	// The write floor is the table's POLICY, not a standalone duration. `RetentionDays: 1`
	// cuts at `now − 2 days` (the window plus the spare day of the active partition). What is
	// outside the cut is not written; what is inside is.
	t.Run("retention clamp skips candles older than the cutoff", func(t *testing.T) {
		fake := &fakeColdAppender{}
		ts := &TieredStore{coldAppender: fake, coldBoundary: retention.Policy{Table: "candles", RetentionDays: 1}}
		now := time.Now().UnixMilli()
		old := now - 3*int64(24*time.Hour/time.Millisecond)    // outside retention
		recent := now - int64(10*time.Minute/time.Millisecond) // inside retention
		if err := ts.appendClosedToCold(ctx, "binance", "future", "BTC/USDT", "1h",
			[]candle.Candle{{Timestamp: old}, {Timestamp: recent}}); err != nil {
			t.Fatalf("retention-clamp success must not error: %v", err)
		}
		if len(fake.got) != 1 || fake.got[0].Timestamp != recent {
			t.Fatalf("retention clamp failed: got %+v (want only ts=%d)", fake.got, recent)
		}
	})

	t.Run("nil appender is a safe no-op", func(t *testing.T) {
		ts := &TieredStore{} // no appender wired (QuestDB disabled)
		if err := ts.appendClosedToCold(ctx, "binance", "future", "BTC/USDT", "1h", cs); err != nil {
			t.Fatalf("nil appender must be a nil-error no-op, got %v", err)
		}
	})

	// BELOW the diff threshold there is no probe at all (the read would cost more than the
	// redundant writes), so the cold tier already holding these buckets does NOT suppress them.
	// Above it, the stored values decide — see the threshold subtest below.
	t.Run("writes ALL batch candles below the diff threshold (no probe)", func(t *testing.T) {
		fake := &fakeColdAppender{}
		// Cold tier already holds ts=1000 and ts=2000 with an authoritative cumulative.
		// The removed guard would have skipped these; the simplified path must NOT.
		cold := &mockColdStore{candles: []candle.Candle{
			{Timestamp: 1000},
			{Timestamp: 2000},
		}}
		ts := &TieredStore{coldAppender: fake, cold: cold}
		batch := []candle.Candle{
			{Timestamp: 1000},
			{Timestamp: 2000},
			{Timestamp: 3000},
		}
		if err := ts.appendClosedToCold(ctx, "binance", "future", "BTC/USDT", "1h", batch); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(fake.got) != 3 {
			t.Fatalf("want ALL 3 batch candles routed to cold (no skip), got %d: %+v", len(fake.got), fake.got)
		}
	})

	// ABOVE THE DIFF THRESHOLD the stored record is compared, not merely its timestamp: the
	// restart re-seed of unchanged history must not rewrite the WAL, while a correction and a
	// hole (a cold row that is absent) are still written. The stored rows look like a REAL cold
	// read: the tier has no Source/completeness columns, so a read reconstructs both at zero
	// while the incoming seed carries rest_total.
	t.Run("above the diff threshold skips equal buckets and keeps corrections and holes", func(t *testing.T) {
		const bucketMs = int64(3600000)
		base := int64(1_000_000)
		mk := func(ts int64) candle.Candle {
			return candle.Candle{
				Timestamp: ts, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 10,
				TakerBuyVolume: 6, TakerSellVolume: 4, Source: "rest_total",
			}
		}
		stored := make([]candle.Candle, 0, 130)
		batch := make([]candle.Candle, 0, 132)
		for i := 0; i < 130; i++ {
			c := mk(base + int64(i)*bucketMs)
			read := c
			read.Source = "" // as read back from the cold tier
			stored = append(stored, read)
			batch = append(batch, c)
		}
		batch[0].Close = 1.6 // correction of a stored bucket
		hole := mk(base + 130*bucketMs)
		batch = append(batch, hole) // absent from cold: must be written

		fake := &fakeColdAppender{}
		ts := &TieredStore{coldAppender: fake, cold: &mockColdStore{candles: stored}}
		if err := ts.appendClosedToCold(ctx, "binance", "future", "BTC/USDT", "1h", batch); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(fake.got) != 2 {
			t.Fatalf("want only the correction and the hole written, got %d candles", len(fake.got))
		}
		got := make(map[int64]candle.Candle, len(fake.got))
		for _, c := range fake.got {
			got[c.Timestamp] = c
		}
		if corrected, ok := got[base]; !ok || corrected.Close != 1.6 {
			t.Fatalf("the corrected bucket was not written: %+v", got)
		}
		if _, ok := got[hole.Timestamp]; !ok {
			t.Fatalf("the cold hole was not written: %+v", got)
		}
	})

	// A batch below the threshold never reads the cold store, so a misbehaving one cannot affect
	// the write. (Above it, a failed read returns the batch unchanged — never drops a bar.)
	t.Run("below the threshold does not probe the cold store (write succeeds despite read failure)", func(t *testing.T) {
		fake := &fakeColdAppender{}
		cold := &mockColdStore{queryErr: errors.New("cold read must never be reached")}
		ts := &TieredStore{coldAppender: fake, cold: cold}
		batch := []candle.Candle{{Timestamp: 1000}, {Timestamp: 2000}}
		if err := ts.appendClosedToCold(ctx, "binance", "future", "BTC/USDT", "1h", batch); err != nil {
			t.Fatalf("no cold probe means a cold-read error is irrelevant, got %v", err)
		}
		if len(fake.got) != 2 {
			t.Fatalf("want all candles written without probing cold, got %d", len(fake.got))
		}
	})

	// A mid-batch abort (ctx-cancel / pipeline shutdown) MUST surface the error so
	// SeedCandlesBatch propagates it and gap-recovery retries. Logging and returning silently
	// would report the Redis success while post-abort candles were permanently lost from the
	// cold tier.
	t.Run("surfaces the error on mid-batch abort (observable + retryable)", func(t *testing.T) {
		sentinel := errors.New("pipeline stopped")
		fake := &fakeColdAppender{err: sentinel}
		ts := &TieredStore{coldAppender: fake}
		rec := newEngineTestMetrics()
		ts.SetMetrics(rec.port())
		before := rec.coldAborted
		err := ts.appendClosedToCold(ctx, "binance", "future", "BTC/USDT", "1h", cs)
		if err == nil {
			t.Fatal("expected a non-nil error on abort, got nil (silent drop regression)")
		}
		if !errors.Is(err, sentinel) {
			t.Fatalf("abort error must wrap the appender cause, got %v", err)
		}
		if len(fake.got) != 0 {
			t.Fatalf("expected no candles recorded on error, got %d", len(fake.got))
		}
		if after := rec.coldAborted; after <= before {
			t.Fatalf("cold_append_aborted_total not incremented: before=%v after=%v", before, after)
		}
	})
}

// NO POLICY IS NOT A PANIC. The boundary became a port (interface);
// a TieredStore assembled without a durable tier — or a test that only wires
// the appender — must write everything, which is the same contract as a
// zeroed policy. Calling a method on a nil interface would crash the process
// in the middle of the seed.
func TestTieredStore_ColdWriteFloorWithoutBoundaryIsNoClamp(t *testing.T) {
	ts := &TieredStore{}
	if _, clamped := ts.coldWriteFloor(time.Now()); clamped {
		t.Fatal("without an injected policy the write floor applied a clamp")
	}
}
