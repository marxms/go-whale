package questdb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/questdb/go-questdb-client/v3"

	"github.com/marxms/go-whale/internal/candle"
)

func TestWALBarrier_FixedTargetAllowsSequencerToKeepAdvancing(t *testing.T) {
	reads := 0
	q := &Store{walPosition: func(context.Context) (coldWALPosition, error) {
		reads++
		return coldWALPosition{writer: 7, sequencer: int64(99 + reads)}, nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := q.WaitApplied(ctx, 7); err != nil || reads != 1 {
		t.Fatalf("waited for moving sequencer: reads=%d err=%v", reads, err)
	}
}

func TestWALBarrier_SuspendedInvalidAndCancelledDoNotSucceed(t *testing.T) {
	tests := []struct {
		name     string
		position coldWALPosition
		readErr  error
		cancel   bool
	}{
		{name: "suspended", position: coldWALPosition{writer: 5, sequencer: 5, suspended: true}},
		{name: "invalid", position: coldWALPosition{writer: 6, sequencer: 5}},
		{name: "negative", position: coldWALPosition{writer: -1, sequencer: 5}},
		{name: "unavailable", readErr: errors.New("no metadata")},
		{name: "canceled", cancel: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := &Store{walPosition: func(context.Context) (coldWALPosition, error) { return tt.position, tt.readErr }}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
			defer cancel()
			if tt.cancel {
				cancel()
			}
			if err := q.WaitApplied(ctx, 5); err == nil {
				t.Fatal("invalid/unavailable apply was accepted")
			}
		})
	}
}

func TestWALBarrier_DelayedWriterAndCancellation(t *testing.T) {
	calls := 0
	q := &Store{walPosition: func(context.Context) (coldWALPosition, error) {
		calls++
		writer := int64(3)
		if calls > 1 {
			writer = 4
		}
		return coldWALPosition{writer: writer, sequencer: 9}, nil
	}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := q.WaitApplied(ctx, 4); err != nil || calls != 2 {
		t.Fatalf("did not wait for persisted writer: calls=%d err=%v", calls, err)
	}
	q.walPosition = func(context.Context) (coldWALPosition, error) { return coldWALPosition{writer: 3, sequencer: 4}, nil }
	canceled, cancelWait := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancelWait()
	if err := q.WaitApplied(canceled, 4); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cancel not propagated: %v", err)
	}
}

func TestWALBarrier_WorkerTurnDrainsPredecessorWithoutAdvancingOwnDay(t *testing.T) {
	sender := newFakeLineSender()
	q := &Store{ilpSender: sender, tableName: "candles", ctx: context.Background(), walPosition: func(context.Context) (coldWALPosition, error) {
		return coldWALPosition{writer: 9, sequencer: 9}, nil
	}}
	entries := scriptedEntries()
	old := &coldDayPlan{days: []*coldDayWrite{
		{entries: entries[:1], acknowledged: true, targetKnown: true, target: 7},
		{entries: entries[1:2], acknowledged: true, targetKnown: true, target: 8},
	}}
	q.pendingPlan = old
	p := NewPipeline(q, 16, time.Hour)
	for i := 1; i <= 2; i++ {
		var input []candleEntry
		if i == 1 {
			input = entries[3:]
		}
		if !p.flushWorkerTurn(input) {
			t.Fatal("confirmed predecessor did not permit the next turn")
		}
		if old.next != i || p.Stats().Flushed != 0 || p.Stats().RetryLen != 1 || p.pendingDays[0].acknowledged || sender.flushes != 0 {
			t.Fatalf("predecessor advanced pipeline DAY: old=%d stats=%+v", old.next, p.Stats())
		}
		if i == 1 && q.pendingPlan != old {
			t.Fatal("predecessor tail was discarded")
		}
	}
	if q.pendingPlan != nil {
		t.Fatal("fully confirmed predecessor was not released")
	}
	if !p.flushWorkerTurn(nil) || sender.flushes != 1 || len(sender.lines) != 1 || sender.lines[0].ts.UnixMilli() != entries[3].Candle.Timestamp || p.Stats().Flushed != 1 || p.Stats().RetryLen != 0 {
		t.Fatalf("own DAY was not submitted exactly once after predecessor: flushes=%d lines=%v stats=%+v", sender.flushes, sender.lines, p.Stats())
	}
}

func TestPipelinePartition_RealILPHTTPWaitsBetweenDays(t *testing.T) {
	var mu sync.Mutex
	bodies := []string{}
	acknowledged := int64(0)
	applied := int64(0)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		if acknowledged != applied {
			t.Errorf("next DAY sent before writer applied prior: ack=%d writer=%d", acknowledged, applied)
		}
		bodies = append(bodies, string(body))
		acknowledged++
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conf := candleILPConfig(srv.Listener.Addr().String())
	sender, err := questdb.LineSenderFromConf(ctx, conf)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := sender.Close(context.Background()); err != nil {
			t.Errorf("close ILP sender: %v", err)
		}
	}()
	q := &Store{ilpSender: sender, ilpConfStr: conf, tableName: "candles", ctx: ctx, cancel: cancel, walPosition: func(context.Context) (coldWALPosition, error) {
		mu.Lock()
		defer mu.Unlock()
		applied = acknowledged
		return coldWALPosition{writer: applied, sequencer: acknowledged}, nil
	}}
	p := NewPipeline(q, 16, time.Hour)
	p.flushBatches(scriptedEntries())
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 3 || p.Stats().Flushed != 4 {
		t.Fatalf("real HTTP framing not DAY-bound: bodies=%v stats=%+v", bodies, p.Stats())
	}
	if !strings.Contains(bodies[1], "close=2") || !strings.Contains(bodies[1], "close=3") || strings.Index(bodies[1], "close=2") > strings.Index(bodies[1], "close=3") {
		t.Fatalf("HTTP lost/reordered revisions: %q", bodies[1])
	}
	for i, body := range bodies {
		if n := strings.Count(strings.TrimSpace(body), "\n") + 1; n != []int{1, 2, 1}[i] {
			t.Fatalf("HTTP batch %d rowcount=%d", i, n)
		}
	}
}

func TestWALBarrier_FlushLostACKDoesNotRetrySnapshot(t *testing.T) {
	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		if err := conn.Close(); err != nil {
			t.Errorf("close lost-ACK connection: %v", err)
		}
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conf := candleILPConfig(srv.Listener.Addr().String())
	sender, err := questdb.LineSenderFromConf(ctx, conf)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := sender.Close(context.Background()); err != nil {
			t.Errorf("close ILP sender: %v", err)
		}
	}()
	q := &Store{ilpSender: sender, ilpConfStr: conf, tableName: "candles", ctx: ctx, cancel: cancel}
	groups := map[candle.SeriesKey][]candle.Candle{mustSeriesKey("binance", "future", "BTC/USDT", "5m"): {{Timestamp: 1, Close: 1}}}
	err = q.WriteBatches(ctx, groups)
	var uncertain *candle.ColdWriteUncertainError
	if !errors.As(err, &uncertain) || requests.Load() != 1 {
		t.Fatalf("lost ACK retried or classified unsent: requests=%d err=%v", requests.Load(), err)
	}
}

func TestWALBarrier_AtErrorDoesNotBecomeSentUncertainty(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sender := newFakeLineSender()
	sender.atErr = io.EOF
	q := &Store{ilpSender: sender, ilpConfStr: candleILPConfig("127.0.0.1:1"), tableName: "candles", ctx: ctx, cancel: cancel}
	groups := map[candle.SeriesKey][]candle.Candle{mustSeriesKey("binance", "future", "BTC/USDT", "5m"): {{Timestamp: 1, Close: 1}}}
	err := q.WriteBatches(ctx, groups)
	var uncertain *candle.ColdWriteUncertainError
	if err == nil || errors.As(err, &uncertain) || sender.flushes != 0 {
		t.Fatalf("pre-send At failure misclassified/transmitted: flushes=%d err=%v", sender.flushes, err)
	}
	if err := q.ilpSender.Close(context.Background()); err != nil {
		t.Errorf("close reset ILP sender: %v", err)
	}
}

// TestWALBarrier_FlushErrorAfterSequencingConfirmsWithoutReplay is the guard for the cold
// tier stopping on 2026-12-07.
//
// A flush whose ACK is lost is ambiguous, but the WAL answers the question the ACK cannot:
// if the candle table's sequencer advanced past the position captured BEFORE the batch,
// the commit entered the WAL and no second send may happen. Treating every flush error as
// uncertain fenced the day forever and the pipeline stopped admitting new candles.
func TestWALBarrier_FlushErrorAfterSequencingConfirmsWithoutReplay(t *testing.T) {
	sender := newFakeLineSender()
	sender.flushRr = errors.New(`Post "http://questdb:9000/write": EOF`)
	var mu sync.Mutex
	reads := 0
	proofReads := 0
	q := &Store{
		ilpSender: sender,
		tableName: "candles",
		ctx:       context.Background(),
		walPosition: func(context.Context) (coldWALPosition, error) {
			mu.Lock()
			defer mu.Unlock()
			reads++
			switch reads {
			case 1: // S0: captured before the batch is assembled.
				return coldWALPosition{writer: 10, sequencer: 10}, nil
			case 2: // S1: read after the lost ACK — the commit entered.
				return coldWALPosition{writer: 10, sequencer: 11}, nil
			default: // The writer catches up; the day is durable.
				return coldWALPosition{writer: 11, sequencer: 11}, nil
			}
		},
		// The WAL target only proves SOME commit applied. The row itself is the proof that
		// this batch committed, not another writer's.
		readBackRow: func(_ context.Context, _ candle.SeriesKey, ts int64) (candle.Candle, bool, error) {
			proofReads++
			return candle.Candle{Timestamp: ts, Close: 1}, true, nil
		},
	}
	groups := map[candle.SeriesKey][]candle.Candle{
		mustSeriesKey("binance", "future", "BTC/USDT", "5m"): {{Timestamp: 1, Close: 1}},
	}
	if err := q.WriteBatches(context.Background(), groups); err != nil {
		t.Fatalf("a flush the WAL sequenced was reported as a failure: %v", err)
	}
	if sender.flushes != 1 || len(sender.lines) != 1 {
		t.Fatalf("sequenced flush was resent or lost: flushes=%d lines=%d", sender.flushes, len(sender.lines))
	}
	if proofReads != 1 {
		t.Fatalf("the applied row was not read back: reads=%d", proofReads)
	}
	if got := q.rowsWritten.Load(); got != 1 {
		t.Fatalf("confirmed rows=%d want 1", got)
	}
}

// A flush error caused by the turn's own context expiring is the moment verification matters
// most: the commit may already be sequenced and applied. Reusing that expired context turned a
// committed DAY into a false ColdWriteUncertainError; the verification must use its own budget.
func TestWALBarrier_FlushErrorAfterTurnContextExpiredStillConfirms(t *testing.T) {
	sender := newFakeLineSender()
	sender.flushRr = errors.New("flush failed at turn deadline")
	ctx, cancel := context.WithCancel(context.Background())
	sender.onFlush = cancel // the turn deadline expires during the Flush
	var mu sync.Mutex
	reads := 0
	q := &Store{
		ilpSender: sender,
		tableName: "candles",
		ctx:       context.Background(),
		walPosition: func(readCtx context.Context) (coldWALPosition, error) {
			mu.Lock()
			defer mu.Unlock()
			reads++
			if reads > 1 && readCtx.Err() != nil {
				return coldWALPosition{}, readCtx.Err()
			}
			switch reads {
			case 1:
				return coldWALPosition{writer: 10, sequencer: 10}, nil
			case 2:
				return coldWALPosition{writer: 10, sequencer: 11}, nil
			default:
				return coldWALPosition{writer: 11, sequencer: 11}, nil
			}
		},
		readBackRow: func(_ context.Context, _ candle.SeriesKey, ts int64) (candle.Candle, bool, error) {
			return candle.Candle{Timestamp: ts, Close: 1}, true, nil
		},
	}
	groups := map[candle.SeriesKey][]candle.Candle{
		mustSeriesKey("binance", "future", "BTC/USDT", "5m"): {{Timestamp: 1, Close: 1}},
	}
	if err := q.WriteBatches(ctx, groups); err != nil {
		t.Fatalf("a commit sequenced before the turn deadline was classified uncertain: %v", err)
	}
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatalf("fixture did not expire the turn context: %v", ctx.Err())
	}
	if sender.flushes != 1 || q.rowsWritten.Load() != 1 {
		t.Fatalf("flushes=%d rows=%d want 1/1", sender.flushes, q.rowsWritten.Load())
	}
}

// TestWALBarrier_AppliedRowProofDecidesTheFlushError is the other half of the S1 reading.
// The sequencer can move because ANOTHER writer (seed, migration) committed; waiting for that
// position says nothing about this batch. Without reading the row back, the DAY would be ACKed
// with no proof that its candles exist.
func TestWALBarrier_AppliedRowProofDecidesTheFlushError(t *testing.T) {
	const day = int64(24 * time.Hour / time.Millisecond)
	key := mustSeriesKey("binance", "future", "BTC/USDT", "5m")
	tests := []struct {
		name    string
		found   bool
		row     candle.Candle
		wantErr bool
	}{
		{name: "the batch row is applied", found: true, row: candle.Candle{Timestamp: 2 * day, Close: 4, Volume: 7}},
		{name: "another writer advanced the sequencer", found: false, wantErr: true},
		{name: "the applied row carries another revision", found: true, row: candle.Candle{Timestamp: 2 * day, Close: 9, Volume: 7}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sender := newFakeLineSender()
			sender.flushRr = errors.New(`Post "http://questdb:9000/write": EOF`)
			reads := 0
			var proofKey candle.SeriesKey
			var proofTs int64
			q := &Store{
				ilpSender: sender,
				tableName: "candles",
				ctx:       context.Background(),
				walPosition: func(context.Context) (coldWALPosition, error) {
					reads++
					if reads == 1 {
						return coldWALPosition{writer: 10, sequencer: 10}, nil
					}
					// Advanced by a commit that is not this batch's.
					return coldWALPosition{writer: 11, sequencer: 11}, nil
				},
				readBackRow: func(_ context.Context, k candle.SeriesKey, ts int64) (candle.Candle, bool, error) {
					proofKey, proofTs = k, ts
					return tt.row, tt.found, nil
				},
			}
			groups := map[candle.SeriesKey][]candle.Candle{
				key: {{Timestamp: day, Close: 2, Volume: 5}, {Timestamp: 2 * day, Close: 4, Volume: 7}},
			}
			err := q.WriteBatches(context.Background(), groups)
			var uncertain *candle.ColdWriteUncertainError
			if got := errors.As(err, &uncertain); got != tt.wantErr {
				t.Fatalf("uncertain=%v want %v (err=%v)", got, tt.wantErr, err)
			}
			if sender.flushes != 1 {
				t.Fatalf("ambiguous flush was resent: flushes=%d", sender.flushes)
			}
			if proofKey != key || proofTs != 2*day {
				t.Fatalf("proof read key=%v ts=%d, want the batch's highest bucket %v/%d", proofKey, proofTs, key, 2*day)
			}
			wantRows := int64(2)
			if tt.wantErr {
				wantRows = 0
			}
			if got := q.rowsWritten.Load(); got != wantRows {
				t.Fatalf("confirmed rows=%d want %d", got, wantRows)
			}
		})
	}
}

// TestWriteBatches_RejectedRowIsUncertainNotAcknowledged is the guard for the partial DAY:
// written = total - rowErrors meant a row QuestDB rejected was counted as flushed while the
// DAY was ACKed, so the hole never entered quarantine nor the REST repair.
func TestWriteBatches_RejectedRowIsUncertainNotAcknowledged(t *testing.T) {
	sender := newFakeLineSender()
	sender.atErrByTs = map[int64]error{2: errors.New("bad value for column close")}
	q := &Store{
		ilpSender:  sender,
		ilpConfStr: candleILPConfig("127.0.0.1:1"),
		tableName:  "candles",
		ctx:        context.Background(),
	}
	defer func() {
		if err := q.ilpSender.Close(context.Background()); err != nil {
			t.Errorf("close reset sender: %v", err)
		}
	}()
	key := mustSeriesKey("binance", "future", "BTC/USDT", "5m")
	groups := map[candle.SeriesKey][]candle.Candle{
		key: {{Timestamp: 1, Close: 1}, {Timestamp: 2, Close: 2}},
	}
	err := q.WriteBatches(context.Background(), groups)
	var uncertain *candle.ColdWriteUncertainError
	if !errors.As(err, &uncertain) {
		t.Fatalf("a partially rejected DAY was acknowledged: %v", err)
	}
	if !strings.Contains(err.Error(), "1 of 2") {
		t.Fatalf("the rejection count is not named: %v", err)
	}
	if sender.flushes != 0 {
		t.Fatalf("the accepted prefix of a rejected DAY was transmitted: flushes=%d", sender.flushes)
	}
	if got := q.rowsWritten.Load(); got != 0 {
		t.Fatalf("rejected DAY counted rows as written: %d", got)
	}
}

// TestPipeline_RejectedRowQuarantinesTheDayAndKeepsItVisible proves the consumer side: the
// partial DAY goes to quarantine (never resent) and the loss survives the phase clearing.
func TestPipeline_RejectedRowQuarantinesTheDayAndKeepsItVisible(t *testing.T) {
	sender := newFakeLineSender()
	sender.atErrByTs = map[int64]error{2: errors.New("bad value for column close")}
	q := &Store{
		ilpSender:  sender,
		ilpConfStr: candleILPConfig("127.0.0.1:1"),
		tableName:  "candles",
		ctx:        context.Background(),
	}
	defer func() {
		if err := q.ilpSender.Close(context.Background()); err != nil {
			t.Errorf("close reset sender: %v", err)
		}
	}()
	p := NewPipeline(q, 16, time.Hour)
	quarantineDays, quarantineRows := -1.0, -1.0
	p.SetMetrics(Metrics{
		ColdPipelineQuarantinedDays: func(v float64) { quarantineDays = v },
		ColdPipelineQuarantinedRows: func(v float64) { quarantineRows = v },
	})
	entries := []candleEntry{
		{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m", Candle: candle.Candle{Timestamp: 1, Close: 1}},
		{Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m", Candle: candle.Candle{Timestamp: 2, Close: 2}},
	}
	if p.flushWorkerTurn(entries) {
		t.Fatal("a partially rejected DAY was reported as confirmed progress")
	}
	if !p.flushWorkerTurn(nil) {
		t.Fatal("the uncertain DAY did not leave the retry path")
	}
	stats := p.Stats()
	if stats.Quarantined != 1 || stats.QuarantineRows != 2 || stats.Flushed != 0 {
		t.Fatalf("rejected DAY was acknowledged: %+v", stats)
	}
	if stats.Blocked {
		t.Fatalf("quarantine left the tier fenced: %+v", stats)
	}
	if quarantineDays != 1 || quarantineRows != 2 {
		t.Fatalf("quarantine invisible to metrics: days=%v rows=%v", quarantineDays, quarantineRows)
	}
}

// TestWALBarrier_SequencedButUnappliedFlushStaysUncertain covers the third WAL outcome: the
// commit entered the sequencer but the writer did not apply it inside the short budget, so the
// outcome is genuinely unknown and must be quarantined rather than replayed.
func TestWALBarrier_SequencedButUnappliedFlushStaysUncertain(t *testing.T) {
	sender := newFakeLineSender()
	sender.flushRr = errors.New(`Post "http://questdb:9000/write": EOF`)
	var mu sync.Mutex
	reads := 0
	q := &Store{
		ilpSender: sender,
		tableName: "candles",
		ctx:       context.Background(),
		walPosition: func(context.Context) (coldWALPosition, error) {
			mu.Lock()
			defer mu.Unlock()
			reads++
			if reads == 1 {
				return coldWALPosition{writer: 10, sequencer: 10}, nil
			}
			return coldWALPosition{writer: 10, sequencer: 11}, nil
		},
	}
	groups := map[candle.SeriesKey][]candle.Candle{
		mustSeriesKey("binance", "future", "BTC/USDT", "5m"): {{Timestamp: 1, Close: 1}},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := q.WriteBatches(ctx, groups)
	var uncertain *candle.ColdWriteUncertainError
	if !errors.As(err, &uncertain) {
		t.Fatalf("unapplied sequenced commit was not uncertain: %v", err)
	}
	if sender.flushes != 1 {
		t.Fatalf("ambiguous commit was resent: flushes=%d", sender.flushes)
	}
}

// TestWALBarrier_FlushErrorBeforeSequencingResendsTheSameDayOnce proves the other side of
// the WAL ambiguity: a sequencer that did not move sent nothing, so the ordinary error must
// keep the DAY retryable and the retry must carry the same rows exactly once.
func TestWALBarrier_FlushErrorBeforeSequencingResendsTheSameDayOnce(t *testing.T) {
	sender := newFakeLineSender()
	sender.flushRr = errors.New(`dial tcp 192.0.2.10:9000: connect: connection refused`)
	q := &Store{
		ilpSender: sender,
		tableName: "candles",
		ctx:       context.Background(),
		walPosition: func(context.Context) (coldWALPosition, error) {
			return coldWALPosition{writer: 10, sequencer: 10}, nil
		},
	}
	p := NewPipeline(q, 16, time.Hour)
	entries := []candleEntry{{
		Exchange: "binance", MarketType: "future", Symbol: "BTC/USDT", Timeframe: "5m",
		Candle: candle.Candle{Timestamp: 1, Open: 2, High: 3, Low: 1, Close: 2, Volume: 4},
	}}
	if p.flushWorkerTurn(entries) {
		t.Fatal("a pre-send flush failure was reported as confirmed progress")
	}
	if sender.flushes != 1 || p.Stats().RetryLen != 1 || p.Stats().BlockedPhase == "UNCERTAIN" {
		t.Fatalf("pre-send failure did not stay retryable: flushes=%d stats=%+v", sender.flushes, p.Stats())
	}
	sender.flushRr = nil
	if !p.flushWorkerTurn(nil) {
		t.Fatal("the same DAY was not retried")
	}
	if sender.flushes != 2 {
		t.Fatalf("DAY submissions=%d want exactly one retry", sender.flushes)
	}
	if len(sender.lines) != 2 || !reflect.DeepEqual(sender.lines[0], sender.lines[1]) {
		t.Fatalf("retry changed the rows: %+v", sender.lines)
	}
	if p.Stats().Flushed != 1 || p.Stats().RetryLen != 0 {
		t.Fatalf("retry did not confirm exactly one row: %+v", p.Stats())
	}
}

// TestWALBarrier_IsolatedQuestDB823 is opt-in: its only writes are in the explicitly
// authorized private database. It verifies real SDK/PG compatibility, not production SLO.
func TestWALBarrier_IsolatedQuestDB823(t *testing.T) {
	if os.Getenv("WAL_TEST_ISOLATED") != "yes" {
		t.Skip("requires an explicitly isolated QuestDB 8.2.3")
	}
	ilpAddress, pgAddress := os.Getenv("WAL_TEST_ILP"), os.Getenv("WAL_TEST_PG")
	if ilpAddress == "" || pgAddress == "" {
		t.Fatal("isolated HTTP and PG addresses required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, "postgres://admin:quest@"+pgAddress+"/qdb?sslmode=disable&pool_max_conns=1")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	var version string
	if err := pool.QueryRow(ctx, "SELECT build").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(version, "8.2.3") {
		t.Fatalf("isolated database version is not 8.2.3: %q", version)
	}
	table := fmt.Sprintf("wal_arch_%d", time.Now().UnixNano())
	ddl := "CREATE TABLE " + table + " (timestamp TIMESTAMP,exchange SYMBOL,market_type SYMBOL,symbol SYMBOL,timeframe SYMBOL,open DOUBLE,high DOUBLE,low DOUBLE,close DOUBLE,volume DOUBLE,taker_buy_volume DOUBLE,taker_sell_volume DOUBLE) TIMESTAMP(timestamp) PARTITION BY DAY WAL DEDUP UPSERT KEYS(timestamp,exchange,market_type,symbol,timeframe)"
	if _, err := pool.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	var observationsMu sync.Mutex
	actualRequests := 0
	var dropNextACK atomic.Bool
	requestDays := []int64{}
	observedPositions := []coldWALPosition{}
	q := &Store{pgPool: pool, tableName: table, ctx: ctx, cancel: cancel}
	// A transparent proxy records the actual Go sender's request boundaries. Metadata
	// and apply barriers below are the production PG implementation, without a fake.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, readErr := io.ReadAll(r.Body)
		if readErr != nil {
			t.Error(readErr)
			http.Error(w, "read", 500)
			return
		}
		var day int64
		for i, line := range strings.Split(strings.TrimSpace(string(body)), "\n") {
			var timestamp int64
			if _, err := fmt.Sscanf(line[strings.LastIndex(line, " ")+1:], "%d", &timestamp); err != nil {
				t.Error(err)
				http.Error(w, "timestamp", 500)
				return
			}
			current := time.Unix(0, timestamp).UTC().Truncate(24 * time.Hour).UnixMilli()
			if i > 0 && current != day {
				t.Errorf("real request touches multiple DAYs: %d vs %d", current, day)
			}
			day = current
		}
		position, positionErr := q.readColdWALPosition(ctx)
		if positionErr != nil {
			t.Error(positionErr)
			http.Error(w, "metadata", 500)
			return
		}
		observationsMu.Lock()
		observedPositions = append(observedPositions, position)
		observationsMu.Unlock()
		if position.writer < position.sequencer {
			t.Errorf("next HTTP request entered while previous target unapplied: %+v", position)
		}
		target := url.URL{Scheme: "http", Host: ilpAddress, Path: r.URL.Path, RawQuery: r.URL.RawQuery}
		forwarded, err := http.NewRequestWithContext(ctx, r.Method, target.String(), strings.NewReader(string(body)))
		if err != nil {
			t.Error(err)
			http.Error(w, "request", 500)
			return
		}
		forwarded.Header = r.Header.Clone()
		response, err := http.DefaultClient.Do(forwarded) //nolint:gosec // G704: request targets a server created by this test.
		if err != nil {
			t.Error(err)
			http.Error(w, "forward", 500)
			return
		}
		defer func() {
			if err := response.Body.Close(); err != nil {
				t.Errorf("close forwarded response: %v", err)
			}
		}()
		observationsMu.Lock()
		actualRequests++
		requestDays = append(requestDays, day)
		observationsMu.Unlock()
		if response.StatusCode == http.StatusNoContent && dropNextACK.Swap(false) {
			// The real QuestDB ACK has arrived; only the Go client's ACK is lost.
			_, _ = io.Copy(io.Discard, response.Body)
			connection, _, hijackErr := w.(http.Hijacker).Hijack()
			if hijackErr != nil {
				t.Error(hijackErr)
				return
			}
			if err := connection.Close(); err != nil {
				t.Errorf("close dropped-ACK connection: %v", err)
			}
			return
		}
		w.WriteHeader(response.StatusCode)
		_, _ = io.Copy(w, response.Body)
	}))
	defer srv.Close()
	conf := candleILPConfig(srv.Listener.Addr().String())
	sender, err := questdb.LineSenderFromConf(ctx, conf)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := sender.Close(context.Background()); err != nil {
			t.Errorf("close ILP sender: %v", err)
		}
	}()
	q.ilpSender = sender
	q.ilpConfStr = conf
	p := NewPipeline(q, 16, time.Hour)
	// Modern dates avoid server timestamp-range restrictions; equal identities still
	// carry an original close and its later revision through the real sender.
	entries := scriptedEntries()
	base := time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC).UnixMilli()
	for i := range entries {
		entries[i].Candle.Timestamp += base
	}
	p.flushBatches(entries)
	observationsMu.Lock()
	requestCount := actualRequests
	observationsMu.Unlock()
	if requestCount != 3 || p.Stats().Flushed != 4 || p.Stats().Blocked {
		t.Fatalf("real integration failed: requests=%d stats=%+v", requestCount, p.Stats())
	}
	var count int64
	if err := pool.QueryRow(ctx, "SELECT count() FROM "+table).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("dedup/content count=%d want3", count)
	}
	// Read every persisted identity/value. QuestDB 8.2.3 PgWire does not match
	// the timestamp predicate with pgx's time.Time bind; compare the complete
	// result instead of inferring a missing financial row.
	rows, err := pool.Query(ctx, "SELECT cast(timestamp as long), close FROM "+table+" ORDER BY timestamp")
	if err != nil {
		t.Fatal(err)
	}
	expectedClose := []float64{1, 3, 4}
	observed := 0
	for rows.Next() {
		var timestamp int64
		var closeValue float64
		if err := rows.Scan(&timestamp, &closeValue); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		if observed >= len(expectedClose) || timestamp != (base+int64(observed)*int64(24*time.Hour/time.Millisecond))*1000 || closeValue != expectedClose[observed] {
			rows.Close()
			t.Fatalf("persisted row%d=(%d,%v), expected exact timestamp/value sequence", observed, timestamp, closeValue)
		}
		observed++
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if observed != 3 {
		t.Fatalf("persisted identities=%d want3", observed)
	}
	revised := expectedClose[1]

	observationsMu.Lock()
	t.Logf("QuestDB823 real SDK+PG integration: requests=%d request_days=%v positions_before_requests=%+v rows=%d revision=%v", actualRequests, requestDays, observedPositions, count, revised)
	observationsMu.Unlock()

	// A second real pipeline loses its first ACK after the database accepted it.
	// The WAL answers the ambiguity: the sequencer advanced, the highest row is
	// applied and reads back matching, so the pipeline confirms DAY1 without
	// replaying it and advances to its remaining DAYs.
	dropNextACK.Store(true)
	secondPipeline := NewPipeline(q, 16, time.Hour)
	secondEntries := scriptedEntries()
	for i := range secondEntries {
		secondEntries[i].Candle.Timestamp += base + 3*int64(24*time.Hour/time.Millisecond)
	}
	secondPipeline.flushBatches(secondEntries)
	secondPipeline.flushBatches(nil)
	secondPipeline.Stop(t.Context())
	observationsMu.Lock()
	requestCount = actualRequests
	observedDays := append([]int64(nil), requestDays...)
	observationsMu.Unlock()
	secondStats := secondPipeline.Stats()
	if requestCount != 6 || secondStats.Blocked || secondStats.BlockedPhase != "" || secondStats.Flushed != 4 || secondStats.RetryLen != 0 || secondStats.Quarantined != 0 || secondStats.QuarantineRows != 0 {
		t.Fatalf("real lost ACK replay/advance: requests=%d stats=%+v", requestCount, secondStats)
	}
	dayMs := int64(24 * time.Hour / time.Millisecond)
	wantDays := []int64{base, base + dayMs, base + 2*dayMs, base + 3*dayMs, base + 4*dayMs, base + 5*dayMs}
	if !reflect.DeepEqual(observedDays, wantDays) {
		t.Fatalf("request days=%v, want each DAY once in order %v (a repeated DAY is a replay)", observedDays, wantDays)
	}
	// This external observation confirms the persisted content outside the pipeline.
	target, err := q.CaptureApplyTarget(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.WaitApplied(ctx, target); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT count() FROM "+table).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 6 {
		t.Fatalf("real ACK-loss content: got%d rows want6 (three DAYs before plus three DAYs after the lost ACK)", count)
	}
	rows, err = pool.Query(ctx, "SELECT cast(timestamp as long), close FROM "+table+" ORDER BY timestamp")
	if err != nil {
		t.Fatal(err)
	}
	expectedClose = []float64{1, 3, 4, 1, 3, 4}
	observed = 0
	for rows.Next() {
		var timestamp int64
		var closeValue float64
		if err := rows.Scan(&timestamp, &closeValue); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		if observed >= len(expectedClose) || timestamp != (base+int64(observed)*dayMs)*1000 || closeValue != expectedClose[observed] {
			rows.Close()
			t.Fatalf("persisted row%d after lost ACK=(%d,%v), expected exact timestamp/value sequence", observed, timestamp, closeValue)
		}
		observed++
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if observed != 6 {
		t.Fatalf("persisted identities after lost ACK=%d want6", observed)
	}
	t.Logf("QuestDB823 real ACK lost after server204: requests=%d rows=%d stats=%+v; WAL proof confirmed the DAY without replay", requestCount, count, secondStats)
}
