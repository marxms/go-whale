package recovery

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

type symbolRecordingWriter struct {
	*recordingWriter
	mu   sync.Mutex
	syms map[string]int
}

func (w *symbolRecordingWriter) SeedCandlesBatch(_ context.Context, _, _, symbol, _ string, _ []candle.Candle) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.syms == nil {
		w.syms = make(map[string]int)
	}
	w.syms[symbol]++
	return nil
}

func (w *symbolRecordingWriter) count(symbol string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.syms[symbol]
}

// A flood of targeted repairs must not starve the bulk queue. The worker drains priority in a
// bounded burst and then takes one bulk job, so a large hole enqueued as a window batch still
// runs while exact buckets are being repaired.
func TestWorkerDoesNotStarveBulkUnderPriorityFlood(t *testing.T) {
	const tf = "5m"
	w := &symbolRecordingWriter{recordingWriter: newRecordingWriter()}
	now := time.Now()
	c := candle.Candle{Timestamp: now.Add(-10 * time.Minute).Truncate(5 * time.Minute).UnixMilli(), Open: 1, High: 1, Low: 1, Close: 1, Volume: 1}
	f := fakeFiller{historical: []candle.Candle{c}}
	m := newTestManager(f, w, staleProvider{ts: now.Add(-2 * time.Hour).UnixMilli()})
	m.tfReg = candle.NewTimeframeRegistry([]string{tf})
	m.maxWorkers = 1

	old := now.Add(-48 * time.Hour).UnixMilli()
	for i := 0; i < 40; i++ {
		// Distinct symbols: the targeted enqueue dedupes per symbol/timeframe/bucket.
		m.EnqueueTargetedBucket("binance", "future", "PRI"+string(rune('A'+i%26))+string(rune('A'+i/26))+"/USDT", tf, old)
	}
	if got := m.queue.Enqueue(RecoveryJob{
		ExchangeID: "binance", MarketType: "future", Symbol: "BULK/USDT",
		DisconnectTime: now.Add(-time.Hour), ReconnectTime: now,
	}); got != enqueueResultQueued {
		t.Fatalf("bulk enqueue = %v", got)
	}

	m.Start(t.Context())
	defer m.Stop()

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if w.count("BULK/USDT") > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("bulk job never ran while %d targeted jobs were queued — priority starved it", m.queue.Len())
}

// A bounded window goes on the PRIORITY lane with no start delay: it is rare, it is measured,
// and the bulk FIFO is continuously fed by reconnect sweeps that otherwise keep it at the tail
// (measured: SNX 227 frozen for 30+ minutes while the queue churned).
func TestEnqueueBoundedBatch_UsesPriorityWithoutDelay(t *testing.T) {
	m := &Manager{queue: NewCoalescingQueue(16, 16)}
	now := time.Now()
	m.EnqueueBoundedBatch("binance", "future", []string{"SNX/USDT"}, now.Add(-19*time.Hour), now)

	select {
	case job := <-m.queue.ReadPriority():
		if !job.BoundedWindow || job.Delay != 0 || job.Symbol != "SNX/USDT" {
			t.Fatalf("bounded job = %+v, want BoundedWindow, delay 0 and SNX/USDT", job)
		}
	default:
		t.Fatal("no job on the priority lane; the bounded window went to the bulk FIFO")
	}
	select {
	case job := <-m.queue.Read():
		t.Fatalf("bounded job leaked to the bulk channel: %+v", job)
	default:
	}
}

// A dedicated priority worker must run a bounded batch even while the bulk workers are all
// parked in a reconnect sweep's start delay. Before the split, a sweep flood slept every
// worker and the batch sat queued with failed=0 (measured: XOM/USDBRL, 20+ minutes).
func TestBoundedBatchRunsWhileBulkJobsAreDelayed(t *testing.T) {
	const tf = "5m"
	w := &symbolRecordingWriter{recordingWriter: newRecordingWriter()}
	now := time.Now()
	c := candle.Candle{Timestamp: now.Add(-10 * time.Minute).Truncate(5 * time.Minute).UnixMilli(), Open: 1, High: 1, Low: 1, Close: 1, Volume: 1}
	m := newTestManager(fakeFiller{historical: []candle.Candle{c}}, w, staleProvider{ts: now.Add(-2 * time.Hour).UnixMilli()})
	m.tfReg = candle.NewTimeframeRegistry([]string{tf})
	m.maxWorkers = 2
	m.priorityWorkers = 1

	// Two bulk jobs with a 3s start delay occupy the single bulk worker.
	for _, sym := range []string{"BULK1/USDT", "BULK2/USDT"} {
		if got := m.queue.Enqueue(RecoveryJob{
			ExchangeID: "binance", MarketType: "future", Symbol: sym,
			DisconnectTime: now.Add(-time.Hour), ReconnectTime: now, Delay: 3 * time.Second,
		}); got != enqueueResultQueued {
			t.Fatalf("bulk enqueue = %v", got)
		}
	}
	m.EnqueueBoundedBatch("binance", "future", []string{"XOM/USDT"}, now.Add(-21*time.Hour), now)

	m.Start(t.Context())
	defer m.Stop()

	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if w.count("XOM/USDT") > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("bounded batch did not run while the bulk worker slept (bulk runs: %d) — the priority lane has no dedicated worker", w.count("BULK1/USDT")+w.count("BULK2/USDT"))
}
