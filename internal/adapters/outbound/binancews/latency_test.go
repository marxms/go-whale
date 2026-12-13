package binancews

import (
	"sync"
	"testing"
	"time"
)

// TestHandlerHistogramBucketsSlowHandlers pins the power-of-two millisecond buckets: a 5 ms
// handler lands in the 8 ms bucket, sub-millisecond work in the 1 ms bucket, and the p99 ignores a
// single slow tail sample.
func TestHandlerHistogramBucketsSlowHandlers(t *testing.T) {
	t.Parallel()

	var slow handlerHistogram
	slow.record(5 * time.Millisecond)
	if got := slow.p99BucketMs(); got != 8 {
		t.Fatalf("p99 bucket = %d ms, want 8: 5 ms is in [4,8)", got)
	}

	var fast handlerHistogram
	fast.record(200 * time.Microsecond)
	if got := fast.p99BucketMs(); got != 1 {
		t.Fatalf("p99 bucket = %d ms, want 1: sub-millisecond work is the first bucket", got)
	}

	var mixed handlerHistogram
	for i := 0; i < 99; i++ {
		mixed.record(time.Millisecond)
	}
	mixed.record(time.Second)
	if got := mixed.p99BucketMs(); got != 2 {
		t.Fatalf("p99 bucket = %d ms, want 2: one slow sample in 100 is the tail, not the p99", got)
	}

	var empty handlerHistogram
	if got := empty.p99BucketMs(); got != 0 {
		t.Fatalf("empty p99 bucket = %d ms, want 0", got)
	}
}

// TestHandlerHistogramIsBounded proves the fixed array saturates instead of growing: an absurd
// duration lands in the last bucket and every record remains allocation-free and lock-free.
func TestHandlerHistogramIsBounded(t *testing.T) {
	t.Parallel()

	var h handlerHistogram
	const worst = time.Hour
	for i := 0; i < handlerBucketCount*4; i++ {
		h.record(worst)
	}
	if got, want := h.p99BucketMs(), handlerBucketUpperMs(handlerBucketCount-1); got != want {
		t.Fatalf("p99 bucket = %d ms, want the saturated last bucket %d ms", got, want)
	}
	if got := h.total.Load(); got != handlerBucketCount*4 {
		t.Fatalf("total = %d, want every record counted", got)
	}
}

// TestPongRTTRingRecordsAndStaysBounded proves the ring records a sample, reports it, and keeps a
// fixed window instead of growing with every heartbeat.
func TestPongRTTRingRecordsAndStaysBounded(t *testing.T) {
	t.Parallel()

	var ring pongRTTRing
	ring.record(10 * time.Millisecond)
	if got := ring.p99Ms(); got != 10 {
		t.Fatalf("p99 = %d ms, want the single recorded sample 10", got)
	}

	for i := 0; i < pongRTTRingSize+5; i++ {
		ring.record(time.Duration(i+20) * time.Millisecond)
	}
	if got := ring.count; got != pongRTTRingSize {
		t.Fatalf("retained samples = %d, want the bound %d", got, pongRTTRingSize)
	}
	if got, want := ring.p99Ms(), int64(pongRTTRingSize+24); got != want {
		t.Fatalf("p99 = %d ms, want %d (the largest retained sample)", got, want)
	}
}

// TestLatencyHistogramConcurrentRecords runs the frame-path record from several goroutines; the
// atomics must lose no sample.
func TestLatencyHistogramConcurrentRecords(t *testing.T) {
	t.Parallel()

	var h handlerHistogram
	const workers, perWorker = 8, 1000
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				h.record(2 * time.Millisecond)
			}
		}()
	}
	wg.Wait()
	if got := h.total.Load(); got != workers*perWorker {
		t.Fatalf("total = %d, want %d", got, workers*perWorker)
	}
	if got := h.p99BucketMs(); got != 4 {
		t.Fatalf("p99 bucket = %d ms, want 4 (2 ms is in [2,4))", got)
	}
}
