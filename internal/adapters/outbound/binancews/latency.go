package binancews

import (
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// handlerBucketCount bounds the data-handler histogram. Twelve buckets cover 0..2047 ms and
// saturate above that: a frame handler has no business running longer, and a fixed array keeps the
// frame path allocation-free and lock-free.
const handlerBucketCount = 12

// handlerHistogram records data-handler durations. Bucket 0 holds sub-millisecond work; bucket i
// (i >= 1) holds [2^(i-1), 2^i) milliseconds, so 5 ms lands in bucket 3 and is reported as the
// 8 ms bucket. Atomic counters on purpose: every frame records here.
type handlerHistogram struct {
	buckets [handlerBucketCount]atomic.Uint64
	total   atomic.Uint64
}

// handlerBucketUpperMs is the inclusive upper bound of a bucket, in milliseconds.
func handlerBucketUpperMs(index int) int64 {
	if index < 0 {
		return 0
	}
	return int64(1) << uint(index)
}

// record adds one duration. Allocation-free: one atomic add (plus the total).
func (h *handlerHistogram) record(d time.Duration) {
	index := 0
	if ms := d.Milliseconds(); ms > 0 {
		index = bits.Len64(uint64(ms))
		if index >= handlerBucketCount {
			index = handlerBucketCount - 1
		}
	}
	h.buckets[index].Add(1)
	h.total.Add(1)
}

// p99BucketMs returns the upper bound of the bucket containing the 99th percentile. Zero means no
// sample has been recorded yet.
func (h *handlerHistogram) p99BucketMs() int64 {
	total := h.total.Load()
	if total == 0 {
		return 0
	}
	threshold := (total*99 + 99) / 100 // ceil(0.99 * total)
	var cumulative uint64
	for i := range h.buckets {
		cumulative += h.buckets[i].Load()
		if cumulative >= threshold {
			return handlerBucketUpperMs(i)
		}
	}
	return handlerBucketUpperMs(handlerBucketCount - 1)
}

// pongRTTRingSize bounds the retained pong round trips. A sample arrives once per heartbeat
// (~30 s), so a small ring is enough evidence and a mutex there is not a frame-path cost.
const pongRTTRingSize = 16

// pongRTTRing keeps the newest pong round trips in milliseconds.
type pongRTTRing struct {
	mu     sync.Mutex
	values [pongRTTRingSize]int64
	next   int
	count  int
}

// record stores one round trip, overwriting the oldest sample when the ring is full. Samples are
// ceiling milliseconds: a sub-millisecond loopback RTT is a real measurement, and truncating it to
// zero would make it indistinguishable from "no sample yet" in the health report.
func (r *pongRTTRing) record(d time.Duration) {
	ms := (d + time.Millisecond - 1) / time.Millisecond
	r.mu.Lock()
	r.values[r.next] = int64(ms)
	r.next = (r.next + 1) % pongRTTRingSize
	if r.count < pongRTTRingSize {
		r.count++
	}
	r.mu.Unlock()
}

// p99Ms returns the 99th percentile of the retained samples; zero means none.
func (r *pongRTTRing) p99Ms() int64 {
	r.mu.Lock()
	count := r.count
	var sorted [pongRTTRingSize]int64
	copy(sorted[:], r.values[:])
	r.mu.Unlock()
	if count == 0 {
		return 0
	}
	slices.Sort(sorted[:count])
	index := (count*99+99)/100 - 1 // ceil(0.99*count) - 1
	if index < 0 {
		index = 0
	}
	if index >= count {
		index = count - 1
	}
	return sorted[index]
}
