package binancesdk

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// The capacity-1 channel dropped a signal whenever one was already queued: measured
// reconnect_signals_dropped_total=64. Two consecutive signals must collapse into one
// reconnect, never into zero.
func TestReconnectQueueCoalescesTwoSignalsIntoOneWorkItem(t *testing.T) {
	q := newReconnectQueue()
	first := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

	if coalesced := q.signal(reconnectRequest{partition: 0, reason: "first", at: first}); coalesced {
		t.Fatal("the first signal reported a coalesce")
	}
	if coalesced := q.signal(reconnectRequest{partition: 0, reason: "second", at: first.Add(time.Second)}); !coalesced {
		t.Fatal("the second signal was not coalesced into the pending one")
	}

	req, ok := q.take()
	if !ok {
		t.Fatal("two signals left no work item: the reconnect was lost")
	}
	if req.partition != 0 || req.reason != "first" {
		t.Fatalf("work item = %+v, want the first request preserved", req)
	}
	if !req.at.Equal(first) {
		t.Fatalf("observation time = %v, want the earliest %v: the gap window must not shrink", req.at, first)
	}
	if _, ok := q.take(); ok {
		t.Fatal("a coalesced duplicate produced a second work item")
	}
}

// Conflicting partitions cannot both be healed by one scoped reconnect: the queue escalates
// to the fleet path instead of silently discarding one of them.
func TestReconnectQueueEscalatesConflictingPartitionsToFleet(t *testing.T) {
	q := newReconnectQueue()
	q.signal(reconnectRequest{partition: 0, reason: "p0"})
	q.signal(reconnectRequest{partition: 1, reason: "p1"})

	req, ok := q.take()
	if !ok {
		t.Fatal("no work item after two partition signals")
	}
	if req.partition != -1 {
		t.Fatalf("partition = %d, want -1 (fleet rebuild) so neither signal is lost", req.partition)
	}
}

// A request that already paid the stability delay must not pay it again when a fresh failure
// coalesces into it: the wait that passed also covers the failure that arrived during it.
func TestReconnectQueueKeepsAnAlreadyPaidStabilityWait(t *testing.T) {
	q := newReconnectQueue()
	q.signal(reconnectRequest{partition: 0, reason: "delayed", delayed: true})
	q.signal(reconnectRequest{partition: 0, reason: "fresh", delayed: false})

	req, ok := q.take()
	if !ok {
		t.Fatal("no work item")
	}
	if !req.delayed {
		t.Fatal("the coalesced request lost its paid stability wait and would be delayed twice")
	}
}

// The worker loop consumes one coalesced item for two signals.
func TestReconnectWorkerRunsOnceForTwoCoalescedSignals(t *testing.T) {
	q := newReconnectQueue()
	q.signal(reconnectRequest{partition: 0, reason: "first"})
	q.signal(reconnectRequest{partition: 0, reason: "second"})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int32
	go (&SDKClient{}).runReconnectWorker(ctx, q, func(reconnectRequest) { calls.Add(1) })

	if !waitFor(t, time.Second, func() bool { return calls.Load() == 1 }) {
		t.Fatalf("worker calls = %d, want 1", calls.Load())
	}
	time.Sleep(50 * time.Millisecond)
	if got := calls.Load(); got != 1 {
		t.Fatalf("worker calls = %d, want 1: a coalesced duplicate ran another reconnect", got)
	}
}

// A signal that arrives WHILE a reconnect is running must survive it. The old code drained
// the channel after the reconnect, discarding exactly this signal and leaving a dead partition
// with no queued recovery.
func TestReconnectWorkerDoesNotLoseSignalArrivingDuringReconnect(t *testing.T) {
	q := newReconnectQueue()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	go (&SDKClient{}).runReconnectWorker(ctx, q, func(reconnectRequest) {
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
	})

	q.signal(reconnectRequest{partition: 0, reason: "first"})
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("the worker never started the first reconnect")
	}
	q.signal(reconnectRequest{partition: 1, reason: "arrived during the reconnect"})
	close(release)

	if !waitFor(t, time.Second, func() bool { return calls.Load() == 2 }) {
		t.Fatalf("worker calls = %d, want 2: the signal arriving during the reconnect was lost", calls.Load())
	}
}

// requestReconnect is the SDK-level entrypoint; it must write to the queue rather than drop.
func TestRequestReconnectNeverDropsASecondSignal(t *testing.T) {
	c := &SDKClient{reconnectQueue: newReconnectQueue()}
	c.requestReconnect(0, "first")
	c.requestReconnect(0, "second")

	if _, ok := c.reconnectQueue.take(); !ok {
		t.Fatal("no pending reconnect after requestReconnect")
	}
	if _, ok := c.reconnectQueue.take(); ok {
		t.Fatal("two identical signals produced two reconnect work items")
	}
}
