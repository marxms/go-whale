package binancesdk

import (
	"context"
	"sync"
	"time"
)

// reconnectQueue is a coalescing notification with NO loss. The previous capacity-1 channel
// dropped a signal whenever one was already queued — measured reconnect_signals_dropped_total=64
// — so a partition that failed while another reconnect waited could stay dead. Here the
// durable state is `pending` under a mutex; the channel is only a wake-up token. Duplicates
// coalesce into one work item; conflicting partitions escalate to a fleet rebuild (-1) so
// neither one is silently discarded.
type reconnectQueue struct {
	mu      sync.Mutex
	pending reconnectRequest
	queued  bool
	notify  chan struct{}
}

func newReconnectQueue() *reconnectQueue {
	return &reconnectQueue{notify: make(chan struct{}, 1)}
}

// signal records a reconnect request. It returns true when the request was coalesced into an
// already pending one (so callers can observe churn without treating it as a drop).
func (q *reconnectQueue) signal(req reconnectRequest) bool {
	q.mu.Lock()
	if q.queued {
		q.pending.at = earliestTime(q.pending.at, req.at)
		if q.pending.partition != req.partition {
			// One scoped reconnect cannot heal both partitions. Escalating is the only
			// coalescing that loses neither signal.
			q.pending.partition = -1
			q.pending.reason = "coalesced: " + req.reason
		}
		// If EITHER request already paid the stability delay, the worker must not pay it
		// again: the wait that passed also covers the failure that arrived during it.
		q.pending.delayed = q.pending.delayed || req.delayed
		q.mu.Unlock()
		return true
	}
	q.pending = req
	q.queued = true
	q.mu.Unlock()

	select {
	case q.notify <- struct{}{}:
	default:
		// A token is already present. The pending request itself is the durable signal, so
		// dropping this redundant token loses nothing.
	}
	return false
}

// take claims the pending request, if any. Only the single worker calls it.
func (q *reconnectQueue) take() (reconnectRequest, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.queued {
		return reconnectRequest{}, false
	}
	req := q.pending
	q.pending = reconnectRequest{}
	q.queued = false
	return req, true
}

// earliestTime keeps the earliest observation so a coalesced request never shortens the
// gap-recovery window of the failure it represents.
func earliestTime(a, b time.Time) time.Time {
	if a.IsZero() {
		return b
	}
	if b.IsZero() || a.Before(b) {
		return a
	}
	return b
}

// runReconnectWorker is the single consumer. It never drains a signal that arrived during a
// reconnect: the token remains and the next loop pass claims it. The stale guard in
// reconnectAndResubscribe discards requests the finished reconnect already healed.
func (c *SDKClient) runReconnectWorker(ctx context.Context, q *reconnectQueue, handle func(reconnectRequest)) {
	if q == nil || handle == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-q.notify:
		}
		req, ok := q.take()
		if !ok {
			continue
		}
		handle(req)
	}
}
