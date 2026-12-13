package recovery

import "testing"

func TestOneTargetedSettlePerRestart(t *testing.T) {
	m := NewManager(nil, 0, nil)
	const bucket = int64(1_790_000_100_000)

	m.EnqueueTargetedBucket("binance", "future", "BTC/USDT", "5m", bucket)
	m.EnqueueTargetedBucket("binance", "future", "BTC/USDT", "5m", bucket)
	if got := m.Stats().Enqueued; got != 1 {
		t.Fatalf("same bucket enqueued %d times, want 1", got)
	}
	select {
	case job := <-m.queue.ReadPriority():
		if !job.Priority {
			t.Fatal("EnqueueTargetedBucket did not mark the repair as priority")
		}
	default:
		t.Fatal("targeted settle missing from the priority lane")
	}

	m.EnqueueTargetedBucket("binance", "future", "BTC/USDT", "5m", bucket+300_000)
	if got := m.Stats().Enqueued; got != 2 {
		t.Fatalf("a new bucket was suppressed: enqueued=%d, want 2", got)
	}
}

// TestClosedBucketRepairIsNotSuppressedByTheEarlierTargetedEnqueue pins the post-close phase key.
//
// A bucket marked while it was OPEN is normally enqueued for a targeted repair then. When it
// closes, that mark still needs the settled read — but the normal dedupe key would drop the
// request as a duplicate of the earlier one. The post-close phase therefore has its own key: the
// earlier enqueue must not suppress it, and a second post-close request for the same bucket must
// not duplicate it.
func TestClosedBucketRepairIsNotSuppressedByTheEarlierTargetedEnqueue(t *testing.T) {
	t.Parallel()

	m := NewManager(nil, 0, nil)
	const bucket = int64(1_790_000_100_000)

	m.EnqueueTargetedBucket("binance", "future", "BTC/USDT", "5m", bucket)
	if got := m.Stats().Enqueued; got != 1 {
		t.Fatalf("open-bucket enqueue = %d, want 1", got)
	}

	m.EnqueueClosedBucketRepair("binance", "future", "BTC/USDT", "5m", bucket)
	if got := m.Stats().Enqueued; got != 2 {
		t.Fatalf("post-close repair was suppressed by the earlier open-bucket enqueue: enqueued=%d, want 2", got)
	}
	m.EnqueueClosedBucketRepair("binance", "future", "BTC/USDT", "5m", bucket)
	if got := m.Stats().Enqueued; got != 2 {
		t.Fatalf("post-close repair duplicated for one bucket: enqueued=%d, want 2", got)
	}

	// The post-close job is the second on the priority lane and carries the settle delay.
	<-m.queue.ReadPriority()
	select {
	case job := <-m.queue.ReadPriority():
		if job.TargetedBucket != bucket || job.TargetedTimeframe != "5m" || job.Delay < TargetedSettleDelay {
			t.Fatalf("post-close job = %+v, want the exact bucket and a settle delay of at least %v", job, TargetedSettleDelay)
		}
		if !job.Priority {
			t.Fatal("EnqueueClosedBucketRepair did not mark the repair as priority")
		}
	default:
		t.Fatal("post-close repair was not enqueued on the priority lane")
	}
}
