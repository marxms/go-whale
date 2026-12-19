package recovery

import (
	"slices"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

func TestOneTargetedSettlePerRestart(t *testing.T) {
	m := NewManager(nil, 0, nil)
	bucket := candle.BucketTimestamp(time.Now().UnixMilli(), "5m")
	nextBucket := bucket + int64(candle.ParseTimeframeToSeconds("5m"))*1000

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

	m.EnqueueTargetedBucket("binance", "future", "BTC/USDT", "5m", nextBucket)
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
	// Close is 10 minutes away, well outside the close-clock tolerance: this is an open bucket
	// regardless of where the test runs inside the current bucket.
	openBucket := candle.BucketTimestamp(time.Now().Add(10*time.Minute).UnixMilli(), "5m")

	m.EnqueueTargetedBucket("binance", "future", "BTC/USDT", "5m", openBucket)
	if got := m.Stats().Enqueued; got != 1 {
		t.Fatalf("open-bucket enqueue = %d, want 1", got)
	}

	m.EnqueueClosedBucketRepair("binance", "future", "BTC/USDT", "5m", openBucket)
	if got := m.Stats().Enqueued; got != 2 {
		t.Fatalf("post-close repair was suppressed by the earlier open-bucket enqueue: enqueued=%d, want 2", got)
	}
	m.EnqueueClosedBucketRepair("binance", "future", "BTC/USDT", "5m", openBucket)
	if got := m.Stats().Enqueued; got != 2 {
		t.Fatalf("post-close repair duplicated for one bucket: enqueued=%d, want 2", got)
	}

	// The post-close job is the second on the priority lane and carries the settle delay.
	<-m.queue.ReadPriority()
	select {
	case job := <-m.queue.ReadPriority():
		if job.TargetedBucket != openBucket || job.TargetedTimeframe != "5m" || job.Delay < TargetedSettleDelay {
			t.Fatalf("post-close job = %+v, want the exact bucket and a settle delay of at least %v", job, TargetedSettleDelay)
		}
		if !job.Priority {
			t.Fatal("EnqueueClosedBucketRepair did not mark the repair as priority")
		}
	default:
		t.Fatal("post-close repair was not enqueued on the priority lane")
	}
}

// TestBootSettleAndClosedRepairShareOneClosedRead guards the duplicate authoritative read:
// a bucket that is both the boot bucket and marked when closed must be fetched once, in either
// callback order, while an earlier open-bucket read still does not suppress the closed read.
func TestBootSettleAndClosedRepairShareOneClosedRead(t *testing.T) {
	t.Parallel()

	closedBucket := candle.BucketTimestamp(time.Now().UnixMilli()-600_000, "5m")
	for _, order := range []string{"boot-first", "postclose-first"} {
		t.Run(order, func(t *testing.T) {
			m := NewManager(nil, 0, nil)
			if order == "boot-first" {
				m.EnqueueBootBucketSettle("binance", "future", "BTC/USDT", "5m", closedBucket)
				m.EnqueueClosedBucketRepair("binance", "future", "BTC/USDT", "5m", closedBucket)
			} else {
				m.EnqueueClosedBucketRepair("binance", "future", "BTC/USDT", "5m", closedBucket)
				m.EnqueueBootBucketSettle("binance", "future", "BTC/USDT", "5m", closedBucket)
			}
			if got := m.Stats().Enqueued; got != 1 {
				t.Fatalf("closed bucket enqueued %d times, want 1", got)
			}
			select {
			case <-m.queue.ReadPriority():
			default:
				t.Fatal("no job on the priority lane")
			}
		})
	}

	t.Run("closed-enqueue-first", func(t *testing.T) {
		m := NewManager(nil, 0, nil)
		m.EnqueueTargetedBucket("binance", "future", "BTC/USDT", "5m", closedBucket)
		m.EnqueueBootBucketSettle("binance", "future", "BTC/USDT", "5m", closedBucket)
		if got := m.Stats().Enqueued; got != 1 {
			t.Fatalf("closed enqueue + boot settle = %d jobs, want 1", got)
		}
	})

	t.Run("open-enqueue-does-not-suppress-boot", func(t *testing.T) {
		m := NewManager(nil, 0, nil)
		openBucket := candle.BucketTimestamp(time.Now().Add(10*time.Minute).UnixMilli(), "5m")
		m.EnqueueTargetedBucket("binance", "future", "BTC/USDT", "5m", openBucket)
		m.EnqueueBootBucketSettle("binance", "future", "BTC/USDT", "5m", openBucket)
		if got := m.Stats().Enqueued; got != 2 {
			t.Fatalf("open enqueue suppressed boot settle: enqueued=%d, want 2", got)
		}
	})
}

func TestNewManagerDefaultsReadbackBackoff(t *testing.T) {
	m := NewManager(nil, 0, nil)
	if len(m.readbackBackoff) == 0 {
		t.Fatal("NewManager left readbackBackoff empty; a transient async write would be misclassified")
	}
	if want := defaultReadbackBackoff(); !slices.Equal(m.readbackBackoff, want) {
		t.Fatalf("readbackBackoff = %v, want %v", m.readbackBackoff, want)
	}
}
