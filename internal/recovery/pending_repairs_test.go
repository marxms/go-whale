package recovery

import (
	"context"
	"testing"
	"time"
)

// parkDelayed pops the next priority job and lets the manager park it. The worker path is
// synchronous for a delayed job: process() schedules the start and returns without touching the
// network, so the test never sleeps and never dials.
func parkDelayed(t *testing.T, m *Manager) RecoveryJob {
	t.Helper()
	select {
	case job := <-m.queue.ReadPriority():
		m.process(context.Background(), 0, job)
		return job
	default:
		t.Fatal("no priority job to park")
		return RecoveryJob{}
	}
}

func TestPendingRepairsExposesAParkedTargetedJob(t *testing.T) {
	m := NewManager(nil, 0, nil)
	bucket := time.Now().Add(-5 * time.Minute).UnixMilli()

	m.EnqueueConfirmation("binance", "future", "BTC/USDT", "5m", bucket)
	job := parkDelayed(t, m)

	snap := m.PendingRepairs("binance", "future", 10)
	if snap.Total != 1 || len(snap.Repairs) != 1 {
		t.Fatalf("pending repairs = total %d rows %d, want one parked job", snap.Total, len(snap.Repairs))
	}
	got := snap.Repairs[0]
	if got.ExchangeID != "binance" || got.MarketType != "future" {
		t.Fatalf("scope = %s:%s, want binance:future", got.ExchangeID, got.MarketType)
	}
	if got.Symbol != job.Symbol || got.Timeframe != "5m" || got.Bucket != bucket {
		t.Fatalf("repair = %s/%s/%d, want %s/5m/%d", got.Symbol, got.Timeframe, got.Bucket, job.Symbol, bucket)
	}
	if !got.Confirmation {
		t.Fatal("Confirmation = false, want the confirmation read to be visible")
	}
	if got.State != PendingRepairDelayed {
		t.Fatalf("State = %q, want %q", got.State, PendingRepairDelayed)
	}
	if got.NextAttemptAt.IsZero() || !got.NextAttemptAt.After(time.Now()) {
		t.Fatalf("NextAttemptAt = %v, want the future start instant of the settle delay", got.NextAttemptAt)
	}
}

// A job the worker already popped is in flight, not pending, and a delay that elapsed is no
// longer a pending attempt. Neither may be reported as IN_REPAIR.
func TestPendingRepairsDropsAJobThatIsNoLongerParked(t *testing.T) {
	m := NewManager(nil, 0, nil)
	bucket := time.Now().Add(-5 * time.Minute).UnixMilli()

	m.EnqueueConfirmation("binance", "future", "BTC/USDT", "5m", bucket)
	<-m.queue.ReadPriority()
	if snap := m.PendingRepairs("binance", "future", 10); snap.Total != 0 {
		t.Fatalf("in-flight job reported as pending: total=%d", snap.Total)
	}

	m.EnqueueConfirmation("binance", "future", "ETH/USDT", "5m", bucket)
	parkDelayed(t, m)

	// delayedLoop removes the due job before handing it back to a worker.
	m.delayedMu.Lock()
	m.delayed = nil
	m.delayedMu.Unlock()
	if snap := m.PendingRepairs("binance", "future", 10); snap.Total != 0 {
		t.Fatalf("completed job reported as pending: total=%d", snap.Total)
	}
}

// Only targeted/confirmation jobs are repair cells. A bulk reconnect sweep is not a bucket the
// projection can name, and another exchange is another scope.
func TestPendingRepairsIgnoresBulkJobsAndOtherScopes(t *testing.T) {
	m := NewManager(nil, 0, nil)
	now := time.Now()
	bucket := now.Add(-5 * time.Minute).UnixMilli()

	m.EnqueueBatch("binance", "future", []string{"BTC/USDT"}, now.Add(-time.Minute), now)
	select {
	case job := <-m.queue.Read():
		m.process(context.Background(), 0, job)
	default:
		t.Fatal("bulk job was not enqueued")
	}

	m.EnqueueConfirmation("bingx", "spot", "ETH/USDT", "5m", bucket)
	parkDelayed(t, m)

	if snap := m.PendingRepairs("binance", "future", 10); snap.Total != 0 {
		t.Fatalf("bulk job surfaced as a pending repair: %+v", snap.Repairs)
	}
	bingx := m.PendingRepairs("bingx", "spot", 10)
	if bingx.Total != 1 || bingx.Repairs[0].Symbol != "ETH/USDT" {
		t.Fatalf("bingx snapshot = %+v, want only its own confirmation", bingx)
	}
}

// A failed targeted repair is still owed. The retry scheduler knows the next attempt and must
// surface it instead of leaving the bucket to look UNPROVEN with no scheduled exit.
func TestPendingRepairsExposesATargetedRetry(t *testing.T) {
	m := NewManager(nil, 0, nil)
	bucket := time.Now().Add(-5 * time.Minute).UnixMilli()

	m.scheduleRetry(RecoveryJob{
		ExchangeID:        "binance",
		MarketType:        "future",
		Symbol:            "BTC/USDT",
		TargetedTimeframe: "5m",
		TargetedBucket:    bucket,
	}, "5m", bucket, 1)

	snap := m.PendingRepairs("binance", "future", 10)
	if snap.Total != 1 || len(snap.Repairs) != 1 {
		t.Fatalf("pending repairs = total %d rows %d, want the scheduled retry", snap.Total, len(snap.Repairs))
	}
	got := snap.Repairs[0]
	if got.State != PendingRepairRetrying {
		t.Fatalf("State = %q, want %q", got.State, PendingRepairRetrying)
	}
	if got.Bucket != bucket || got.Timeframe != "5m" {
		t.Fatalf("retry = %s/%d, want 5m/%d", got.Timeframe, got.Bucket, bucket)
	}
	if got.NextAttemptAt.IsZero() || !got.NextAttemptAt.After(time.Now()) {
		t.Fatalf("NextAttemptAt = %v, want the retry instant", got.NextAttemptAt)
	}
}

// The accessor is bounded and worst-first: the payload may be cut, but the rows kept are the
// oldest buckets, and Total still reports the whole backlog.
func TestPendingRepairsKeepsTheOldestBucketsWithinTheLimit(t *testing.T) {
	m := NewManager(nil, 0, nil)
	base := time.Now().Add(-60 * time.Minute).UnixMilli()
	oldest, middle, newest := base, base+300_000, base+600_000

	for _, bucket := range []int64{newest, oldest, middle} {
		m.EnqueueConfirmation("binance", "future", "BTC/USDT", "5m", bucket)
		parkDelayed(t, m)
	}

	snap := m.PendingRepairs("binance", "future", 2)
	if snap.Total != 3 {
		t.Fatalf("Total = %d, want the full backlog of 3", snap.Total)
	}
	if len(snap.Repairs) != 2 {
		t.Fatalf("rows = %d, want the bounded limit of 2", len(snap.Repairs))
	}
	if snap.Repairs[0].Bucket != oldest || snap.Repairs[1].Bucket != middle {
		t.Fatalf("kept buckets = %d,%d, want the oldest two %d,%d",
			snap.Repairs[0].Bucket, snap.Repairs[1].Bucket, oldest, middle)
	}
}
