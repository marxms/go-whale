package recovery

import (
	"sort"
	"strconv"
	"time"
)

// Pending repair states a projection can distinguish. Both are IN_REPAIR on the wire; the state
// only says where the repair currently waits.
const (
	PendingRepairDelayed  = "delayed"  // parked in the manager's settle delay
	PendingRepairRetrying = "retrying" // waiting in the retry scheduler for its next attempt
)

const (
	pendingRepairDefaultLimit = 512
	// PendingRepairSnapshotMax bounds the rows one call can copy. The projection still caps its
	// own payload below this; the snapshot ceiling exists so an overloaded queue cannot turn one
	// HTTP read into an unbounded allocation.
	PendingRepairSnapshotMax = 4096
)

// PendingRepair is one targeted/confirmation repair the manager still owes for a scope. A bulk
// reconnect sweep is deliberately absent: it names no bucket, so it cannot be a projection cell.
type PendingRepair struct {
	ExchangeID    string
	MarketType    string
	Symbol        string
	Timeframe     string
	Bucket        int64
	Confirmation  bool
	State         string
	NextAttemptAt time.Time
	// Attempts and the last-failure fields come from the scheduler entry when the repair is
	// retrying. A delayed first attempt has no failed attempt yet, so they stay zero.
	Attempts         int
	LastAttemptAt    time.Time
	LastFailureCause string
}

// PendingRepairSnapshot is one bounded read of the repairs still owed. Total counts every
// distinct repair in scope even when Repairs was truncated, so counts do not inherit the limit.
type PendingRepairSnapshot struct {
	Repairs []PendingRepair
	Total   int
}

// PendingRepairs returns the targeted/confirmation repairs still parked for exchangeID and
// marketType, oldest bucket first, capped at limit.
//
// It is a read-only snapshot: the delayed jobs are copied under delayedMu and the retry queue
// under its own lock. Neither read touches the job channels, so it can never consume work or
// block the ingest path. A job a worker has already popped is in flight and is not reported.
func (m *Manager) PendingRepairs(exchangeID, marketType string, limit int) PendingRepairSnapshot {
	if limit <= 0 {
		limit = pendingRepairDefaultLimit
	}
	if limit > PendingRepairSnapshotMax {
		limit = PendingRepairSnapshotMax
	}

	seen := make(map[string]PendingRepair)
	add := func(repair PendingRepair) {
		if repair.Bucket <= 0 || repair.Timeframe == "" {
			return
		}
		key := pendingRepairKey(repair)
		existing, exists := seen[key]
		if !exists {
			seen[key] = repair
			return
		}
		// The same bucket can be parked in both lanes across a transition. Keep the soonest
		// attempt; never count it twice.
		if existing.NextAttemptAt.IsZero() ||
			(!repair.NextAttemptAt.IsZero() && repair.NextAttemptAt.Before(existing.NextAttemptAt)) {
			seen[key] = repair
		}
	}

	m.delayedMu.Lock()
	for _, delayed := range m.delayed {
		job := delayed.job
		if job.ExchangeID != exchangeID || job.MarketType != marketType {
			continue
		}
		if !targetedRepair(job) {
			continue
		}
		add(PendingRepair{
			ExchangeID:       job.ExchangeID,
			MarketType:       job.MarketType,
			Symbol:           job.Symbol,
			Timeframe:        job.TargetedTimeframe,
			Bucket:           job.TargetedBucket,
			Confirmation:     job.Confirmation,
			State:            PendingRepairDelayed,
			NextAttemptAt:    delayed.at,
			Attempts:         job.RetryAttempt,
			LastAttemptAt:    job.LastAttemptAt,
			LastFailureCause: job.LastFailureCause,
		})
	}
	m.delayedMu.Unlock()

	// The retry scheduler is the only other place a targeted repair can wait. It is queried
	// through an optional read interface so an implementation that cannot expose its queue
	// simply reports nothing instead of inventing an attempt time.
	if lister, ok := m.retry.(interface{ PendingTargetedRetries() []BackfillRetryJob }); ok {
		for _, retry := range lister.PendingTargetedRetries() {
			if retry.ExchangeID != exchangeID || retry.MarketType != marketType {
				continue
			}
			add(PendingRepair{
				ExchangeID: retry.ExchangeID,
				MarketType: retry.MarketType,
				Symbol:     retry.Symbol,
				Timeframe:  retry.TargetedTimeframe,
				Bucket:     retry.TargetedBucket,
				// Confirmations are never retried (a retry would be a third read), so a
				// scheduled retry can only be the first repair.
				Confirmation:     false,
				State:            PendingRepairRetrying,
				NextAttemptAt:    retry.NextRetryAt,
				Attempts:         retry.Attempt,
				LastAttemptAt:    retry.LastAttemptAt,
				LastFailureCause: retry.LastFailureCause,
			})
		}
	}

	repairs := make([]PendingRepair, 0, len(seen))
	for _, repair := range seen {
		repairs = append(repairs, repair)
	}
	sort.Slice(repairs, func(i, j int) bool {
		if repairs[i].Bucket != repairs[j].Bucket {
			return repairs[i].Bucket < repairs[j].Bucket
		}
		if repairs[i].Symbol != repairs[j].Symbol {
			return repairs[i].Symbol < repairs[j].Symbol
		}
		return repairs[i].Timeframe < repairs[j].Timeframe
	})

	total := len(repairs)
	if len(repairs) > limit {
		repairs = repairs[:limit]
	}
	return PendingRepairSnapshot{Repairs: repairs, Total: total}
}

// targetedRepair reports whether a job names one bucket. The two fields are explicit intent;
// inferring it from timestamps is what once starved every retry of a targeted repair.
func targetedRepair(job RecoveryJob) bool {
	return job.TargetedBucket > 0 && job.TargetedTimeframe != ""
}

func pendingRepairKey(repair PendingRepair) string {
	return repair.ExchangeID + "|" + repair.MarketType + "|" + repair.Symbol + "|" +
		repair.Timeframe + "|" + strconv.FormatInt(repair.Bucket, 10)
}
