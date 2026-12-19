package questdb

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

func TestFenceRetryDelayScheduleAndCap(t *testing.T) {
	base := 10 * time.Second
	maxDelay := 120 * time.Second
	centers := []time.Duration{0, 10 * time.Second, 20 * time.Second, 40 * time.Second, 60 * time.Second, 120 * time.Second, 120 * time.Second}
	for streak := 1; streak <= 6; streak++ {
		center := centers[streak]
		span := center / 4
		for _, seed := range []int64{-97, -1, 0, 31, 999} {
			delay := fenceRetryDelay(streak, base, maxDelay, seed)
			if delay <= 0 || delay > maxDelay {
				t.Fatalf("streak %d seed %d delay %v outside (0,%v]", streak, seed, delay, maxDelay)
			}
			if delay < center-span || delay > center+span {
				t.Fatalf("streak %d seed %d delay %v outside jitter band [%v,%v]", streak, seed, delay, center-span, center+span)
			}
		}
	}
	if got := fenceRetryDelay(0, base, maxDelay, 0); got != 0 {
		t.Fatalf("streak 0 delay = %v, want 0 (first attempt never delayed)", got)
	}
	if got := fenceRetryDelay(2, 200*time.Millisecond, 100*time.Millisecond, 0); got > 100*time.Millisecond {
		t.Fatalf("delay below-cap input = %v, want <= 100ms cap", got)
	}
}

func TestPipelineCooldownRetriesOnTimerAndResetsAfterSuccess(t *testing.T) {
	store := &resumeFenceStore{}
	store.remainingFailures.Store(1)
	p := NewPipeline(store, 16, 10*time.Millisecond)
	p.fenceRetryBase = 200 * time.Millisecond
	p.fenceRetryCap = 400 * time.Millisecond
	p.fenceJitterSeed = 49 // streak 1: 150ms + (49+1)%100 ms = 200ms delay
	var mu sync.Mutex
	attempts := map[string]float64{}
	p.SetMetrics(Metrics{ColdDayAttemptTotal: func(phase, result string) {
		mu.Lock()
		attempts[phase+"/"+result]++
		mu.Unlock()
	}})
	p.Start()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		p.Stop(ctx)
	})
	ts := time.Now().UTC().Truncate(24 * time.Hour).UnixMilli()
	if ok, _ := p.Enqueue("binance", "future", "BTC/USDT", "5m", candle.Candle{Timestamp: ts, Close: 1}); !ok {
		t.Fatal("Enqueue refused")
	}
	deadline := time.Now().Add(2 * time.Second)
	for store.applyCalls.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	firstAttemptAt := time.Now()
	for (store.applyCalls.Load() < 2 || p.Stats().Blocked) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if store.applyCalls.Load() != 2 {
		t.Fatalf("apply calls = %d, want 2 (timer retry after cooldown, not 10ms ticker)", store.applyCalls.Load())
	}
	if waited := time.Since(firstAttemptAt); waited < 80*time.Millisecond {
		t.Fatalf("retry happened after %v, want a real cooldown (>=80ms) rather than the 10ms ticker", waited)
	}
	stats := p.Stats()
	if stats.Blocked || stats.PendingDays != 0 {
		t.Fatalf("stats after recovery = %+v, want unblocked with no pending day", stats)
	}
	mu.Lock()
	fenced := attempts["APPLY/fence"]
	succeeded := attempts["COMPLETE/success"]
	mu.Unlock()
	if fenced != 1 || succeeded != 1 {
		t.Fatalf("attempts fence=%v success=%v, want 1/1", fenced, succeeded)
	}
	if streak, retryAt := p.fenceSnapshot(); streak != 0 || !retryAt.IsZero() {
		t.Fatalf("fence backoff after success = streak %d retryAt %v, want reset", streak, retryAt)
	}

	// A new fence after the reset starts again at streak 1.
	store.remainingFailures.Store(1)
	nextDay := ts + (24 * time.Hour).Milliseconds()
	if ok, _ := p.Enqueue("binance", "future", "BTC/USDT", "5m", candle.Candle{Timestamp: nextDay, Close: 1}); !ok {
		t.Fatal("second Enqueue refused")
	}
	deadline = time.Now().Add(4 * time.Second)
	for store.applyCalls.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if store.applyCalls.Load() != 3 {
		t.Fatalf("apply calls = %d, want 3 (second DAY's first attempt)", store.applyCalls.Load())
	}
	for time.Now().Before(deadline) {
		if streak, retryAt := p.fenceSnapshot(); streak == 1 && !retryAt.IsZero() {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if streak, retryAt := p.fenceSnapshot(); streak != 1 || retryAt.IsZero() {
		t.Fatalf("fence after reset = streak %d retryAt %v, want 1 armed", streak, retryAt)
	}
	for time.Now().Before(deadline) {
		streak, _ := p.fenceSnapshot()
		if store.applyCalls.Load() >= 4 && !p.Stats().Blocked && streak == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if streak, _ := p.fenceSnapshot(); streak != 0 {
		t.Fatalf("fence streak after second success = %d, want 0", streak)
	}
}

type resumeFenceStore struct {
	countingColdStore
	applyCalls        atomic.Int64
	remainingFailures atomic.Int64
}

func (s *resumeFenceStore) CaptureApplyTarget(context.Context) (int64, error) { return 1, nil }

func (s *resumeFenceStore) WaitApplied(context.Context, int64) error {
	s.applyCalls.Add(1)
	if s.remainingFailures.Add(-1) >= 0 {
		return context.DeadlineExceeded
	}
	return nil
}

func TestPipelineCooldownSkipsApplyAndKeepsBlocked(t *testing.T) {
	store := &cooldownFenceStore{}
	var mu sync.Mutex
	attempts := map[string]float64{}
	p := NewPipeline(store, 16, 10*time.Millisecond)
	p.SetMetrics(Metrics{ColdDayAttemptTotal: func(phase, result string) {
		mu.Lock()
		attempts[phase+"/"+result]++
		mu.Unlock()
	}})
	p.Start()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		p.Stop(ctx)
	})

	ts := time.Now().UTC().Truncate(24 * time.Hour).UnixMilli()
	if ok, _ := p.Enqueue("binance", "future", "BTC/USDT", "5m", candle.Candle{Timestamp: ts, Close: 1}); !ok {
		t.Fatal("Enqueue refused")
	}
	deadline := time.Now().Add(2 * time.Second)
	for store.applyCalls.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if store.applyCalls.Load() != 1 {
		t.Fatalf("apply calls = %d, want 1", store.applyCalls.Load())
	}
	time.Sleep(120 * time.Millisecond) // several 10ms ticks, far below the >=7.5s cooldown
	if got := store.applyCalls.Load(); got != 1 {
		t.Fatalf("apply calls during cooldown = %d, want 1 (flush loop must skip while blocked)", got)
	}
	stats := p.Stats()
	if !stats.Blocked || stats.BlockedPhase != "APPLY" || stats.PendingDays != 1 {
		t.Fatalf("stats during cooldown = %+v, want blocked APPLY and pending_days=1", stats)
	}
	mu.Lock()
	fenced := attempts["APPLY/fence"]
	mu.Unlock()
	if fenced != 1 {
		t.Fatalf("attempt metric APPLY/fence = %v, want 1", fenced)
	}
	if streak, retryAt := p.fenceSnapshot(); streak != 1 || retryAt.IsZero() {
		t.Fatalf("fence backoff = streak %d retryAt %v, want 1 armed", streak, retryAt)
	}

	p2 := NewPipeline(&countingColdStore{}, 16, time.Second)
	p2.fenceStreak = 3
	p2.fenceRetryAt = time.Now().Add(time.Minute)
	p2.resetFenceBackoff()
	if p2.fenceStreak != 0 || !p2.fenceRetryAt.IsZero() {
		t.Fatalf("resetFenceBackoff left streak=%d retryAt=%v", p2.fenceStreak, p2.fenceRetryAt)
	}
}

type cooldownFenceStore struct {
	countingColdStore
	applyCalls atomic.Int64
}

func (s *cooldownFenceStore) CaptureApplyTarget(context.Context) (int64, error) { return 1, nil }

func (s *cooldownFenceStore) WaitApplied(context.Context, int64) error {
	s.applyCalls.Add(1)
	return context.DeadlineExceeded
}
