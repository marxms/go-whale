package app

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestKlineBackoffIsBoundedAndNotFixed30s is the named SPC-11 proof: the redial interval grows
// from 1s and stops at 30s with full jitter. There is no attempt ceiling any more: attempts keep
// producing a bounded delay for the life of the process instead of a terminal state.
func TestKlineBackoffIsBoundedAndNotFixed30s(t *testing.T) {
	app := &App{}
	policy := app.klineBackoffPolicy()
	if policy.Base != time.Second || policy.Max != klineReconnectCap {
		t.Fatalf("policy = %+v, want base 1s and cap %v", policy, klineReconnectCap)
	}
	if policy.StableAfter != 30*time.Second {
		t.Fatalf("policy stable window = %v, want 30s of sustained delivery before an episode clears", policy.StableAfter)
	}

	previous := time.Duration(0)
	for attempt := range 12 {
		delay := policy.Delay(attempt, 1)
		if delay < previous {
			t.Fatalf("attempt %d delay %v shrank from %v", attempt, delay, previous)
		}
		if delay > klineReconnectCap {
			t.Fatalf("attempt %d delay %v exceeds the cap", attempt, delay)
		}
		previous = delay
	}
	if previous != klineReconnectCap {
		t.Fatalf("delays stop at %v, want the declared cap %v", previous, klineReconnectCap)
	}
	if policy.Delay(0, 1) >= klineReconnectCap {
		t.Fatalf("first delay = %v: a fixed cap is the 30s loop the bound removes", policy.Delay(0, 1))
	}
}

// The delay is only real if it is HONORED: a per-partition deadline in the future suppresses the
// redial even though every tick otherwise finds the same faulted partition.
func TestKlinePartitionBackoffIsHonoredBeforeTheNextDial(t *testing.T) {
	feed := newEpisodeFeed(
		&episodePartition{id: 7, members: []string{"BTC/USDT"}, frames: 1, lastFrameAge: 90 * time.Second, faulted: true},
		&episodePartition{id: 8, members: []string{"ETH/USDT"}, frames: 9, lastFrameAge: time.Second},
	)
	feed.restartErr[7] = errors.New("dial refused")

	app := &App{
		streamCtx:    context.Background(),
		klineFeed:    feed,
		klineSymbols: []string{"BTC/USDT", "ETH/USDT"},
	}
	app.restartKlineFeedIfSilent(context.Background(), "binance", "future")
	if got := feed.restartsFor(7); got != 1 {
		t.Fatalf("first tick redials = %d, want 1", got)
	}
	episode := app.klinePartitionEpisodes[7]
	if episode == nil || episode.nextAttempt.IsZero() {
		t.Fatalf("episode = %+v, want a scheduled next attempt after the failure", episode)
	}

	episode.nextAttempt = time.Now().Add(time.Hour)
	app.restartKlineFeedIfSilent(context.Background(), "binance", "future")
	if got := feed.restartsFor(7); got != 1 {
		t.Fatalf("a tick inside the partition's backoff redialed again (%d attempts): the deadline is not honored", got)
	}

	episode.nextAttempt = time.Now().Add(-time.Second)
	app.restartKlineFeedIfSilent(context.Background(), "binance", "future")
	if got := feed.restartsFor(7); got != 2 {
		t.Fatalf("a tick after the deadline did not redial (%d attempts)", got)
	}
}
