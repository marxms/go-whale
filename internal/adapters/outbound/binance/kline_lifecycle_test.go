package binancesdk

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/marxms/go-whale/internal/candle"
)

// A partition's transport faults are healed by redialing THAT partition. They must never request
// a fleet restart, which would close the healthy sisters and mark their symbols for a fault that
// was not theirs. Only a terminal attach failure or a closed lifecycle may.
func TestPartitionFaultsDoNotRequestAFleetRestart(t *testing.T) {
	feed := NewKlineFeed(context.Background(), "binance", "future", "5m", func(string, candle.Candle) {})
	defer feed.Stop()
	partition := fabricatedPartition(0, time.Second, "AAA/USDT")
	feed.parts = []*klinePartition{partition}

	for faults := 1; faults <= 10; faults++ {
		partition.faults.Add(1)
		if feed.NeedsRestart() {
			t.Fatalf("%d consecutive partition faults requested a fleet restart", faults)
		}
	}
}

func TestFrameResetsFaults(t *testing.T) {
	feed := NewKlineFeed(context.Background(), "binance", "future", "5m", func(string, candle.Candle) {})
	defer feed.Stop()
	partition := fabricatedPartition(0, time.Second, "AAA/USDT")
	feed.parts = []*klinePartition{partition}

	partition.faults.Store(2)
	feed.noteFrame(partition)
	if got := partition.faults.Load(); got != 0 {
		t.Fatalf("faults after a frame = %d, want 0", got)
	}
	if feed.NeedsRestart() {
		t.Fatal("a delivered frame must clear the restart verdict")
	}
}

// The defect this kills: with one feed-global counter, a healthy sister's frame every few
// milliseconds reset the dead partition's count, so a partition retrying forever never escalated.
func TestASisterFrameDoesNotClearAPartitionFaults(t *testing.T) {
	feed := NewKlineFeed(context.Background(), "binance", "future", "5m", func(string, candle.Candle) {})
	defer feed.Stop()
	dead := fabricatedPartition(0, time.Second, "DEAD/USDT")
	sister := fabricatedPartition(1, time.Second, "LIVE/USDT")
	feed.parts = []*klinePartition{dead, sister}

	dead.faults.Store(3)
	feed.noteFrame(sister)

	if got := dead.faults.Load(); got != 3 {
		t.Fatalf("dead partition faults = %d after a sister frame, want 3", got)
	}
	if feed.NeedsRestart() {
		t.Fatal("a sister's frame must not turn the dead partition's fault into a fleet restart")
	}
}

func TestQuietSocketDoesNotReconnect(t *testing.T) {
	var connections atomic.Int64
	server, _ := newMarketWSServer(t, func(_ *websocket.Conn, _ *http.Request, _ int) {
		connections.Add(1)
		<-time.After(300 * time.Millisecond)
	})

	feed := NewKlineFeed(context.Background(), "binance", "future", "5m", func(string, candle.Candle) {})
	feed.wsBasePath = wsServerURL(server)
	if err := feed.Start([]string{"BTC/USDT"}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer feed.Stop()

	time.Sleep(150 * time.Millisecond)
	if feed.NeedsRestart() {
		t.Fatal("a quiet but connected socket must not request a restart")
	}
	if got := connections.Load(); got != 1 {
		t.Fatalf("connections = %d, want 1 (no self-reconnect)", got)
	}
}

func TestZeroFramesIsConfigFailure(t *testing.T) {
	feed := NewKlineFeed(context.Background(), "binance", "future", "5m", func(string, candle.Candle) {})
	defer feed.Stop()

	now := time.Now()
	feed.startedAt.Store(now.Add(-time.Second).UnixMilli())
	if feed.ConfigFault(now) {
		t.Fatal("inside the first-frame deadline a quiet feed is not a config failure")
	}
	feed.startedAt.Store(now.Add(-(klineFirstFrameDeadline + time.Second)).UnixMilli())
	if !feed.ConfigFault(now) {
		t.Fatal("past the first-frame deadline with zero frames must be a config failure")
	}
	feed.noteFrame(&klinePartition{})
	if feed.ConfigFault(now) {
		t.Fatal("a delivered frame clears the config fault")
	}
}

func TestTransportErrorIncrementsFaults(t *testing.T) {
	server, _ := newMarketWSServer(t, func(conn *websocket.Conn, _ *http.Request, _ int) {
		_ = conn.Close()
	})
	feed := NewKlineFeed(context.Background(), "binance", "future", "5m", func(string, candle.Candle) {})
	feed.wsBasePath = wsServerURL(server)
	if err := feed.Start([]string{"BTC/USDT"}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer feed.Stop()

	if !waitFor(t, 2*time.Second, func() bool {
		feed.mu.Lock()
		defer feed.mu.Unlock()
		for _, partition := range feed.parts {
			if partition.faults.Load() >= 1 {
				return true
			}
		}
		return false
	}) {
		t.Fatal("a real transport error did not increment the partition's consecutive-fault counter")
	}
}
