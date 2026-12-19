package binancesdk

import (
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/ingestion/streaming"
)

// TestPartitionReconnectDelayUsesStabilityFloor pins the schedule: a socket that lived past
// the floor resets the streak and dials after a short, floorless jitter; a short-lived one
// pays a full-jitter delay bounded below by the 5 s floor and above by the 60 s ceiling.
// Without the floor, the 2026-11-21 storm (7 dials in 17 s) is reproduced by every flapping
// endpoint; without the ceiling, a flapping partition would wait indefinitely.
func TestPartitionReconnectDelayUsesStabilityFloor(t *testing.T) {
	// A stable socket has NO floor: the delay is jitter only, inside [0, reconnectStableJitter).
	stableSeen := map[time.Duration]struct{}{}
	for i := 0; i < 100; i++ {
		got := partitionReconnectDelay(2*time.Minute, 3)
		if got < 0 || got > reconnectStableJitter {
			t.Fatalf("stable connection delay = %v, want [0, %v]", got, reconnectStableJitter)
		}
		stableSeen[got] = struct{}{}
	}
	if len(stableSeen) < 2 {
		t.Fatal("stable reconnects are not jittered: the fleet would dial in lockstep")
	}

	// A short-lived socket never dials before the floor, independent of the streak.
	for streak := 1; streak <= 12; streak++ {
		for i := 0; i < 20; i++ {
			got := partitionReconnectDelay(2*time.Second, streak)
			if got < reconnectShortFloor {
				t.Fatalf("short-lived reconnect (streak %d) delay = %v, want at least %v",
					streak, got, reconnectShortFloor)
			}
			if got > reconnectShortCeil {
				t.Fatalf("short-lived reconnect (streak %d) delay = %v, want at most %v",
					streak, got, reconnectShortCeil)
			}
		}
	}

	// The unarmed streak is still a short socket: it must not bypass the floor.
	if got := partitionReconnectDelay(2*time.Second, 0); got < reconnectShortFloor {
		t.Fatalf("unarmed short-lived reconnect delay = %v, want at least %v", got, reconnectShortFloor)
	}
}

// TestShortSocketReconnectRespectsJitterFloor is the named requirement: a socket that lived
// less than the stability floor must never be redialed sooner than 5 s, and never later than
// the 60 s cap.
func TestShortSocketReconnectRespectsJitterFloor(t *testing.T) {
	for streak := 1; streak <= 20; streak++ {
		for i := 0; i < 50; i++ {
			got := partitionReconnectDelay(3*time.Second, streak)
			if got < reconnectShortFloor {
				t.Fatalf("streak %d delay = %v, below the %v floor", streak, got, reconnectShortFloor)
			}
			if got > reconnectShortCeil {
				t.Fatalf("streak %d delay = %v, above the %v ceiling", streak, got, reconnectShortCeil)
			}
		}
	}
}

// TestNotePartitionReconnectTracksShortLivedSockets is the effect test: the streak advances
// while sockets die young and resets when one lives past the floor.
func TestNotePartitionReconnectTracksShortLivedSockets(t *testing.T) {
	c := NewSDKClient(streaming.ClientConfig{TradeBufferSize: 10, MarketType: "swap"})
	t.Cleanup(func() { _ = c.Close() })

	c.markPartitionUp(0)
	delay, streak := c.notePartitionReconnect(0, time.Now())
	if streak != 1 {
		t.Fatalf("first short reconnect streak = %d, want 1", streak)
	}
	if delay < reconnectShortFloor || delay > reconnectShortCeil {
		t.Fatalf("first short reconnect delay = %v, want within [%v, %v]",
			delay, reconnectShortFloor, reconnectShortCeil)
	}
	c.markPartitionUp(0)
	delay, streak = c.notePartitionReconnect(0, time.Now())
	if streak != 2 {
		t.Fatalf("second short reconnect streak = %d, want 2", streak)
	}
	if delay < reconnectShortFloor || delay > reconnectShortCeil {
		t.Fatalf("second short reconnect delay = %v, want within [%v, %v]",
			delay, reconnectShortFloor, reconnectShortCeil)
	}

	// A socket that lived past the floor resets the streak: the next reconnect is jitter only.
	c.partitionStabilityMu.Lock()
	c.partitionUpSince[0] = time.Now().Add(-2 * reconnectStabilityFloor)
	c.partitionStabilityMu.Unlock()
	delay, streak = c.notePartitionReconnect(0, time.Now())
	if delay < 0 || delay > reconnectStableJitter {
		t.Fatalf("stable reconnect delay = %v, want [0, %v]", delay, reconnectStableJitter)
	}
	if streak != 0 {
		t.Fatalf("stable reconnect streak = %d, want 0", streak)
	}
}

// TestPartitionReconnectPathUsesTheStabilityDelay keeps the helpers wired to the real path.
// A helper that no reconnect calls is a green test over the same storm.
func TestPartitionReconnectPathUsesTheStabilityDelay(t *testing.T) {
	source, err := os.ReadFile("adapter.go")
	if err != nil {
		t.Fatalf("reading adapter.go: %v", err)
	}
	text := string(source)
	for _, want := range []string{
		"notePartitionReconnect(req.partition, req.at)",
		"time.AfterFunc(delay",
		"markPartitionUp(pid)",
		"markPartitionUp(i)",
		"c.disconnectTime.Store(req.at)",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("the reconnect path lost a required piece: %s missing", want)
		}
	}
}

// A request older than the live socket is stale: the partition was already restored after the
// failure it names. Acting on it tears down a healthy connection — the failure mode this guard prevents.
func TestPartitionAlreadyRestoredDetectsStaleRequests(t *testing.T) {
	c := NewSDKClient(streaming.ClientConfig{TradeBufferSize: 10, MarketType: "swap"})
	t.Cleanup(func() { _ = c.Close() })
	up := time.Now()
	c.partitionStabilityMu.Lock()
	c.partitionUpSince[0] = up
	c.partitionStabilityMu.Unlock()
	if !c.partitionAlreadyRestored(0, up.Add(-time.Second)) {
		t.Fatal("a request observed before the live socket was not stale")
	}
	if c.partitionAlreadyRestored(0, up.Add(time.Second)) {
		t.Fatal("a request observed after the live socket was treated as stale")
	}
	if c.partitionAlreadyRestored(1, up) {
		t.Fatal("a partition with no recorded socket was treated as restored")
	}
}

// Jitter must actually vary: the previous assertions only pinned a RANGE, which a constant
// delay also satisfies. Pin both ends of the deterministic core.
func TestPartitionReconnectDelayJitterIsPinnedAtBothEnds(t *testing.T) {
	if got := partitionReconnectDelayJitter(0, 1, 0); got != reconnectShortFloor {
		t.Fatalf("short streak jitter=0 = %v, want %v", got, reconnectShortFloor)
	}
	if got := partitionReconnectDelayJitter(0, 2, 0); got != reconnectShortFloor {
		t.Fatalf("streak 2 jitter=0 = %v, want %v", got, reconnectShortFloor)
	}
	if got := partitionReconnectDelayJitter(0, 2, 1); got != 2*reconnectShortFloor {
		t.Fatalf("streak 2 jitter=1 = %v, want %v: the delay is not jittered",
			got, 2*reconnectShortFloor)
	}
	if got := partitionReconnectDelayJitter(2*time.Minute, 0, 0); got != 0 {
		t.Fatalf("stable jitter=0 = %v, want 0", got)
	}
	if got := partitionReconnectDelayJitter(2*time.Minute, 0, 1); got != reconnectStableJitter {
		t.Fatalf("stable jitter=1 = %v, want %v", got, reconnectStableJitter)
	}
}

// A coalesced fleet request (-1) names failures observed BEFORE the fleet was rebuilt. Once the
// fleet is up, replaying it tears down the fresh connection — the exact opposite of the heal it
// claims. Conversely, a request observed after the recovery must still run, even when another
// caller left the in-flight flag set (the old early return dropped it silently).
func TestFleetReconnectRequestStalenessUsesTheFleetRecoveryInstant(t *testing.T) {
	c := NewSDKClient(streaming.ClientConfig{TradeBufferSize: 10, MarketType: "swap"})
	t.Cleanup(func() { _ = c.Close() })

	var attempts atomic.Int32
	c.SetMetrics(Metrics{ReconnectAttemptsTotal: func(_, _, _ string) { attempts.Add(1) }})

	recovered := time.Now()
	c.partitionStabilityMu.Lock()
	c.fleetUpSince = recovered
	c.partitionStabilityMu.Unlock()

	c.reconnectAndResubscribe(reconnectRequest{
		partition: -1,
		reason:    "coalesced: p0+p1",
		at:        recovered.Add(-time.Second),
	})
	if got := attempts.Load(); got != 0 {
		t.Fatalf("a stale fleet request ran %d rebuild(s), want 0", got)
	}

	// Fresh request: observed AFTER the fleet came up. The stale guard must not touch it.
	c.reconnecting.Store(true)
	c.reconnectAndResubscribe(reconnectRequest{
		partition: -1,
		reason:    "fresh",
		at:        recovered.Add(time.Second),
	})
	if got := attempts.Load(); got != 1 {
		t.Fatalf("a fresh fleet request ran %d rebuild(s), want 1: it was dropped", got)
	}
}
