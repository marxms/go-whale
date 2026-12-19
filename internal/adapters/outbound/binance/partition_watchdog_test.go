package binancesdk

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/adapters/outbound/binancews"
	"github.com/marxms/go-whale/internal/health"
)

// TestPartitionLivenessWatchdogTriggersOnDeadPartition is the in-action proof of
// the O1 fix: a partition whose symbols are collectively stale triggers a
// reconnect even while a sibling partition is fully live — the case the aggregate
// monitor is structurally blind to.
func TestPartitionLivenessWatchdogTriggersOnDeadPartition(t *testing.T) {
	c := &SDKClient{combinedURLConnectEnabled: true, livenessLedgerEnabled: true, ledger: health.New(), reconnectQueue: newReconnectQueue()}
	now := time.Now().UnixMilli()
	for i := 0; i < 6; i++ { // partition 0: dead
		s := fmt.Sprintf("DEAD%d", i)
		c.ledger.Assign(s, 0)
		c.ledger.Stamp(s, now-livenessStaleThresholdMs-10_000)
	}
	for i := 0; i < 6; i++ { // partition 1: live sibling
		s := fmt.Sprintf("LIVE%d", i)
		c.ledger.Assign(s, 1)
		c.ledger.Stamp(s, now)
	}

	c.checkPartitionLiveness()

	req, ok := c.reconnectQueue.take()
	if !ok {
		t.Fatal("dead partition did not trigger a reconnect — O1 would persist")
	}
	if req.partition != 0 {
		t.Fatalf("reconnect request must name the dead partition 0: %+v", req)
	}
}

// TestPartitionLivenessWatchdogIgnoresIlliquidSingleSymbol proves a single
// illiquid aggTrade symbol going quiet does NOT flap the partition (the lesson
// that got the per-symbol STEP2 watchdog discarded): the trigger is the stale
// FRACTION, not any one symbol's silence.
func TestPartitionLivenessWatchdogIgnoresIlliquidSingleSymbol(t *testing.T) {
	c := &SDKClient{combinedURLConnectEnabled: true, livenessLedgerEnabled: true, ledger: health.New(), reconnectQueue: newReconnectQueue()}
	now := time.Now().UnixMilli()
	c.ledger.Assign("ILLIQUID", 0)
	c.ledger.Stamp("ILLIQUID", now-livenessStaleThresholdMs-10_000) // 1 stale
	for i := 0; i < 9; i++ {                                        // 9 fresh => 10% stale < 50%
		s := fmt.Sprintf("LIQUID%d", i)
		c.ledger.Assign(s, 0)
		c.ledger.Stamp(s, now)
	}

	c.checkPartitionLiveness()

	if req, ok := c.reconnectQueue.take(); ok {
		t.Fatalf("a single illiquid stale symbol must NOT trigger a partition reconnect: %+v", req)
	}
}

// TestPartitionLivenessWatchdogHoldsDuringReconnect proves the watchdog does not
// pile on while a reconnect is already in progress.
func TestPartitionLivenessWatchdogHoldsDuringReconnect(t *testing.T) {
	c := &SDKClient{combinedURLConnectEnabled: true, livenessLedgerEnabled: true, ledger: health.New(), reconnectQueue: newReconnectQueue()}
	c.reconnecting.Store(true)
	now := time.Now().UnixMilli()
	for i := 0; i < 6; i++ {
		s := fmt.Sprintf("DEAD%d", i)
		c.ledger.Assign(s, 0)
		c.ledger.Stamp(s, now-livenessStaleThresholdMs-10_000)
	}

	c.checkPartitionLiveness()

	if req, ok := c.reconnectQueue.take(); ok {
		t.Fatalf("watchdog triggered a reconnect while one was already in progress: %+v", req)
	}
}

// A partition whose silent symbols are all venue-session (quiet) must not be declared dead;
// a dead crypto partition still reconnects.
func TestPartitionLivenessWatchdogIgnoresQuietTradFiSymbols(t *testing.T) {
	c := &SDKClient{combinedURLConnectEnabled: true, livenessLedgerEnabled: true, ledger: health.New(), reconnectQueue: newReconnectQueue()}
	now := time.Now().UnixMilli()
	for i := 0; i < 3; i++ {
		s := fmt.Sprintf("LIVE%d", i)
		c.ledger.Assign(s, 0)
		c.ledger.Stamp(s, now)
	}
	for i := 0; i < 10; i++ {
		s := fmt.Sprintf("AAPL%d/USDT", i)
		c.ledger.Assign(s, 0)
		c.MarkQuietSymbol(s)
	}

	c.checkPartitionLiveness()
	if req, ok := c.reconnectQueue.take(); ok {
		t.Fatalf("quiet TradFi symbols must not trigger a partition reconnect: %+v", req)
	}
	if c.ledgerDeadPartition.Load() {
		t.Fatal("quiet TradFi symbols must not mark the connection dead")
	}

	for i := 0; i < 6; i++ { // a dead crypto partition still reconnects
		s := fmt.Sprintf("DEAD%d", i)
		c.ledger.Assign(s, 1)
		c.ledger.Stamp(s, now-livenessStaleThresholdMs-10_000)
	}
	c.checkPartitionLiveness()
	req, ok := c.reconnectQueue.take()
	if !ok || req.partition != 1 {
		t.Fatalf("dead crypto partition must still reconnect: req=%+v ok=%v", req, ok)
	}
}

// A dynamic subscribe deferred while partition 0 is not live must still enter that
// partition's ledger membership, so the next partition-scoped redial establishes it
// instead of leaving a symbol in c.symbols with no producer until a fleet rebuild.
func TestDeferredDynamicSubscribeStaysInPartition0Membership(t *testing.T) {
	c := &SDKClient{
		combinedURLConnectEnabled: true,
		livenessLedgerEnabled:     true,
		ledger:                    health.New(),
		reconnectQueue:            newReconnectQueue(),
		symbols:                   make(map[string]bool),
		edgeBreaker:               binancews.NewEdgeBreaker(),
		pacer:                     newSubscribePacer(0),
	}
	c.connected.Store(true)
	c.wsConn = c.newFuturesWS(0)
	now := time.Now().UnixMilli()
	for i := 0; i < 6; i++ { // partition 0 stale => partitionLikelyLive(0) is false
		s := fmt.Sprintf("DEAD%d", i)
		c.ledger.Assign(s, 0)
		c.ledger.Stamp(s, now-livenessStaleThresholdMs-10_000)
	}

	if err := c.Subscribe(context.Background(), "SOL/USDT"); err != nil {
		t.Fatalf("deferred subscribe returned %v, want nil", err)
	}
	for _, member := range c.ledger.SymbolsForPartition(0) {
		if member == "SOL/USDT" {
			return
		}
	}
	t.Fatalf("deferred symbol missing from partition 0 membership: %v", c.ledger.SymbolsForPartition(0))
}

// Quiet (venue-session) symbols are skipped by resubscribe verification: a closed equity
// session cannot deliver, so counting it unverified would revalidate it onto partition 0.
func TestResubscribeVerificationSkipsQuietSymbols(t *testing.T) {
	// Revalidation calls Subscribe; a closed client exits without dialing the network.
	closedCtx, cancelClosed := context.WithCancel(context.Background())
	cancelClosed()
	var unverified float64
	c := &SDKClient{
		ctx:                   closedCtx,
		livenessLedgerEnabled: true,
		verifyWindow:          5 * time.Millisecond,
		ledger:                health.New(),
		metrics: Metrics{
			ResubscribeUnverifiedTotal: func(_, _ string, n float64) { unverified += n },
		},
	}
	now := time.Now().UnixMilli()
	c.ledger.Assign("BTC/USDT", 1)
	c.ledger.Stamp("BTC/USDT", now+1)
	c.ledger.Assign("AAPL/USDT", 0)
	c.MarkQuietSymbol("aapl/usdt:usdt")

	if got := c.nonQuietSymbols([]string{"AAPL/USDT", "BTC/USDT"}); len(got) != 1 || got[0] != "BTC/USDT" {
		t.Fatalf("nonQuietSymbols = %v, want [BTC/USDT]", got)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.scheduleResubscribeVerification(ctx, []string{"AAPL/USDT", "BTC/USDT"}, now)
	c.connWg.Wait()
	if unverified != 0 {
		t.Fatalf("resubscribe_unverified = %v, want 0 (quiet symbol excluded)", unverified)
	}
}
