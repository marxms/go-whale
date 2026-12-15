package binancesdk

import (
	"context"
	"testing"
)

func TestMembershipSnapshotCountsLivePartitionsAndMuted(t *testing.T) {
	liveCtx, liveCancel := context.WithCancel(context.Background())
	defer liveCancel()
	closedCtx, closedCancel := context.WithCancel(context.Background())
	closedCancel()

	live := &klinePartition{
		ctx: liveCtx, symbols: 2, members: []string{"BTC/USDT", "ETH/USDT"},
	}
	closed := &klinePartition{
		ctx: closedCtx, symbols: 1, members: []string{"SOL/USDT"},
	}
	feed := &KlineFeed{parts: []*klinePartition{live, closed}}
	muted := map[string]struct{}{"XRP/USDT": {}, "ADA/USDT": {}}
	feed.muted.Store(&muted)

	snap := feed.MembershipSnapshot()
	if snap.Slots != 3 {
		t.Fatalf("slots = %d, want sum of partition rows 3", snap.Slots)
	}
	if snap.LiveProducers["BTC/USDT"] != 1 || snap.LiveProducers["ETH/USDT"] != 1 {
		t.Fatalf("live producers = %v, want BTC and ETH", snap.LiveProducers)
	}
	if _, present := snap.LiveProducers["SOL/USDT"]; present {
		t.Fatalf("closed partition member counted as a live producer: %v", snap.LiveProducers)
	}
	if len(snap.Muted) != 2 || snap.Muted[0] != "ADA/USDT" || snap.Muted[1] != "XRP/USDT" {
		t.Fatalf("muted = %v, want sorted ADA/XRP", snap.Muted)
	}
}
