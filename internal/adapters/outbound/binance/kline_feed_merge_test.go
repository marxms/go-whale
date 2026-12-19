package binancesdk

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/marxms/go-whale/internal/candle"
)

func holdMarketConnections(conn *websocket.Conn, _ *http.Request, _ int) {
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
	}
}

// newMergeTestServer serves market WSS connections; a dial asking for both BTCUSDT and
// ETHUSDT is the merge replacement and runs mergeDial, while every other dial is held open.
func newMergeTestServer(
	t *testing.T,
	mergeDial func(http.ResponseWriter, *http.Request, websocket.Upgrader),
) (*httptest.Server, *atomic.Int64, *atomic.Int64) {
	t.Helper()
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	var totalDials, mergeDials atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		totalDials.Add(1)
		streams := r.URL.Query().Get("streams")
		if strings.Contains(streams, "btcusdt") && strings.Contains(streams, "ethusdt") {
			mergeDials.Add(1)
			mergeDial(w, r, upgrader)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		holdMarketConnections(conn, r, 0)
	}))
	t.Cleanup(server.Close)
	return server, &totalDials, &mergeDials
}

func mergeFailureTestServer(t *testing.T, closeAfter time.Duration) (*httptest.Server, *atomic.Int64, *atomic.Int64) {
	return newMergeTestServer(t, func(w http.ResponseWriter, r *http.Request, upgrader websocket.Upgrader) {
		if closeAfter <= 0 {
			http.Error(w, "merge dial denied", http.StatusServiceUnavailable)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		time.Sleep(closeAfter)
	})
}

func TestReplacePartitionMakeBeforeBreakFlushesOnlyNewerSnapshots(t *testing.T) {
	var mu sync.Mutex
	type delivered struct {
		symbol string
		event  int64
	}
	var got []delivered
	feed := NewKlineFeed(context.Background(), "binance", "future", "5m", func(symbol string, c candle.Candle) {
		mu.Lock()
		got = append(got, delivered{symbol: symbol, event: c.KlineEventAt})
		mu.Unlock()
	})

	oldCtx, oldCancel := context.WithCancel(context.Background())
	var oldCanceled atomic.Bool
	old := &klinePartition{
		members:    []string{"BTC/USDT"},
		symbols:    1,
		ctx:        oldCtx,
		cancel:     func() { oldCanceled.Store(true); oldCancel() },
		lastEvents: map[string]int64{"BTC/USDT": 2000},
	}
	newCtx, newCancel := context.WithCancel(context.Background())
	defer newCancel()
	repl := &klinePartition{
		members: []string{"BTC/USDT", "NEW/USDT", "NEW2/USDT", "TWOBUCKET/USDT"},
		symbols: 4,
		ctx:     newCtx,
		cancel:  newCancel,
		pending: map[string]map[int64]candle.Candle{
			"BTC/USDT":  {100: {Timestamp: 100, KlineEventAt: 2000}},
			"NEW/USDT":  {100: {Timestamp: 100, KlineEventAt: 1999}},
			"NEW2/USDT": {100: {Timestamp: 100, KlineEventAt: 3000}},
			"TWOBUCKET/USDT": {
				100: {Timestamp: 100, KlineEventAt: 1900, Final: true},
				200: {Timestamp: 200, KlineEventAt: 2000},
			},
		},
	}
	repl.suppressed.Store(true)
	feed.parts = []*klinePartition{old}
	feed.membership = map[string]*klinePartition{"BTC/USDT": old}

	if !feed.replacePartition(old, repl) {
		t.Fatal("replacePartition refused healthy replacement")
	}
	if !oldCanceled.Load() {
		t.Fatal("old partition was not canceled during handoff")
	}
	if repl.suppressed.Load() || repl.pending != nil {
		t.Fatalf("replacement still suppressed or retained pending map")
	}
	if len(feed.parts) != 1 || feed.parts[0] != repl {
		t.Fatalf("parts = %+v, want replacement only", feed.parts)
	}
	for _, sym := range []string{"BTC/USDT", "NEW/USDT", "NEW2/USDT"} {
		if feed.membership[sym] != repl {
			t.Fatalf("membership[%s] = %v, want replacement", sym, feed.membership[sym])
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 4 {
		t.Fatalf("delivered = %+v, want 4 snapshots (duplicate BTC skipped, two TWOBUCKET retained)", got)
	}
	if got[0].symbol != "TWOBUCKET/USDT" || got[0].event != 1900 ||
		got[1].symbol != "NEW/USDT" || got[1].event != 1999 ||
		got[2].symbol != "TWOBUCKET/USDT" || got[2].event != 2000 ||
		got[3].symbol != "NEW2/USDT" || got[3].event != 3000 {
		t.Fatalf("delivery order = %+v, want ascending venue event time", got)
	}
}

func TestAddSymbolsMergesSameClassAndKeepsRiskyIsolated(t *testing.T) {
	server, _ := newMarketWSServer(t, holdMarketConnections)
	feed := NewKlineFeed(context.Background(), "binance", "future", "5m", func(string, candle.Candle) {})
	feed.wsBasePath = wsServerURL(server)
	defer feed.Stop()

	if err := feed.Start([]string{"BTC/USDT"}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := feed.AddSymbols([]string{"ETH/USDT"}); err != nil {
		t.Fatalf("AddSymbols safe: %v", err)
	}
	stats := feed.PartitionStats()
	if len(stats) != 1 || stats[0].Symbols != 2 {
		t.Fatalf("after safe merge stats = %+v, want one partition with 2 symbols", stats)
	}
	if err := feed.AddSymbols([]string{"币安人生/USDT"}); err != nil {
		t.Fatalf("AddSymbols risky: %v", err)
	}
	stats = feed.PartitionStats()
	if len(stats) != 2 {
		t.Fatalf("after risky add stats = %+v, want safe + risky partitions", stats)
	}
	riskyClassCount := 0
	for _, p := range feed.parts {
		cls, uniform := feed.partitionRiskyClass(p)
		if !uniform {
			t.Fatalf("partition mixed risky/safe members: %+v", p.members)
		}
		if cls {
			riskyClassCount++
			if len(p.members) != 1 || p.members[0] != "币安人生/USDT" {
				t.Fatalf("risky partition members = %+v", p.members)
			}
		}
	}
	if riskyClassCount != 1 {
		t.Fatalf("risky partitions = %d, want 1", riskyClassCount)
	}
}

func TestAddSymbolsDialFailurePreservesOldPartitionAndFallsBack(t *testing.T) {
	server, totalDials, mergeDials := mergeFailureTestServer(t, 0)

	feed := NewKlineFeed(context.Background(), "binance", "future", "5m", func(string, candle.Candle) {})
	feed.wsBasePath = wsServerURL(server)
	defer feed.Stop()
	if err := feed.Start([]string{"BTC/USDT"}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	feed.mu.Lock()
	old := feed.parts[0]
	feed.mu.Unlock()

	if err := feed.AddSymbols([]string{"ETH/USDT"}); err != nil {
		t.Fatalf("AddSymbols fallback: %v", err)
	}
	if old.ctx.Err() != nil {
		t.Fatalf("old partition was disturbed after merge dial failure: ctx_err=%v", old.ctx.Err())
	}
	feed.mu.Lock()
	parts := append([]*klinePartition(nil), feed.parts...)
	oldMember := feed.membership["BTC/USDT"]
	newMember := feed.membership["ETH/USDT"]
	feed.mu.Unlock()
	if len(parts) != 2 || oldMember != old || newMember == nil || newMember == old {
		t.Fatalf("fallback topology parts=%d oldMember=%p newMember=%p want old+new partition", len(parts), oldMember, newMember)
	}
	if mergeDials.Load() < 1 || totalDials.Load() < 3 {
		t.Fatalf("dials total=%d merge=%d, want Start + failed merge + fallback", totalDials.Load(), mergeDials.Load())
	}
}

func TestAddSymbolsLargeBatchStaysWithinCapacityBound(t *testing.T) {
	server, _ := newMarketWSServer(t, holdMarketConnections)
	feed := NewKlineFeed(context.Background(), "binance", "future", "5m", func(string, candle.Candle) {})
	feed.wsBasePath = wsServerURL(server)
	defer feed.Stop()

	initial := make([]string, 0, 400)
	all := make(map[string]struct{}, 900)
	for i := 0; i < 400; i++ {
		symbol := fmt.Sprintf("BASE%04d/USDT", i)
		initial = append(initial, symbol)
		all[symbol] = struct{}{}
	}
	if err := feed.Start(initial); err != nil {
		t.Fatalf("Start: %v", err)
	}
	assertBound := func(label string, expectedSlots int) {
		t.Helper()
		stats := feed.PartitionStats()
		slots := 0
		for _, p := range stats {
			slots += p.Symbols
		}
		if slots != expectedSlots {
			t.Fatalf("%s: slots=%d, want %d", label, slots, expectedSlots)
		}
		want := (slots + maxKlineStreamsPerConnection - 1) / maxKlineStreamsPerConnection
		if len(stats) != want {
			t.Fatalf("%s: partitions=%d for %d slots, want %d (bound ceil(slots/%d))", label, len(stats), slots, want, maxKlineStreamsPerConnection)
		}
		feed.mu.Lock()
		members := len(feed.membership)
		feed.mu.Unlock()
		if members != expectedSlots {
			t.Fatalf("%s: membership=%d, want %d", label, members, expectedSlots)
		}
	}
	if len(feed.PartitionStats()) != 2 {
		t.Fatalf("initial partitions = %d, want 2", len(feed.PartitionStats()))
	}
	for cycle := 0; cycle < 2; cycle++ {
		batch := make([]string, 0, 250)
		for i := 0; i < 250; i++ {
			symbol := fmt.Sprintf("BIG%02d%03d/USDT", cycle, i)
			batch = append(batch, symbol)
			all[symbol] = struct{}{}
		}
		if err := feed.AddSymbols(batch); err != nil {
			t.Fatalf("AddSymbols large batch cycle %d: %v", cycle, err)
		}
		assertBound(fmt.Sprintf("cycle %d", cycle), 400+250*(cycle+1))
	}
	if len(all) != 900 {
		t.Fatalf("fixture symbols=%d, want 900", len(all))
	}
}

func TestAddSymbolsFillsMultipleTargetsBeforeNewPartition(t *testing.T) {
	server, _ := newMarketWSServer(t, holdMarketConnections)
	feed := NewKlineFeed(context.Background(), "binance", "future", "5m", func(string, candle.Candle) {})
	feed.wsBasePath = wsServerURL(server)
	defer feed.Stop()

	initial := make([]string, 0, 400)
	for i := 0; i < 400; i++ {
		initial = append(initial, fmt.Sprintf("TWO%04d/USDT", i))
	}
	if err := feed.Start(initial); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// Mute 10 members of EACH full partition, creating two 190-active targets.
	var muted []string
	feed.mu.Lock()
	for _, p := range feed.parts {
		for i := 0; i < 10; i++ {
			muted = append(muted, p.members[i])
		}
	}
	feed.mu.Unlock()
	feed.Mute(muted)
	if len(feed.PartitionStats()) != 2 {
		t.Fatalf("after partial mute partitions=%d, want 2", len(feed.PartitionStats()))
	}
	batch := make([]string, 0, 30)
	for i := 0; i < 30; i++ {
		batch = append(batch, fmt.Sprintf("FILL%02d/USDT", i))
	}
	if err := feed.AddSymbols(batch); err != nil {
		t.Fatalf("AddSymbols: %v", err)
	}
	stats := feed.PartitionStats()
	slots := 0
	for _, p := range stats {
		slots += p.Symbols
	}
	// 20 muted members are filtered on replacement, 30 new symbols enter: 400-20+30=410.
	if slots != 410 || len(stats) != 3 {
		t.Fatalf("after multi-target merge slots=%d partitions=%d, want 410/3: %+v", slots, len(stats), stats)
	}
	feed.mu.Lock()
	memberCount := len(feed.membership)
	feed.mu.Unlock()
	if memberCount != 410 {
		t.Fatalf("membership=%d, want 410", memberCount)
	}
}

func TestAddSymbolsUnhealthyReplacementFallsBackWithoutDisturbingOld(t *testing.T) {
	// The replacement socket dies well inside the enlarged grace window.
	server, _, mergeDialed := mergeFailureTestServer(t, 10*time.Millisecond)

	feed := NewKlineFeed(context.Background(), "binance", "future", "5m", func(string, candle.Candle) {})
	feed.handoffStabilityGrace = 250 * time.Millisecond
	feed.wsBasePath = wsServerURL(server)
	defer feed.Stop()
	if err := feed.Start([]string{"BTC/USDT"}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	feed.mu.Lock()
	old := feed.parts[0]
	feed.mu.Unlock()
	if err := feed.AddSymbols([]string{"ETH/USDT"}); err != nil {
		t.Fatalf("AddSymbols fallback after unhealthy replacement: %v", err)
	}
	if mergeDialed.Load() < 1 {
		t.Fatal("merge replacement was never dialed; test did not exercise unhealthy-replacement path")
	}
	if old.ctx.Err() != nil {
		t.Fatalf("old partition was canceled after unhealthy replacement: %v", old.ctx.Err())
	}
	feed.mu.Lock()
	parts := append([]*klinePartition(nil), feed.parts...)
	oldMember := feed.membership["BTC/USDT"]
	newMember := feed.membership["ETH/USDT"]
	feed.mu.Unlock()
	if len(parts) != 2 || oldMember != old || newMember == nil || newMember == old {
		t.Fatalf("fallback topology parts=%d oldMember=%p newMember=%p want old+new", len(parts), oldMember, newMember)
	}
}

func TestAddSymbolsKeepsPartitionCountBoundedAcrossCycles(t *testing.T) {
	server, _ := newMarketWSServer(t, holdMarketConnections)
	feed := NewKlineFeed(context.Background(), "binance", "future", "5m", func(string, candle.Candle) {})
	feed.wsBasePath = wsServerURL(server)
	defer feed.Stop()

	initial := make([]string, 0, 320)
	for i := 0; i < 320; i++ {
		initial = append(initial, fmt.Sprintf("TEST%04d/USDT", i))
	}
	if err := feed.Start(initial); err != nil {
		t.Fatalf("Start: %v", err)
	}
	before := len(feed.PartitionStats())
	if before != 2 {
		t.Fatalf("initial partitions = %d, want 2", before)
	}
	for cycle := 0; cycle < 3; cycle++ {
		add := make([]string, 0, 5)
		for i := 0; i < 5; i++ {
			add = append(add, fmt.Sprintf("ADD%02d%02d/USDT", cycle, i))
		}
		if err := feed.AddSymbols(add); err != nil {
			t.Fatalf("AddSymbols cycle %d: %v", cycle, err)
		}
		if got := len(feed.PartitionStats()); got != before {
			t.Fatalf("partition count grew after cycle %d: %d -> %d", cycle, before, got)
		}
	}
}

func klineMergeFrame(stream string, eventAt, openTime int64) string {
	venueSymbol := strings.ToUpper(strings.SplitN(stream, "@", 2)[0])
	return fmt.Sprintf(`{"stream":%q,"data":{"e":"kline","E":%d,"s":%q,"k":{"t":%d,"T":%d,"s":%q,"i":"5m","o":"100","c":"101","h":"102","l":"99","v":"10","n":1,"x":false,"q":"1000","V":"4","Q":"400","B":"0"}}}`,
		stream, eventAt, venueSymbol, openTime, openTime+299_999, venueSymbol)
}

// TestAddSymbolsConcurrentFramesDuringHandoff drives live frames on both the old and the
// replacement sockets across the swap. Both send the same snapshot sequence for BTCUSDT;
// the replacement also carries ETHUSDT and stays ahead so pending snapshots overlap what
// the old stream already delivered. Every snapshot must be delivered exactly once.
func TestAddSymbolsConcurrentFramesDuringHandoff(t *testing.T) {
	const (
		step       = int64(300_000)
		bucketBase = int64(1_790_000_100_000) / step * step
		eventBase  = int64(1_790_000_200_000)
	)
	type snapshot struct {
		symbol string
		index  int64
	}
	var mu sync.Mutex
	delivered := make(map[snapshot]int)
	feed := NewKlineFeed(context.Background(), "binance", "future", "5m", func(symbol string, c candle.Candle) {
		mu.Lock()
		delivered[snapshot{symbol, c.KlineEventAt - eventBase}]++
		mu.Unlock()
	})
	feed.handoffStabilityGrace = 40 * time.Millisecond
	oldStarted := make(chan struct{})
	var startOnce sync.Once
	startOld := func() { startOnce.Do(func() { close(oldStarted) }) }
	t.Cleanup(startOld)
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		go func() {
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		}()
		streams := strings.Split(r.URL.Query().Get("streams"), "/")
		replacement := len(streams) > 1
		if !replacement {
			<-oldStarted
		}
		delay := 2 * time.Millisecond
		if replacement {
			delay = 300 * time.Microsecond
		}
		for i := int64(0); i < 400; i++ {
			openTime := bucketBase + (i/10)*step
			for _, stream := range streams {
				frame := klineMergeFrame(stream, eventBase+i, openTime)
				if err := conn.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
					return
				}
			}
			time.Sleep(delay)
		}
	}))
	t.Cleanup(server.Close)

	feed.wsBasePath = wsServerURL(server)
	defer feed.Stop()
	if err := feed.Start([]string{"BTC/USDT"}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	startOld()
	if !waitFor(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(delivered) >= 2
	}) {
		t.Fatal("old partition did not deliver before handoff")
	}

	if err := feed.AddSymbols([]string{"ETH/USDT"}); err != nil {
		t.Fatalf("AddSymbols: %v", err)
	}
	feed.mu.Lock()
	parts := append([]*klinePartition(nil), feed.parts...)
	btcMember, ethMember := feed.membership["BTC/USDT"], feed.membership["ETH/USDT"]
	feed.mu.Unlock()
	if len(parts) != 1 || btcMember != parts[0] || ethMember != parts[0] {
		t.Fatalf("post-handoff parts=%d, want one partition serving BTC/USDT and ETH/USDT", len(parts))
	}
	if !waitFor(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return delivered[snapshot{"ETH/USDT", 150}] > 0
	}) {
		t.Fatal("replacement live stream did not deliver after handoff")
	}

	mu.Lock()
	defer mu.Unlock()
	for key, count := range delivered {
		if count != 1 {
			t.Fatalf("%s snapshot %d delivered %d times, want exactly once", key.symbol, key.index, count)
		}
	}
	btcDelivered, ethDelivered := 0, 0
	for key := range delivered {
		switch key.symbol {
		case "BTC/USDT":
			btcDelivered++
		case "ETH/USDT":
			ethDelivered++
		}
	}
	if btcDelivered == 0 || ethDelivered == 0 {
		t.Fatalf("delivered BTC=%d ETH=%d, want both symbols present", btcDelivered, ethDelivered)
	}
}
