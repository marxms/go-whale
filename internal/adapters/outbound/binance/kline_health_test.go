package binancesdk

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/marxms/go-whale/internal/adapters/outbound/binancews"
)

// TestPartitionStatsExposeSilentSymbols proves the per-partition count the health reports: a
// partition past the silence limit carries ALL its symbols as unproduced; a fresh one carries
// none. Exposure in /health is asserted by the health package's test.
func TestPartitionStatsExposeSilentSymbols(t *testing.T) {
	now := time.Now().UnixMilli()
	fresh := &klinePartition{client: &binancews.Connection{ID: 1}, symbols: 10}
	fresh.lastFrameAt.Store(now)
	silent := &klinePartition{client: &binancews.Connection{ID: 2}, symbols: 7}
	silent.lastFrameAt.Store(now - int64((KlineSilenceLimitSeconds+1)*1000))
	feed := &KlineFeed{parts: []*klinePartition{fresh, silent}}

	stats := feed.PartitionStats()
	if len(stats) != 2 {
		t.Fatalf("stats = %+v, want one row per partition", stats)
	}
	if stats[0].SilentSymbols != 0 {
		t.Fatalf("fresh partition silent symbols = %d, want 0", stats[0].SilentSymbols)
	}
	if stats[1].SilentSymbols != 7 {
		t.Fatalf("silent partition silent symbols = %d, want all 7", stats[1].SilentSymbols)
	}
}

// TestPartitionStatsExposeConnectionLatency proves the per-partition rows carry the measured
// transport evidence: the data-handler p99 bucket and the pong round-trip p99 from that
// partition's OWN connection.
func TestPartitionStatsExposeConnectionLatency(t *testing.T) {
	server, _ := newMarketWSServer(t, func(conn *websocket.Conn, _ *http.Request, _ int) {
		frame := `{"stream":"btcusdt@kline_5m","data":{"a":1}}`
		_ = conn.WriteMessage(websocket.TextMessage, []byte(frame))
		// Read so gorilla answers the client's heartbeat pings on this side.
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	})
	ws := binancews.NewConnection(0, wsServerURL(server),
		binancews.WithHeartbeat(20*time.Millisecond, 100*time.Millisecond))
	if err := ws.Connect(context.Background(), map[string]binancews.Handler{
		"btcusdt@kline_5m": func([]byte) { time.Sleep(5 * time.Millisecond) },
	}); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = ws.Close() }()

	if !waitFor(t, 2*time.Second, func() bool {
		return ws.HandlerP99BucketMs() > 0 && ws.PongRTTP99Ms() > 0
	}) {
		t.Fatalf("connection latency not measured: handler=%d pong=%d",
			ws.HandlerP99BucketMs(), ws.PongRTTP99Ms())
	}

	part := &klinePartition{client: ws, symbols: 1}
	part.lastFrameAt.Store(time.Now().UnixMilli())
	feed := &KlineFeed{parts: []*klinePartition{part}}
	stats := feed.PartitionStats()
	if len(stats) != 1 {
		t.Fatalf("stats = %+v, want one row", stats)
	}
	if stats[0].HandlerP99BucketMs <= 0 {
		t.Fatalf("handler p99 bucket = %d, want the measured value", stats[0].HandlerP99BucketMs)
	}
	if stats[0].PongRTTP99Ms <= 0 {
		t.Fatalf("pong RTT p99 = %d, want the measured value", stats[0].PongRTTP99Ms)
	}
}
