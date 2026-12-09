package binancesdk

import (
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/marxms/go-whale/internal/adapters/outbound/binancews"
	"github.com/marxms/go-whale/internal/ingestion/streaming"
)

// A pong timeout is the local heartbeat proving the peer stopped answering; it must be its own
// cause label, not a generic io_timeout that hides the pong path.
func TestClassifyDisconnectPongTimeout(t *testing.T) {
	err := errors.Join(binancews.ErrPongTimeout, &timeoutError{})
	if got := classifyDisconnect(err); got != "pong_timeout" {
		t.Fatalf("classifyDisconnect(pong timeout) = %q, want pong_timeout", got)
	}
}

// newFuturesWS must hand the client's edge breaker to the transport; a helper that the dial
// path never receives is a banned edge that is still redialed. The transport records the two
// short peer closes itself, so this also proves the recording path is wired.
func TestFuturesTransportReceivesTheEdgeBreaker(t *testing.T) {
	server, _ := newMarketWSServer(t, func(conn *websocket.Conn, _ *http.Request, _ int) {
		_ = conn.Close()
	})
	c := NewSDKClient(streaming.ClientConfig{TradeBufferSize: 10, MarketType: "swap"})
	t.Cleanup(func() { _ = c.Close() })
	c.wsBasePath = wsServerURL(server)
	var bans atomic.Int32
	c.SetMetrics(Metrics{EdgeBannedTotal: func(_, _ string) { bans.Add(1) }})

	for attempt := 1; attempt <= 2; attempt++ {
		conn := c.newFuturesWS(0)
		if err := conn.Connect(t.Context(), nil); err != nil {
			t.Fatalf("connect %d: %v", attempt, err)
		}
		select {
		case <-conn.Done():
		case <-time.After(2 * time.Second):
			t.Fatalf("connection %d did not stop after the peer FIN", attempt)
		}
	}

	conn := c.newFuturesWS(0)
	err := conn.Connect(t.Context(), nil)
	if !errors.Is(err, binancews.ErrEdgeBanned) {
		t.Fatalf("dial = %v, want ErrEdgeBanned: newFuturesWS did not receive the breaker", err)
	}
	if got := bans.Load(); got != 1 {
		t.Fatalf("EdgeBannedTotal calls = %d, want 1: the adapter is not counting the breaker", got)
	}
}
