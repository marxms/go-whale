package bingx

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"

	"github.com/marxms/go-whale/internal/ingestion/streaming"
)

func TestBingXClient_UnsetTradeBufferUsesSharedDefault(t *testing.T) {
	c := NewBingXClient(ClientConfig{ExchangeID: "bingx", MarketType: "swap"})
	if c.tradeBufferSize != streaming.DefaultTradeBufferSize {
		t.Fatalf("tradeBufferSize=%d, want shared default %d", c.tradeBufferSize, streaming.DefaultTradeBufferSize)
	}
}

// TestSubscribePreallocBoundedBySharedContract drives the real Subscribe path: an
// oversized configured cap must still pre-allocate only the shared bound per symbol.
func TestSubscribePreallocBoundedBySharedContract(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()

	c := NewBingXClient(ClientConfig{
		WSURL:           "ws" + strings.TrimPrefix(server.URL, "http"),
		ExchangeID:      "bingx",
		MarketType:      "swap",
		TradeBufferSize: streaming.DefaultTradeBufferSize + 1,
	})
	defer func() { _ = c.Close() }()
	if err := c.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if err := c.Subscribe(context.Background(), "BTC/USDT"); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	c.subsMu.RLock()
	got := cap(c.tradeBuffers["BTC/USDT"])
	c.subsMu.RUnlock()
	if got != streaming.TradeInitialPrealloc {
		t.Fatalf("preallocated capacity=%d, want %d", got, streaming.TradeInitialPrealloc)
	}
}
