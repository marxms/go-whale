package binancesdk

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/marxms/go-whale/internal/adapters/outbound/binancews"
)

// The transport closes a silent peer with a pong timeout; the adapter must count it and
// classify it as pong_timeout, not as a generic io_timeout.
func TestPongTimeoutIsCountedAndClassified(t *testing.T) {
	server, _ := newMarketWSServer(t, func(_ *websocket.Conn, _ *http.Request, _ int) {
		<-time.After(2 * time.Second)
	})
	conn := binancews.NewConnection(0, wsServerURL(server),
		binancews.WithHeartbeat(20*time.Millisecond, 15*time.Millisecond))
	if err := conn.Connect(context.Background(), nil); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	select {
	case <-conn.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("a missing pong did not close the connection")
	}

	var pongErrors float64
	causes := make([]string, 0, 1)
	metrics := Metrics{
		PongErrorsTotal: func(_, _ string, n float64) { pongErrors += n },
		DisconnectCauseTotal: func(_, _, cause string) {
			causes = append(causes, cause)
		},
	}
	recordTransportError(context.Background(), 0, conn, marketTypeFuture, metrics, nil,
		conn.TerminalError(), func(string) {}, nil, nil)

	if pongErrors < 1 {
		t.Fatalf("pong_errors_total delta = %v, want at least 1", pongErrors)
	}
	if len(causes) != 1 || causes[0] != "pong_timeout" {
		t.Fatalf("disconnect causes = %v, want [pong_timeout]", causes)
	}
}
