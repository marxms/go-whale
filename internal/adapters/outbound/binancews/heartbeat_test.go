package binancews

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// A socket that accepts the handshake and then goes silent must be closed by the idle
// deadline instead of waiting for the venue's next ping window.
func TestSilentConnectionIsClosedByReadIdle(t *testing.T) {
	server := newWSServer(t, func(_ *websocket.Conn, _ *http.Request) {
		<-time.After(2 * time.Second)
	})

	c := NewConnection(0, wsURL(server), WithReadIdle(60*time.Millisecond))
	if err := c.Connect(context.Background(), nil); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	select {
	case <-c.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("the silent connection was not closed by the idle read deadline")
	}
	if err := c.TerminalError(); err == nil {
		t.Fatal("the idle close reported no terminal cause")
	}
	if ev := c.CloseEvidence(); ev.PongErrors != 0 {
		t.Fatalf("pong errors = %d, want 0: the default ping interval had not fired yet", ev.PongErrors)
	}
}

// Our own ping that is never answered must close the socket and count one pong error, so the
// halt is attributable to the pong path rather than to a generic timeout.
func TestPongTimeoutClosesAndCountsPongError(t *testing.T) {
	server := newWSServer(t, func(_ *websocket.Conn, _ *http.Request) {
		// Deliberately never read: gorilla only answers a ping while reading frames.
		<-time.After(2 * time.Second)
	})

	c := NewConnection(0, wsURL(server), WithHeartbeat(20*time.Millisecond, 15*time.Millisecond))
	if err := c.Connect(context.Background(), nil); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	select {
	case <-c.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("a missing pong did not close the connection")
	}

	if err := c.TerminalError(); !errors.Is(err, ErrPongTimeout) {
		t.Fatalf("terminal error = %v, want ErrPongTimeout", err)
	}
	ev := c.CloseEvidence()
	if ev.PongErrors < 1 {
		t.Fatalf("pong errors = %d, want at least 1", ev.PongErrors)
	}
	if ev.Initiator != InitiatorLocalHeartbeat {
		t.Fatalf("initiator = %q, want %q: a pong timeout is a local heartbeat decision",
			ev.Initiator, InitiatorLocalHeartbeat)
	}
}

// A responsive peer must survive many heartbeats: the pong handler has to renew the read
// deadline, or the new watchdog becomes the outage it is meant to prevent.
func TestHeartbeatKeepsResponsiveConnectionOpen(t *testing.T) {
	server := newWSServer(t, func(conn *websocket.Conn, _ *http.Request) {
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	})

	c := NewConnection(0, wsURL(server), WithHeartbeat(20*time.Millisecond, 50*time.Millisecond))
	if err := c.Connect(context.Background(), nil); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = c.Close() }()

	select {
	case <-c.Done():
		t.Fatalf("a responsive connection died during heartbeats: %v", c.TerminalError())
	case <-time.After(250 * time.Millisecond):
	}
}

// Frames arriving after our ping prove the read path is alive even though the venue does not
// document answering client pings. A peer that streams data without a pong must not be closed.
func TestContinuousTrafficKeepsConnectionOpenWhenPeerIgnoresPing(t *testing.T) {
	server := newWSServer(t, func(conn *websocket.Conn, _ *http.Request) {
		// Keep the socket busy, but never read: gorilla only answers a ping while reading.
		for {
			if err := conn.WriteMessage(websocket.TextMessage,
				[]byte(`{"stream":"btcusdt@aggTrade","data":{"a":1}}`)); err != nil {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	})

	c := NewConnection(0, wsURL(server),
		WithReadIdle(2*time.Second), // far longer than the pong bound: must not decide the close
		WithHeartbeat(100*time.Millisecond, 150*time.Millisecond))
	if err := c.Connect(context.Background(), map[string]Handler{
		"btcusdt@aggTrade": func([]byte) {},
	}); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = c.Close() }()

	select {
	case <-c.Done():
		t.Fatalf("a peer that sends frames while answering no ping was closed: %v", c.TerminalError())
	case <-time.After(600 * time.Millisecond):
	}
}

// Once the data stops, the same peer must still be convicted by the pong deadline: data is
// liveness evidence only while it is arriving.
func TestPongTimeoutClosesAfterContinuousTrafficStops(t *testing.T) {
	server := newWSServer(t, func(conn *websocket.Conn, _ *http.Request) {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		stop := time.After(200 * time.Millisecond)
		for {
			select {
			case <-ticker.C:
				if err := conn.WriteMessage(websocket.TextMessage,
					[]byte(`{"stream":"btcusdt@aggTrade","data":{"a":1}}`)); err != nil {
					return
				}
			case <-stop:
				<-time.After(2 * time.Second)
				return
			}
		}
	})

	c := NewConnection(0, wsURL(server),
		WithReadIdle(2*time.Second),
		WithHeartbeat(40*time.Millisecond, 80*time.Millisecond))
	if err := c.Connect(context.Background(), map[string]Handler{
		"btcusdt@aggTrade": func([]byte) {},
	}); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = c.Close() }()

	select {
	case <-c.Done():
	case <-time.After(time.Second):
		t.Fatal("a peer whose traffic stopped and still sends no pong survived the pong deadline")
	}
	if err := c.TerminalError(); !errors.Is(err, ErrPongTimeout) {
		t.Fatalf("terminal error = %v, want ErrPongTimeout", err)
	}
	if ev := c.CloseEvidence(); ev.Initiator != InitiatorLocalHeartbeat {
		t.Fatalf("initiator = %q, want %q", ev.Initiator, InitiatorLocalHeartbeat)
	}
}

// TestPongRoundTripIsRecorded proves the evidence the pong deadline lacked: the ROUND TRIP from
// our ping to its pong. A responsive peer answers the heartbeat, and the measurement survives into
// the bounded ring the health report reads.
func TestPongRoundTripIsRecorded(t *testing.T) {
	server := newWSServer(t, func(conn *websocket.Conn, _ *http.Request) {
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	})
	c := NewConnection(0, wsURL(server), WithHeartbeat(20*time.Millisecond, 100*time.Millisecond))
	if err := c.Connect(context.Background(), nil); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = c.Close() }()

	deadline := time.Now().Add(2 * time.Second)
	for c.PongRTTP99Ms() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := c.PongRTTP99Ms(); got <= 0 {
		t.Fatal("no pong round-trip sample was recorded for a responsive peer")
	}
}

// Frames read after the timer was armed but before WriteControl(Ping) completed are not
// evidence that the peer saw the ping: they must not disarm its pong deadline.
func TestPongTimerIgnoresFramesReceivedBeforePingWrite(t *testing.T) {
	c := NewConnection(0, "ws://127.0.0.1:1")
	c.armPongTimer(30 * time.Millisecond)
	c.lastDataSeq.Add(1)
	c.lastMessageAt.Store(time.Now().UnixMilli())
	c.markPingWritten()

	select {
	case <-c.Done():
	case <-time.After(time.Second):
		t.Fatal("frames read before the ping was written disarmed its pong deadline")
	}
	if err := c.TerminalError(); !errors.Is(err, ErrPongTimeout) {
		t.Fatalf("terminal error = %v, want ErrPongTimeout", err)
	}
}

// The documented defaults are part of the contract: a silent futures socket is detected in
// at most 75 s, and a missing pong in 10 s.
func TestHeartbeatDefaults(t *testing.T) {
	if defaultPingInterval != 30*time.Second {
		t.Fatalf("ping interval = %v, want 30s", defaultPingInterval)
	}
	if defaultPongWait != 10*time.Second {
		t.Fatalf("pong wait = %v, want 10s", defaultPongWait)
	}
	if defaultReadIdle != 75*time.Second {
		t.Fatalf("read idle = %v, want 75s", defaultReadIdle)
	}
	c := NewConnection(0, "ws://127.0.0.1:1")
	if got := c.effectiveReadIdle(); got != 75*time.Second {
		t.Fatalf("effective idle with no configured value = %v, want 75s", got)
	}
	// The venue policy may allow a longer idle; the heartbeat bound wins.
	long := NewConnection(1, "ws://127.0.0.1:1", WithReadIdle(4*time.Minute))
	if got := long.effectiveReadIdle(); got != 75*time.Second {
		t.Fatalf("effective idle above the bound = %v, want 75s", got)
	}
}
