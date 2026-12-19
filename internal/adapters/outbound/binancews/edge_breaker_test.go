package binancews

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// The measured futures failure: 1.263 of 1.337 disconnects were clean peer FINs with no close
// frame, and 42% of retained closes were on sockets younger than 30 s, in sequence on the same
// partition. Two short lives from the same edge within 30 s must stop that edge for 5 min.
func TestEdgeBreakerBansAfterTwoShortLivesWithinWindow(t *testing.T) {
	const ip = "203.0.113.7"
	breaker := NewEdgeBreaker()
	at := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

	if breaker.recordShortClose(ip, 2*time.Second, at) {
		t.Fatal("one short close must not ban an edge")
	}
	if breaker.bannedAt(ip, at) {
		t.Fatal("edge was banned after a single short close")
	}
	second := at.Add(20 * time.Second)
	if !breaker.recordShortClose(ip, 3*time.Second, second) {
		t.Fatal("the second short close within 30 s must arm the ban")
	}
	if !breaker.bannedAt(ip, second) {
		t.Fatal("edge is not banned right after the second short close")
	}
	if !breaker.bannedAt(ip, second.Add(edgeBanDuration-time.Millisecond)) {
		t.Fatal("ban ended before its 5-minute duration")
	}
	if breaker.bannedAt(ip, second.Add(edgeBanDuration+time.Millisecond)) {
		t.Fatal("ban outlived its 5-minute duration")
	}
}

// The two occurrences must be close together, and a socket that lived does not count.
func TestEdgeBreakerIgnoresLongLivedSocketsAndWideWindow(t *testing.T) {
	const ip = "203.0.113.8"
	at := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

	wide := NewEdgeBreaker()
	wide.recordShortClose(ip, 2*time.Second, at)
	wide.recordShortClose(ip, 2*time.Second, at.Add(edgeFailureWindow+time.Second))
	if wide.bannedAt(ip, at.Add(edgeFailureWindow+time.Second)) {
		t.Fatal("two short closes more than 30 s apart must not ban the edge")
	}

	longLived := NewEdgeBreaker()
	longLived.recordShortClose(ip, 2*time.Minute, at)
	longLived.recordShortClose(ip, 2*time.Minute, at.Add(time.Second))
	if longLived.bannedAt(ip, at.Add(time.Second)) {
		t.Fatal("a socket that lived past the stability floor must not feed the edge breaker")
	}
}

// End to end at the transport boundary: two peer FINs on young sockets ban the real remote IP,
// the ban is reported once, and the next dial refuses to touch that edge instead of redialing it.
func TestShortRemoteClosesBanTheEdgeAndSkipTheNextDial(t *testing.T) {
	server := newWSServer(t, func(conn *websocket.Conn, _ *http.Request) {
		_ = conn.Close()
	})
	breaker := NewEdgeBreaker()
	var bans atomic.Int32
	newConn := func() *Connection {
		return NewConnection(0, wsURL(server),
			WithEdgeBreaker(breaker),
			WithEdgeBanObserver(func() { bans.Add(1) }))
	}

	for attempt := 1; attempt <= 2; attempt++ {
		c := newConn()
		if err := c.Connect(context.Background(), nil); err != nil {
			t.Fatalf("Connect %d: %v", attempt, err)
		}
		select {
		case <-c.Done():
		case <-time.After(2 * time.Second):
			t.Fatalf("connection %d did not stop after the peer FIN", attempt)
		}
	}

	if !breaker.Banned("127.0.0.1") {
		t.Fatal("two short-lived peer closes did not ban the remote edge")
	}
	if got := bans.Load(); got != 1 {
		t.Fatalf("ban observer calls = %d, want 1 (low-cardinality metric semantics)", got)
	}

	third := newConn()
	err := third.Connect(context.Background(), nil)
	if !errors.Is(err, ErrEdgeBanned) {
		t.Fatalf("dial after the ban = %v, want ErrEdgeBanned: the edge was redialed", err)
	}
}

// Rotation: a banned address is removed from the candidate list, not just deprioritized.
func TestEdgeDialFilterKeepsRotatingOverAvailableAddresses(t *testing.T) {
	const banned = "203.0.113.7"
	breaker := NewEdgeBreaker()
	breaker.recordShortClose(banned, time.Second, time.Now())
	breaker.recordShortClose(banned, time.Second, time.Now().Add(time.Second))

	c := NewConnection(0, "ws://example.invalid:443", WithEdgeBreaker(breaker))
	got := c.filterDialTargets([]string{
		banned + ":443",
		"198.51.100.9:443",
		"198.51.100.10:443",
	})
	if len(got) != 2 {
		t.Fatalf("candidates = %v, want the two unbanned addresses", got)
	}
	for _, target := range got {
		if target == banned+":443" {
			t.Fatalf("banned address stayed in the rotation: %v", got)
		}
	}
}

// The breaker must not become a registry of every address the resolver ever returned.
func TestEdgeBreakerBoundsItsMemory(t *testing.T) {
	breaker := NewEdgeBreaker()
	at := time.Now()
	for i := 0; i < edgeBreakerMaxEdges*3; i++ {
		breaker.recordShortClose(fmt.Sprintf("198.51.100.%d", i), time.Second, at.Add(time.Duration(i)*time.Millisecond))
	}
	breaker.mu.Lock()
	size := len(breaker.edges)
	breaker.mu.Unlock()
	if size > edgeBreakerMaxEdges {
		t.Fatalf("breaker entries = %d, want at most %d", size, edgeBreakerMaxEdges)
	}
}
