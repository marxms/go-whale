package binancews

import (
	"context"
	"crypto/tls"
	"net"
	"testing"
	"time"
)

// TLS resumption and a modern floor are part of the dial policy: a fleet that reconnects often
// must not redo a full handshake for every redial, and TLS 1.0/1.1 must not be negotiated.
func TestDialerUsesTLS12AndSessionResumption(t *testing.T) {
	c := NewConnection(0, "wss://example.invalid")
	if c.dialer.TLSClientConfig == nil {
		t.Fatal("dialer has no TLS config: MinVersion and the session cache cannot be set")
	}
	if got := c.dialer.TLSClientConfig.MinVersion; got != tls.VersionTLS12 {
		t.Fatalf("TLS MinVersion = %#x, want TLS 1.2 (%#x)", got, tls.VersionTLS12)
	}
	if c.dialer.TLSClientConfig.ClientSessionCache == nil {
		t.Fatal("dialer has no ClientSessionCache: every reconnect pays a full TLS handshake")
	}
}

// A target without a port used to return before the ban filter, so a banned edge could be
// redialed through the raw-address path. The filter must see the raw address too.
func TestDialTargetsFiltersABannedRawAddress(t *testing.T) {
	const banned = "203.0.113.9"
	breaker := NewEdgeBreaker()
	breaker.recordShortClose(banned, time.Second, time.Now())
	breaker.recordShortClose(banned, time.Second, time.Now().Add(time.Second))

	c := NewConnection(0, "ws://"+banned+":443", WithEdgeBreaker(breaker))
	if got := c.dialTargets(context.Background(), banned); len(got) != 0 {
		t.Fatalf("candidates = %v, want none: the banned raw address bypassed the filter", got)
	}
	if got := c.dialTargets(context.Background(), "198.51.100.9"); len(got) != 1 {
		t.Fatalf("candidates = %v, want the unbanned raw address kept", got)
	}
}

// The dial must be bounded and the TCP keepalive must detect a blackholed peer quickly.
func TestSocketDialerBoundsConnectAndConfiguresKeepAlive(t *testing.T) {
	dialer := newSocketDialer()
	if dialer.Timeout != dialWait {
		t.Fatalf("dial timeout = %v, want %v", dialer.Timeout, dialWait)
	}
	want := net.KeepAliveConfig{
		Enable:   true,
		Idle:     15 * time.Second,
		Interval: 5 * time.Second,
		Count:    3,
	}
	if dialer.KeepAliveConfig != want {
		t.Fatalf("keepalive = %+v, want %+v", dialer.KeepAliveConfig, want)
	}
}
