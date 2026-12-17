//go:build linux

package binancews

import (
	"context"
	"net"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

// TestSocketDialerAppliesTCPUserTimeoutOnLinux dials a real loopback socket through the exact
// dialer the transport uses and reads the option back from the kernel. A helper-only assertion
// would not prove the option reached the fd; this does.
func TestSocketDialerAppliesTCPUserTimeoutOnLinux(t *testing.T) {
	t.Parallel()

	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = listener.Close() }()

	accepted := make(chan net.Conn, 1)
	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			accepted <- nil
			return
		}
		accepted <- conn
	}()

	client, err := newSocketDialer().Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = client.Close() }()
	server := <-accepted
	if server != nil {
		defer func() { _ = server.Close() }()
	}

	if got := tcpUserTimeoutOf(t, client); got != tcpUserTimeoutMs {
		t.Fatalf("client TCP_USER_TIMEOUT = %d ms, want %d — the dialer never applied the option", got, tcpUserTimeoutMs)
	}
	// The accepted side is a different socket with the kernel default (0): the value above came
	// from the dialer's Control hook, not from a system-wide or listener setting.
	if server != nil {
		if got := tcpUserTimeoutOf(t, server); got != 0 {
			t.Fatalf("accepted socket TCP_USER_TIMEOUT = %d ms, want the default 0", got)
		}
	}
}

func tcpUserTimeoutOf(t *testing.T, conn net.Conn) int {
	t.Helper()
	syscallConn, ok := conn.(syscall.Conn)
	if !ok {
		t.Fatalf("%T does not expose its raw socket", conn)
	}
	raw, err := syscallConn.SyscallConn()
	if err != nil {
		t.Fatalf("SyscallConn: %v", err)
	}
	var value int
	var getErr error
	if err := raw.Control(func(fd uintptr) {
		value, getErr = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT)
	}); err != nil {
		t.Fatalf("Control: %v", err)
	}
	if getErr != nil {
		t.Fatalf("GetsockoptInt(TCP_USER_TIMEOUT): %v", getErr)
	}
	return value
}
