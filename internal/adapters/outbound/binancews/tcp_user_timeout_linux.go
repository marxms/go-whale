//go:build linux

package binancews

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// applyTCPUserTimeout installs TCP_USER_TIMEOUT on the freshly dialed socket. It runs from
// net.Dialer.Control, after connect and before any application write, so no frame can be sent with
// the default unbounded ack window.
func applyTCPUserTimeout(raw syscall.RawConn) error {
	if raw == nil {
		return nil
	}
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		sockErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT, tcpUserTimeoutMs)
	}); err != nil {
		return err
	}
	return sockErr
}
