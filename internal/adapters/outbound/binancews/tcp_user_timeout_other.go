//go:build !linux

package binancews

import "syscall"

// applyTCPUserTimeout is a no-op outside Linux: TCP_USER_TIMEOUT is a Linux socket option. The
// keepalive policy still detects a blackholed peer, and the dev build stays functional.
func applyTCPUserTimeout(syscall.RawConn) error { return nil }
