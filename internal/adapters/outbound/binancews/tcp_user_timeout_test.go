package binancews

import (
	"testing"
	"time"
)

// TestTCPUserTimeoutSitsBetweenPongDeadlineAndReadIdle pins the ordering the value exists for:
// an unanswered ping is decided by the application first (10 s), the kernel fails a socket whose
// writes stop being acknowledged before the read-idle bound (30 s < 75 s), and the dial policy
// actually installs the hook.
func TestTCPUserTimeoutSitsBetweenPongDeadlineAndReadIdle(t *testing.T) {
	t.Parallel()

	timeout := time.Duration(tcpUserTimeoutMs) * time.Millisecond
	if defaultPongWait >= timeout {
		t.Fatalf("TCP_USER_TIMEOUT = %v, want above the pong deadline %v or a responsive-but-blackholed "+
			"peer would be decided by the kernel instead of the heartbeat", timeout, defaultPongWait)
	}
	if timeout >= defaultReadIdle {
		t.Fatalf("TCP_USER_TIMEOUT = %v, want below the read-idle bound %v or the kernel verdict "+
			"arrives too late to explain an idle close", timeout, defaultReadIdle)
	}
	if newSocketDialer().Control == nil {
		t.Fatal("the socket dialer has no Control hook: TCP_USER_TIMEOUT is never applied")
	}
}
