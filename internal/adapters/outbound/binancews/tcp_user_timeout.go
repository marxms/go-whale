package binancews

// tcpUserTimeoutMs bounds how long unacknowledged data may sit in the kernel send queue before the
// socket is failed with ETIMEDOUT. It fills the gap between the two existing bounds: an
// unanswered ping is decided by the application at 10 s, and a silent read by the idle deadline at
// 75 s. Without it, a peer that answers pings but stops ACKing data can hold unacked bytes for the
// kernel default (minutes), so the application sees a stall it cannot attribute.
//
// The ordering is load-bearing: pongWait (10 s) < TCP_USER_TIMEOUT (30 s) < readIdle (75 s). The
// heartbeat must be the first verdict, and the kernel must fail the path before the idle bound so
// the close is explained.
const tcpUserTimeoutMs = 30_000
