// Package binancews owns the Binance WebSocket transport used by GoWhale.
//
// The upstream connector hardcodes 16 MiB read and write buffers per socket and
// dispatches every callback on a new goroutine. Both properties were measured as
// production defects. This connection keeps bounded buffers and a single reader,
// so frames reach the adapter in arrival order.
package binancews

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

// ReadBufferSize and WriteBufferSize size the WebSocket framing buffers; readLimit caps
// one inbound frame.
const (
	ReadBufferSize  = 256 * 1024
	WriteBufferSize = 256 * 1024
	readLimit       = 64 * 1024 * 1024
	handshakeWait   = 45 * time.Second
	writeWait       = 10 * time.Second
	// dialWait bounds the TCP connect of a socket without pinned edges. Gorilla's default
	// dialer is net.Dial with NO timeout, so a blackholed edge can stall the dial for the
	// kernel's SYN retries (~2 min) — measured 2026-11-24: the kline watchdog was delayed
	// 89 s behind a dial like this. The pinned path already bounds each edge.
	dialWait = 10 * time.Second
	// defaultPingInterval is how often the CLIENT pings the venue. Binance documents no
	// client-side heartbeat for futures; without one a half-open socket is only noticed by
	// the venue's own 3-minute ping (or not at all when the FIN is lost).
	defaultPingInterval = 30 * time.Second
	// defaultPongWait is the deadline for the pong of one of OUR pings. A peer that does not
	// answer in this window is closed and counted as a pong error.
	defaultPongWait = 10 * time.Second
	// defaultReadIdle is the longest the transport allows a socket to stay silent. It is a
	// cap, not a policy: a venue allowance longer than this still loses to the client
	// heartbeat, and a shorter configured idle keeps its stricter value.
	defaultReadIdle     = 75 * time.Second
	tlsSessionCacheSize = 32
)

const defaultRenewalInterval = 23 * time.Hour

// ErrClosed, ErrNotConnected and ErrHandlerRequired name connection-state failures.
var (
	ErrClosed          = errors.New("binancews: connection closed")
	ErrNotConnected    = errors.New("binancews: connection not established")
	ErrHandlerRequired = errors.New("binancews: handler required")
	// ErrPongTimeout names a peer that did not answer our ping within the pong deadline.
	ErrPongTimeout = errors.New("binancews: pong timeout")
	// ErrEdgeBanned means every dial candidate for the target is inside the edge breaker's
	// 5-minute ban. Redialing none of them is the point.
	ErrEdgeBanned = errors.New("binancews: every edge is temporarily banned")
)

// WHO closed the socket decides what the close MEANS. A renewal or an explicit shutdown is ours;
// counting either as an exchange fault is how "the exchange failed" gets asserted without proof.
const (
	InitiatorRemote        = "remote"
	InitiatorLocalShutdown = "local_shutdown"
	InitiatorLocalRenewal  = "local_renewal"
	// InitiatorLocalHeartbeat is a close WE decided on because the peer stopped answering our
	// ping. It is evidence about the edge, unlike a local renewal.
	InitiatorLocalHeartbeat = "local_heartbeat"
)

// CloseEvidence is what the transport retained about why a connection ended. Code is zero when the
// peer never sent a close frame — which is itself the fact worth recording: 1006 is synthesized
// locally and proves nothing about the venue.
type CloseEvidence struct {
	Code      int
	Reason    string
	Initiator string
	// DialAge is how long the connection had been established when it ended. It separates a
	// venue that drops a long-lived socket from a network that cannot keep one.
	DialAge time.Duration
	// Streams is how many streams the closed connection carried. The failure rate the owner
	// needs is per stream, not per connection.
	Streams int
	// SisterLastFrameAge is stamped by the partitioned owner: the age of the freshest sibling
	// partition's last frame. Zero means no sister (or none observed).
	SisterLastFrameAge time.Duration
	// Component names the owner of this socket ("trade", "kline", "spot"). A close is only
	// attributable when the log says which transport lost it.
	Component string
	// RemoteAddr is the peer address the socket was actually dialed to (IP:port), so a close
	// can be assigned to an edge without a packet capture.
	RemoteAddr string
	// LastFrameAge is how long THIS socket had been silent when it ended. It separates a peer
	// close on a live stream from a half-open socket the read deadline caught.
	LastFrameAge time.Duration
	// Pings and PongErrors count venue pings answered and pong writes that failed. A silent
	// socket with pong errors names the write path; a silent socket with zero pings names the
	// read path.
	Pings      int64
	PongErrors int64
}

// Handler receives the `data` object of one combined-stream frame. It runs on
// the connection's single reader goroutine; handlers must not block on another
// frame or call Close on their own connection.
type Handler func(data []byte)

type envelope struct {
	Stream string          `json:"stream"`
	Data   json.RawMessage `json:"data"`
	ID     *int64          `json:"id,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
	} `json:"error,omitempty"`
}

// Connection is one Binance WebSocket connection. Reconnection is owned by the
// caller, which receives the terminal error through Errors and decides when to
// dial a replacement.
type Connection struct {
	ID      int
	BaseURL string

	// route is the venue's stream-class prefix: /public, /market or /private.
	// Empty keeps the legacy unrouted path, which Binance USD-M no longer serves
	// for market-class streams.
	route string

	// readIdle bounds one silent read. Zero uses the transport's 75 s bound; a positive value
	// is honored only when stricter than that bound.
	readIdle time.Duration

	// pingInterval/pongWait drive the client heartbeat. Zero uses the defaults (30 s / 10 s).
	pingInterval time.Duration
	pongWait     time.Duration
	// awaitingPong is set when a ping is armed and cleared when its pong arrives or data
	// received after the ping was written settles the deadline. The deadline itself is owned by
	// pongTimer, not by the read deadline; readLoop renews the idle deadline on any frame.
	awaitingPong atomic.Bool
	// pongMu serializes the pong timer against its handler and its own callback. pongGen makes
	// a timer that already fired unable to decide for a newer ping.
	pongMu    sync.Mutex
	pongTimer *time.Timer
	pongGen   uint64
	// pingSentAt is when the outstanding ping was ARMED. The pong handler turns it into the round
	// trip the health report reads. Guarded by pongMu.
	pingSentAt time.Time
	// pingWritten is set once WriteControl(ping) returned and pingDataSeq snapshots the data
	// frames read up to that instant. Only frames with a newer sequence settle the deadline;
	// frames received before the ping reached the wire cannot disarm it. Guarded by pongMu.
	pingWritten bool
	pingDataSeq uint64

	// handlerLatency is the data-handler p99 bucket evidence; the control frames never touch it.
	handlerLatency handlerHistogram
	// pongRTT keeps the newest pong round trips, one per heartbeat.
	pongRTT pongRTTRing
	// observer receives optional per-connection latency/heartbeat samples for Prometheus.
	observer Observer
	// pongBusyMaxNanos is the longest data-handler slice that overlapped an outstanding ping.
	// The reader is single-threaded, so any handler work during the ping wait is read-loop lag
	// that delayed pong processing; the maximum is the honest upper bound observed.
	pongBusyMaxNanos atomic.Int64

	// edgeBreaker, when set, removes a flapping peer IP from the dial rotation and records
	// short-lived closes. onEdgeBan reports each newly armed breaker to the owner's metric.
	edgeBreaker *EdgeBreaker
	onEdgeBan   func()

	// RenewalInterval closes this connection after the configured lifetime. A
	// non-positive value disables scheduled renewal.
	RenewalInterval time.Duration

	dialer *websocket.Dialer

	// pinnedEdges are optional host:port endpoints tried before the venue's
	// DNS. A resolver answer that lands on a flapping edge would otherwise pin
	// every reconnect to it. Empty means plain DNS.
	pinnedEdges []string
	edgeCursor  atomic.Uint64

	ctx    context.Context
	cancel context.CancelFunc

	connMu    sync.RWMutex
	conn      *websocket.Conn
	connected atomic.Bool
	closed    atomic.Bool
	closeOnce sync.Once

	writeMu sync.Mutex
	nextID  atomic.Int64

	handlersMu sync.RWMutex
	handlers   map[string]Handler

	lastMessageAt atomic.Int64
	// lastDataSeq counts data frames read by readLoop; the pong timer snapshots it after a ping
	// is written so only frames arriving after the write count as read-path evidence.
	lastDataSeq atomic.Uint64
	// dialedAtMs is when the socket was established; the evidence reports its age at close.
	dialedAtMs atomic.Int64
	// streams is the number of streams the connection carried, fixed at Connect.
	streams atomic.Int32

	// component names the owner of this socket; it is retained in the close evidence.
	component string
	// remoteAddr is the peer actually dialed (IP:port), retained at Connect.
	remoteAddr atomic.Value // string
	// pings/pongErrors count venue pings and failed pong writes for the close evidence.
	pings      atomic.Int64
	pongErrors atomic.Int64

	done  chan struct{}
	errCh chan error
	wg    sync.WaitGroup

	// The evidence survives the close: nothing retained it before, and the terminal error was
	// dropped when the channel was full, so a 1006 could not be attributed.
	evidenceMu sync.Mutex
	evidence   CloseEvidence
	lastErrMu  sync.Mutex
	lastErr    error
	dropped    atomic.Int64
}

// Option adjusts a connection before it dials.
type Option func(*Connection)

// Observer receives per-connection latency and heartbeat samples. Nil fields are ignored. The
// owning adapter binds partition/scope labels in the closures, so no label is invented here.
type Observer struct {
	// HandlerDuration is called after every registered DATA handler (control frames excluded).
	HandlerDuration func(time.Duration)
	// PongRTT is called with the round trip from arming our ping to receiving its pong.
	PongRTT func(time.Duration)
	// PongProcessingDelay is the read-loop lag observed when that pong arrived: the longest
	// data-handler slice that overlapped the outstanding ping (zero when none did). It
	// separates a slow handler from a slow network when PongRTT is high.
	PongProcessingDelay func(time.Duration)
	// PingOutstanding reports whether a ping is currently awaiting its pong.
	PingOutstanding func(bool)
}

// WithObserver installs the optional latency/heartbeat observer.
func WithObserver(o Observer) Option {
	return func(c *Connection) { c.observer = o }
}

// WithReadIdle sets the idle read deadline. Zero uses the transport's 75 s bound; a longer
// venue allowance is capped by that bound so the client heartbeat always has the final say.
func WithReadIdle(idle time.Duration) Option {
	return func(c *Connection) { c.readIdle = idle }
}

// WithHeartbeat overrides the client ping cadence and the pong deadline. Zero values keep the
// defaults. Exposed for tests and for venues with a different documented cadence.
func WithHeartbeat(ping, pongWait time.Duration) Option {
	return func(c *Connection) {
		if ping > 0 {
			c.pingInterval = ping
		}
		if pongWait > 0 {
			c.pongWait = pongWait
		}
	}
}

// WithEdgeBreaker shares a per-IP circuit breaker with this connection. Every connection of a
// client should receive the same instance so a flapping edge is skipped by the whole fleet.
func WithEdgeBreaker(breaker *EdgeBreaker) Option {
	return func(c *Connection) { c.edgeBreaker = breaker }
}

// WithEdgeBanObserver reports each newly armed edge ban (not each skipped dial), keeping the
// metric low-cardinality: no IP label is ever attached.
func WithEdgeBanObserver(observe func()) Option {
	return func(c *Connection) { c.onEdgeBan = observe }
}

// WithComponent labels the socket's owner so a close is attributable by transport.
func WithComponent(name string) Option {
	return func(c *Connection) { c.component = strings.TrimSpace(name) }
}

// WithRoute selects the venue's stream-class prefix, such as /market for kline
// streams. An empty route keeps the legacy path.
func WithRoute(route string) Option {
	return func(c *Connection) {
		route = strings.TrimSpace(route)
		route = strings.TrimSuffix(route, "/")
		if route != "" && !strings.HasPrefix(route, "/") {
			route = "/" + route
		}
		c.route = route
	}
}

// WithPinnedEdges pins the TCP dial to these host:port endpoints, in rotation,
// before falling back to the URL host. The TLS SNI and Host header remain the
// URL's, so the venue's certificate still matches.
func WithPinnedEdges(edges []string) Option {
	return func(c *Connection) {
		c.pinnedEdges = c.pinnedEdges[:0]
		for _, edge := range edges {
			if edge = strings.TrimSpace(edge); edge != "" {
				c.pinnedEdges = append(c.pinnedEdges, edge)
			}
		}
	}
}

// NewConnection creates one combined-stream connection; Connect dials it and installs handlers.
func NewConnection(id int, baseURL string, opts ...Option) *Connection {
	ctx, cancel := context.WithCancel(context.Background())
	conn := &Connection{
		ID:              id,
		BaseURL:         baseURL,
		RenewalInterval: defaultRenewalInterval,
		dialer: &websocket.Dialer{
			ReadBufferSize:   ReadBufferSize,
			WriteBufferSize:  WriteBufferSize,
			HandshakeTimeout: handshakeWait,
			TLSClientConfig: &tls.Config{
				MinVersion:         tls.VersionTLS12,
				ClientSessionCache: tls.NewLRUClientSessionCache(tlsSessionCacheSize),
			},
		},
		ctx:      ctx,
		cancel:   cancel,
		handlers: make(map[string]Handler),
		done:     make(chan struct{}),
		errCh:    make(chan error, 1),
	}
	for _, opt := range opts {
		opt(conn)
	}
	// The dial is always owned by the connection: it bounds the TCP connect, applies the
	// keepalive policy and filters banned edges. It is not conditional on pinned edges.
	conn.dialer.NetDialContext = conn.dialContext
	return conn
}

// extendReadDeadline pushes the idle deadline forward when one is configured.
func (c *Connection) extendReadDeadline(conn *websocket.Conn) {
	_ = conn.SetReadDeadline(time.Now().Add(c.effectiveReadIdle()))
}

// stopPongTimer cancels the outstanding pong deadline and disarms the flag. The idle deadline
// is untouched: the two bounds are independent by construction.
func (c *Connection) stopPongTimer() {
	c.pongMu.Lock()
	active := c.awaitingPong.Load()
	if c.pongTimer != nil {
		c.pongTimer.Stop()
		c.pongTimer = nil
	}
	c.awaitingPong.Store(false)
	c.pingSentAt = time.Time{}
	c.pingWritten = false
	c.pingDataSeq = 0
	if active {
		c.notifyPingOutstanding(false)
	}
	c.pongMu.Unlock()
}

// markPingWritten snapshots the data-frame sequence after WriteControl(Ping) returned, so the
// pong deadline can distinguish frames read after the ping from ones that raced its arming.
func (c *Connection) markPingWritten() {
	c.pongMu.Lock()
	if c.awaitingPong.Load() && c.pongTimer != nil {
		c.pingWritten = true
		c.pingDataSeq = c.lastDataSeq.Load()
	}
	c.pongMu.Unlock()
}

// armPongTimer starts the pong deadline for the ping about to be written. Arm BEFORE the write:
// a fast pong must be able to cancel this deadline instead of racing a re-arm that outlives it.
func (c *Connection) armPongTimer(wait time.Duration) {
	c.pongMu.Lock()
	if c.pongTimer != nil {
		c.pongTimer.Stop()
	}
	c.pongGen++
	gen := c.pongGen
	c.awaitingPong.Store(true)
	c.pingSentAt = time.Now()
	c.pingWritten = false
	c.pingDataSeq = 0
	c.pongBusyMaxNanos.Store(0)
	c.pongTimer = time.AfterFunc(wait, func() {
		c.pongMu.Lock()
		stale := c.pongGen != gen || !c.awaitingPong.Load()
		if !stale {
			// Data received AFTER the ping was written proves the read path is alive. Binance
			// documents no obligation to answer client pings, so a missing pong while frames
			// arrive is not a dead peer; disarm the deadline and let the next heartbeat probe
			// again. Frames read before the write completed cannot settle this ping.
			if c.pingWritten && c.lastDataSeq.Load() > c.pingDataSeq {
				c.awaitingPong.Store(false)
				c.pingSentAt = time.Time{}
				c.pingWritten = false
				c.pingDataSeq = 0
				c.pongTimer = nil
				c.notifyPingOutstanding(false)
				c.pongMu.Unlock()
				return
			}
			// Consume the deadline here so the read loop cannot count it twice.
			c.awaitingPong.Store(false)
			c.pingWritten = false
			c.pingDataSeq = 0
			c.notifyPingOutstanding(false)
		}
		c.pongMu.Unlock()
		if stale {
			return
		}
		c.pongErrors.Add(1)
		c.stopWith(InitiatorLocalHeartbeat, fmt.Errorf("%w: no pong within %s", ErrPongTimeout, wait))
	})
	// Notify under the same lock that armed the generation, so a concurrent close/pong cannot
	// interleave and leave the gauge reporting the opposite of awaitingPong.
	c.notifyPingOutstanding(true)
	c.pongMu.Unlock()
}

func (c *Connection) notifyPingOutstanding(active bool) {
	if c.observer.PingOutstanding != nil {
		c.observer.PingOutstanding(active)
	}
}

// recordPongBusy raises the max data-handler slice overlapping the outstanding ping.
func (c *Connection) recordPongBusy(d time.Duration) {
	for {
		current := c.pongBusyMaxNanos.Load()
		if int64(d) <= current {
			return
		}
		if c.pongBusyMaxNanos.CompareAndSwap(current, int64(d)) {
			return
		}
	}
}

// pongOverlap returns the part of one data-handler slice that overlapped the outstanding ping:
// the read-loop lag that could have delayed pong processing.
func (c *Connection) pongOverlap(start time.Time) time.Duration {
	if !c.awaitingPong.Load() {
		return 0
	}
	c.pongMu.Lock()
	armed := c.pingSentAt
	c.pongMu.Unlock()
	if armed.IsZero() {
		return 0
	}
	if armed.After(start) {
		return time.Since(armed)
	}
	return time.Since(start)
}

// effectiveReadIdle resolves the configured idle deadline against the transport bound.
func (c *Connection) effectiveReadIdle() time.Duration {
	if c.readIdle <= 0 || c.readIdle > defaultReadIdle {
		return defaultReadIdle
	}
	return c.readIdle
}

// newSocketDialer is the single TCP dial policy for every connection: a bounded connect and a
// keepalive that detects a blackholed peer in ~30 s instead of the kernel default (~2 h).
func newSocketDialer() *net.Dialer {
	return &net.Dialer{
		Timeout: dialWait,
		KeepAliveConfig: net.KeepAliveConfig{
			Enable:   true,
			Idle:     15 * time.Second,
			Interval: 5 * time.Second,
			Count:    3,
		},
		// TCP_USER_TIMEOUT bounds the kernel's retransmit window on Linux. The hook runs after
		// connect and before any write; a non-Linux build keeps the same dialer with a no-op.
		Control: func(_, _ string, raw syscall.RawConn) error {
			return applyTCPUserTimeout(raw)
		},
	}
}

// closeHandshakeResponse releases the HTTP response that gorilla returns with every
// websocket handshake. It is non-nil on success and on ErrBadHandshake, and the library
// never closes it, so both paths own a body that must be released.
func closeHandshakeResponse(resp *http.Response) {
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
}

// dialContext resolves and rotates the candidate addresses, filters banned edges, and dials
// each with the bounded/keepalive policy. Pinned edges are tried first; the URL host's DNS
// answers follow, so a dead or banned pin never disables the connection. The rotation starts at
// the connection id so partitions fan out instead of all taking the first address.
func (c *Connection) dialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	targets := c.dialTargets(ctx, addr)
	if len(targets) == 0 {
		return nil, fmt.Errorf("%w: %s", ErrEdgeBanned, addr)
	}
	start := 0
	if c.ID != 0 {
		start = c.ID % len(targets)
	}
	offset := (c.edgeCursor.Add(1) - 1) % uint64(len(targets))
	dialer := newSocketDialer()
	var lastErr error
	for i := 0; i < len(targets); i++ {
		target := targets[(start+int(offset)+i)%len(targets)] //nolint:gosec // G115: offset is bounded by % len(targets) before conversion.
		conn, err := dialer.DialContext(ctx, network, target)
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	return nil, lastErr
}

// dialTargets builds the deduplicated candidate list: pinned edges (when configured), then the
// URL host — as a literal IP or as every DNS answer. Banned addresses are removed AFTER the
// list is built so rotation never re-admits them.
func (c *Connection) dialTargets(ctx context.Context, addr string) []string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		// The raw address still goes through the ban filter: returning early here let a
		// banned edge be redialed whenever the target had no parseable port.
		return c.filterDialTargets([]string{addr})
	}
	targets := make([]string, 0, len(c.pinnedEdges)+4)
	seen := make(map[string]struct{}, cap(targets))
	add := func(target string) {
		if _, exists := seen[target]; exists {
			return
		}
		seen[target] = struct{}{}
		targets = append(targets, target)
	}

	for _, edge := range c.pinnedEdges {
		edgeHost, edgePort, splitErr := net.SplitHostPort(edge)
		if splitErr != nil {
			edgeHost, edgePort = edge, port
		}
		add(net.JoinHostPort(edgeHost, edgePort))
	}

	if ip := net.ParseIP(host); ip != nil {
		add(net.JoinHostPort(host, port))
	} else if answers, lookupErr := net.DefaultResolver.LookupIPAddr(ctx, host); lookupErr == nil {
		// Resolve explicitly so rotation happens across ADDRESSES, not just across hosts the
		// resolver happens to order first. DNS rotation is what makes a ban usable.
		for _, answer := range answers {
			add(net.JoinHostPort(answer.String(), port))
		}
	} else {
		// Resolution failed: let the standard dialer report its own error instead of hiding
		// the address behind a synthetic one.
		add(addr)
	}
	return c.filterDialTargets(targets)
}

// filterDialTargets removes addresses inside an active edge ban. Returning an empty list is
// meaningful: the caller refuses to dial rather than redialing the banned edge.
func (c *Connection) filterDialTargets(targets []string) []string {
	if c.edgeBreaker == nil || len(targets) == 0 {
		return targets
	}
	kept := targets[:0]
	for _, target := range targets {
		host, _, err := net.SplitHostPort(target)
		if err != nil {
			host = target
		}
		if c.edgeBreaker.Banned(host) {
			continue
		}
		kept = append(kept, target)
	}
	return kept
}

// Connect dials a combined-stream URL and installs every handler before the
// reader starts. Installing handlers first closes the window in which the venue
// could deliver a frame that has no route yet.
func (c *Connection) Connect(ctx context.Context, handlers map[string]Handler) error {
	if c.closed.Load() {
		return ErrClosed
	}
	if c.connected.Load() {
		return nil
	}

	c.handlersMu.Lock()
	for stream, handler := range handlers {
		if handler == nil {
			c.handlersMu.Unlock()
			return fmt.Errorf("%w for stream %s", ErrHandlerRequired, stream)
		}
		c.handlers[stream] = handler
	}
	c.handlersMu.Unlock()

	c.handlersMu.RLock()
	streamCount := len(c.handlers)
	c.handlersMu.RUnlock()

	target, err := c.urlFor(handlers)
	if err != nil {
		return err
	}
	conn, resp, err := c.dialer.DialContext(ctx, target, nil)
	closeHandshakeResponse(resp)
	if err != nil {
		return fmt.Errorf("binancews: dial %s: %w", target, err)
	}

	conn.SetReadLimit(readLimit)
	c.extendReadDeadline(conn)
	conn.SetPingHandler(func(payload string) error {
		c.pings.Add(1)
		c.extendReadDeadline(conn)
		if err := conn.WriteControl(websocket.PongMessage, []byte(payload), time.Now().Add(writeWait)); err != nil {
			c.pongErrors.Add(1)
			return err
		}
		return nil
	})
	conn.SetPongHandler(func(string) error {
		// Our ping was answered: record the round trip, cancel its OWN deadline and restore the
		// idle bound. Measurement and disarm share one lock so the timer cannot decide the ping
		// between them.
		c.handlePong()
		c.extendReadDeadline(conn)
		return nil
	})

	c.connMu.Lock()
	if c.closed.Load() {
		c.connMu.Unlock()
		_ = conn.Close()
		return ErrClosed
	}
	c.conn = conn
	c.connected.Store(true)
	if remote := conn.UnderlyingConn().RemoteAddr(); remote != nil {
		c.remoteAddr.Store(remote.String())
	}
	nowMs := time.Now().UnixMilli()
	c.lastMessageAt.Store(nowMs)
	c.dialedAtMs.Store(nowMs)
	// The stream count is bounded by maxStreamsPerConnection (URL budget), far below MaxInt32.
	c.streams.Store(int32(streamCount)) //nolint:gosec // G115: bounded by maxStreamsPerConnection.
	c.connMu.Unlock()

	c.wg.Add(1)
	go c.readLoop()

	// The heartbeat is owned by the transport: the venue documents no client-side ping for
	// futures, and a half-open socket otherwise waits for the venue's own 3-minute window.
	c.wg.Add(1)
	go c.heartbeatLoop()

	if c.RenewalInterval > 0 {
		c.wg.Add(1)
		go c.renewalLoop(c.RenewalInterval)
	}
	return nil
}

func (c *Connection) urlFor(handlers map[string]Handler) (string, error) {
	if c.BaseURL == "" {
		return "", errors.New("binancews: empty base URL")
	}
	base := c.BaseURL + c.route
	if len(handlers) == 0 {
		return base + "/ws", nil
	}
	streams := make([]string, 0, len(handlers))
	for stream := range handlers {
		streams = append(streams, stream)
	}
	// Map iteration is deliberately not part of the protocol contract; the
	// adapter supplies stream names that are order-independent to the venue.
	return base + "/stream?streams=" + joinStreams(streams), nil
}

func joinStreams(streams []string) string {
	out := ""
	for i, stream := range streams {
		if i > 0 {
			out += "/"
		}
		out += encodeStreamName(stream)
	}
	return out
}

// encodeStreamName percent-encodes the stream name for the combined-stream query. The
// venue publishes symbols that are not ASCII (measured 2026-11-24: 币安人生USDT), and a raw
// UTF-8 request target is not valid; the "@" stays literal because it is the documented
// symbol/channel separator, and the venue decodes each name after splitting on "/".
func encodeStreamName(stream string) string {
	return strings.ReplaceAll(url.QueryEscape(stream), "%40", "@")
}

// Subscribe registers a handler before asking the venue to add the stream, then
// updates the subscription on the live socket.
func (c *Connection) Subscribe(ctx context.Context, stream string, handler Handler) error {
	if handler == nil {
		return ErrHandlerRequired
	}
	if c.closed.Load() || !c.connected.Load() {
		return ErrNotConnected
	}

	c.handlersMu.Lock()
	c.handlers[stream] = handler
	c.handlersMu.Unlock()

	if err := c.send(ctx, "SUBSCRIBE", stream); err != nil {
		c.handlersMu.Lock()
		delete(c.handlers, stream)
		c.handlersMu.Unlock()
		return err
	}
	return nil
}

// Unsubscribe removes a stream handler without sending a SUBSCRIBE frame.
func (c *Connection) Unsubscribe(ctx context.Context, stream string) error {
	c.handlersMu.Lock()
	delete(c.handlers, stream)
	c.handlersMu.Unlock()
	if c.closed.Load() || !c.connected.Load() {
		return nil
	}
	return c.send(ctx, "UNSUBSCRIBE", stream)
}

func (c *Connection) send(ctx context.Context, method, stream string) error {
	c.connMu.RLock()
	conn := c.conn
	c.connMu.RUnlock()
	if conn == nil {
		return ErrNotConnected
	}
	request := struct {
		Method string   `json:"method"`
		Params []string `json:"params"`
		ID     int64    `json:"id"`
	}{
		Method: method,
		Params: []string{stream},
		ID:     c.nextID.Add(1),
	}
	payload, err := json.Marshal(request)
	if err != nil {
		return err
	}

	done := make(chan error, 1)
	go func() {
		c.writeMu.Lock()
		defer c.writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
		done <- conn.WriteMessage(websocket.TextMessage, payload)
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.ctx.Done():
		return ErrClosed
	case err := <-done:
		return err
	}
}

func (c *Connection) readLoop() {
	defer c.wg.Done()
	for {
		_, payload, err := c.conn.ReadMessage()
		if err != nil {
			// A pong failure is decided by pongTimer, never by this loop: the idle bound and
			// the pong bound are separate, so a read timeout here is a silent peer.
			c.stopWith(InitiatorRemote, fmt.Errorf("binancews: read: %w", err))
			return
		}
		// Any inbound frame proves the read path is alive. The pong timer decides a peer that
		// stops answering OUR ping when no data arrives; it must not let an outstanding pong
		// stop data from renewing the idle deadline.
		c.extendReadDeadline(c.conn)
		c.lastDataSeq.Add(1)
		c.lastMessageAt.Store(time.Now().UnixMilli())
		c.dispatch(payload)
	}
}

// heartbeatLoop pings the venue on a fixed cadence and arms an INDEPENDENT pong deadline.
// The idle deadline proves only that bytes arrive; the pong timer convicts a peer that stops
// answering our writes unless data read after the ping was written shows the read path alive.
// Keeping the bounds separate stops a busy but unanswered peer from waiting out the idle bound.
func (c *Connection) heartbeatLoop() {
	defer c.wg.Done()
	interval := c.pingInterval
	if interval <= 0 {
		interval = defaultPingInterval
	}
	wait := c.pongWait
	if wait <= 0 {
		wait = defaultPongWait
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return
		case <-ticker.C:
			// A ping is already outstanding; its timer owns the verdict. Re-arming here would
			// extend the grace on every tick and never close the peer.
			if c.awaitingPong.Load() {
				continue
			}
			c.connMu.RLock()
			conn := c.conn
			c.connMu.RUnlock()
			if conn == nil {
				continue
			}
			c.armPongTimer(wait)
			if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeWait)); err != nil {
				c.stopPongTimer()
				c.pongErrors.Add(1)
				c.stopWith(InitiatorLocalHeartbeat, fmt.Errorf("%w: ping write: %w", ErrPongTimeout, err))
				return
			}
			c.markPingWritten()
		}
	}
}

// rawEvent is the minimal shape needed to route a frame from a socket that was
// dialed without a combined-stream URL and subscribed later. Binance sends
// those frames unwrapped: there is no `stream` field to route by.
type rawEvent struct {
	Event  string `json:"e"`
	Symbol string `json:"s"`
	Kline  *struct {
		Interval string `json:"i"`
	} `json:"k"`
}

func (c *Connection) dispatch(payload []byte) {
	var frame envelope
	if err := json.Unmarshal(payload, &frame); err != nil {
		c.report(fmt.Errorf("binancews: malformed frame: %w", err))
		return
	}
	if frame.Stream == "" {
		if frame.Error != nil {
			c.report(fmt.Errorf("binancews: venue error %d: %s", frame.Error.Code, frame.Error.Msg))
			return
		}
		c.dispatchRaw(payload)
		return
	}

	c.dispatchTo(frame.Stream, frame.Data)
}

// dispatchRaw routes an unwrapped event to the handler registered for its
// stream name. The dynamic-subscribe path opens a plain `/ws` socket, so every
// event arrives as a raw payload; dropping it because it lacks `stream` makes
// the connection look healthy while no trade ever reaches the aggregator.
func (c *Connection) dispatchRaw(payload []byte) {
	var event rawEvent
	if err := json.Unmarshal(payload, &event); err != nil || event.Symbol == "" {
		return
	}

	var stream string
	switch event.Event {
	case "aggTrade":
		stream = strings.ToLower(event.Symbol) + "@aggTrade"
	case "trade":
		stream = strings.ToLower(event.Symbol) + "@trade"
	case "kline":
		if event.Kline == nil {
			return
		}
		stream = strings.ToLower(event.Symbol) + "@kline_" + event.Kline.Interval
	default:
		return
	}
	c.dispatchTo(stream, payload)
}

func (c *Connection) dispatchTo(stream string, data []byte) {
	c.handlersMu.RLock()
	handler := c.handlers[stream]
	c.handlersMu.RUnlock()
	if handler == nil {
		return
	}
	// The measurement wraps ONLY the registered data handler. Gorilla handles ping/pong frames
	// inside ReadMessage, before this point, so control frames never enter the histogram.
	start := time.Now()
	defer func() {
		elapsed := time.Since(start)
		c.handlerLatency.record(elapsed)
		if c.observer.HandlerDuration != nil {
			c.observer.HandlerDuration(elapsed)
		}
		if overlap := c.pongOverlap(start); overlap > 0 {
			c.recordPongBusy(overlap)
		}
		if recovered := recover(); recovered != nil {
			c.report(fmt.Errorf("binancews: handler panic on %s: %v", stream, recovered))
		}
	}()
	handler(data)
}

// handlePong turns the outstanding ping's arming instant into one round-trip sample and disarms
// its deadline in the same critical section. A pong with no ping outstanding (a stray or
// unsolicited control frame) is not an RTT measurement.
func (c *Connection) handlePong() {
	c.pongMu.Lock()
	wasAwaiting := c.awaitingPong.Load()
	var rtt time.Duration
	if wasAwaiting && !c.pingSentAt.IsZero() {
		rtt = time.Since(c.pingSentAt)
	}
	if c.pongTimer != nil {
		c.pongTimer.Stop()
		c.pongTimer = nil
	}
	c.awaitingPong.Store(false)
	c.pingSentAt = time.Time{}
	var busy time.Duration
	if wasAwaiting {
		// Swap the read-loop lag and publish the gauge disarm under the same lock that guards
		// the ping generation, so a concurrent heartbeat arm cannot interleave between them.
		busy = time.Duration(c.pongBusyMaxNanos.Swap(0))
		c.notifyPingOutstanding(false)
	}
	c.pongMu.Unlock()
	if !wasAwaiting {
		return
	}
	if c.observer.PongProcessingDelay != nil {
		c.observer.PongProcessingDelay(busy)
	}
	if rtt > 0 {
		c.pongRTT.record(rtt)
		if c.observer.PongRTT != nil {
			c.observer.PongRTT(rtt)
		}
	}
}

// HandlerP99BucketMs reports the upper bound (ms) of the p99 data-handler duration bucket; zero
// before the first frame is handled.
func (c *Connection) HandlerP99BucketMs() int64 { return c.handlerLatency.p99BucketMs() }

// PongRTTP99Ms reports the p99 pong round trip (ms) over the bounded ring; zero before the first
// answered ping.
func (c *Connection) PongRTTP99Ms() int64 { return c.pongRTT.p99Ms() }

func (c *Connection) renewalLoop(interval time.Duration) {
	defer c.wg.Done()
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-c.ctx.Done():
		return
	case <-timer.C:
		c.stopWith(InitiatorLocalRenewal, errors.New("binancews: scheduled connection renewal"))
	}
}

// report records the terminal error and hands it to the watcher.
//
// The retained copy is not decoration: the channel holds ONE error, and a second one used to be
// discarded in silence, leaving a reconnect with no cause.
func (c *Connection) report(err error) {
	if err == nil {
		return
	}
	c.lastErrMu.Lock()
	c.lastErr = err
	c.lastErrMu.Unlock()
	select {
	case c.errCh <- err:
	default:
		c.dropped.Add(1)
	}
}

// CloseEvidence reports why the connection ended. Zero before it stops.
func (c *Connection) CloseEvidence() CloseEvidence {
	c.evidenceMu.Lock()
	defer c.evidenceMu.Unlock()
	return c.evidence
}

// SetSisterLastFrameAge stamps the partition's sibling health into the retained evidence. The
// transport cannot know its siblings; the partitioned owner is the only one that can.
func (c *Connection) SetSisterLastFrameAge(age time.Duration) {
	c.evidenceMu.Lock()
	c.evidence.SisterLastFrameAge = age
	c.evidenceMu.Unlock()
}

// TerminalError reports the last error the connection produced, retained even when the watcher
// channel was full.
func (c *Connection) TerminalError() error {
	c.lastErrMu.Lock()
	defer c.lastErrMu.Unlock()
	return c.lastErr
}

// DroppedReports counts terminal errors that did not reach the watcher channel.
func (c *Connection) DroppedReports() int64 { return c.dropped.Load() }

// closeCodeOf extracts the venue's close code, when the error carries one.
func closeCodeOf(err error) (int, string) {
	var closeErr *websocket.CloseError
	if errors.As(err, &closeErr) {
		return closeErr.Code, closeErr.Text
	}
	return 0, ""
}

// stopWith records the evidence BEFORE closing the socket: the close that follows must not erase
// the code the venue already sent.
func (c *Connection) stopWith(initiator string, err error) {
	c.closeOnce.Do(func() {
		// The pong deadline must not fire after the close: it would count a pong error the
		// evidence already snapshotted.
		c.stopPongTimer()
		code, reason := closeCodeOf(err)
		dialAge := time.Duration(0)
		if dialedAt := c.dialedAtMs.Load(); dialedAt > 0 {
			dialAge = time.Since(time.UnixMilli(dialedAt))
		}
		lastFrameAge := time.Duration(0)
		if last := c.lastMessageAt.Load(); last > 0 {
			lastFrameAge = time.Since(time.UnixMilli(last))
		}
		remoteAddr, _ := c.remoteAddr.Load().(string)
		c.evidenceMu.Lock()
		c.evidence = CloseEvidence{
			Code:         code,
			Reason:       reason,
			Initiator:    initiator,
			DialAge:      dialAge,
			Streams:      int(c.streams.Load()),
			Component:    c.component,
			RemoteAddr:   remoteAddr,
			LastFrameAge: lastFrameAge,
			Pings:        c.pings.Load(),
			PongErrors:   c.pongErrors.Load(),
		}
		c.evidenceMu.Unlock()
		// Short-lived peer closes and unanswered pongs are evidence about the EDGE. A local
		// shutdown/renewal is our own decision and must never feed the breaker.
		if c.edgeBreaker != nil && (initiator == InitiatorRemote || initiator == InitiatorLocalHeartbeat) {
			if host, _, splitErr := net.SplitHostPort(remoteAddr); splitErr == nil {
				if c.edgeBreaker.recordShortClose(host, dialAge, time.Now()) && c.onEdgeBan != nil {
					c.onEdgeBan()
				}
			}
		}
		c.connected.Store(false)
		c.closed.Store(true)
		c.cancel()
		c.connMu.Lock()
		conn := c.conn
		c.connMu.Unlock()
		if conn != nil {
			_ = conn.Close()
		}
		if err != nil {
			c.report(err)
		}
		close(c.done)
	})
}

// Close stops the reader and waits for every connection goroutine to exit.
func (c *Connection) Close() error {
	c.stopWith(InitiatorLocalShutdown, nil)
	c.wg.Wait()
	return nil
}

// Done is closed when the connection stops for any reason.
func (c *Connection) Done() <-chan struct{} {
	return c.done
}

// Errors carries terminal connection errors to the owner.
func (c *Connection) Errors() <-chan error {
	return c.errCh
}

// Healthy reports whether the socket is connected and not closed.
func (c *Connection) Healthy() bool {
	return c.connected.Load() && !c.closed.Load()
}

// LastMessageAt returns when the last frame arrived, or the zero time.
func (c *Connection) LastMessageAt() time.Time {
	ms := c.lastMessageAt.Load()
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}
