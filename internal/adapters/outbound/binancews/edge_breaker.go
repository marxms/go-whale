package binancews

import (
	"sync"
	"time"
)

// Edge breaker tuning. A socket that lived less than edgeShortLife and closed without our
// decision is evidence against its EDGE, not against the partition: in production 1.263 of
// 1.337 futures disconnects were a clean peer FIN with no close frame, and 42% of the retained
// closes (36/85) were on sockets younger than 30 s, in sequence on the same partition
// (1.2 s, 1.3 s, 1.4 s...). Two such closes from the same IP within 30 s remove it from the
// dial rotation for 5 minutes, so the reconnect uses another DNS answer instead of hammering
// the edge that just failed.
const (
	edgeShortLife       = 30 * time.Second
	edgeFailureWindow   = 30 * time.Second
	edgeBanDuration     = 5 * time.Minute
	edgeBreakerMaxEdges = 64
)

type edgeRecord struct {
	// firstShortAt is the first short close inside the current window. Zero means none.
	firstShortAt time.Time
	// bannedUntil is when the 5-minute ban ends. Zero means not banned.
	bannedUntil time.Time
	// lastSeen is the last time the edge was observed, used to evict entries without
	// growing the map with every DNS answer the resolver ever returned.
	lastSeen time.Time
}

// EdgeBreaker is a bounded, concurrency-safe per-IP circuit breaker shared by the connections
// of one client. It never stores more than edgeBreakerMaxEdges entries.
type EdgeBreaker struct {
	mu    sync.Mutex
	edges map[string]*edgeRecord
}

// NewEdgeBreaker creates an empty breaker.
func NewEdgeBreaker() *EdgeBreaker {
	return &EdgeBreaker{edges: make(map[string]*edgeRecord)}
}

// Banned reports whether the IP is inside its 5-minute ban right now.
func (b *EdgeBreaker) Banned(ip string) bool {
	return b.bannedAt(ip, time.Now())
}

func (b *EdgeBreaker) bannedAt(ip string, at time.Time) bool {
	if b == nil || ip == "" {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	record := b.edges[ip]
	return record != nil && record.bannedUntil.After(at)
}

// recordShortClose feeds one socket lifetime to the breaker. It returns true only when this
// observation ARMS a new ban, so an observer can count each breaker once. Local shutdown and
// renewal are excluded by the caller: those are our decisions, not evidence about the edge.
func (b *EdgeBreaker) recordShortClose(ip string, dialAge time.Duration, at time.Time) bool {
	if b == nil || ip == "" || dialAge < 0 || dialAge >= edgeShortLife {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.edges == nil {
		b.edges = make(map[string]*edgeRecord)
	}
	b.pruneLocked(at)

	record := b.edges[ip]
	if record == nil {
		record = &edgeRecord{}
		b.admitLocked(ip, record, at)
	}
	record.lastSeen = at

	if record.bannedUntil.After(at) {
		return false // already banned; do not count the same breaker again
	}
	if !record.firstShortAt.IsZero() && at.Sub(record.firstShortAt) < edgeFailureWindow {
		record.bannedUntil = at.Add(edgeBanDuration)
		record.firstShortAt = time.Time{}
		return true
	}
	record.firstShortAt = at
	record.bannedUntil = time.Time{}
	return false
}

// pruneLocked drops entries whose failure window and ban have expired once the map is at its
// cap. It keeps the breaker from becoming a registry of every address ever resolved.
func (b *EdgeBreaker) pruneLocked(at time.Time) {
	if len(b.edges) < edgeBreakerMaxEdges {
		return
	}
	for ip, record := range b.edges {
		if !record.bannedUntil.After(at) && at.Sub(record.lastSeen) > edgeFailureWindow {
			delete(b.edges, ip)
		}
	}
}

// admitLocked inserts a new IP, evicting the least-recently-seen entry when the map is full.
// An active ban is preferred over an idle entry, but the bound wins even if every entry is
// banned: the breaker must never grow without limit.
func (b *EdgeBreaker) admitLocked(ip string, record *edgeRecord, at time.Time) {
	if len(b.edges) < edgeBreakerMaxEdges {
		b.edges[ip] = record
		return
	}
	evict := ""
	var evictSeen time.Time
	for candidate, existing := range b.edges {
		if existing.bannedUntil.After(at) {
			continue
		}
		if evict == "" || existing.lastSeen.Before(evictSeen) {
			evict, evictSeen = candidate, existing.lastSeen
		}
	}
	if evict == "" {
		for candidate, existing := range b.edges {
			if evict == "" || existing.lastSeen.Before(evictSeen) {
				evict, evictSeen = candidate, existing.lastSeen
			}
		}
	}
	delete(b.edges, evict)
	b.edges[ip] = record
}
