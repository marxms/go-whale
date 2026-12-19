package app

import (
	"strings"
	"sync"

	"github.com/marxms/go-whale/internal/market"
)

// seedInFlight is the app-owned registry of symbols whose initial history seed is still
// running. The cold completeness monitor consults it so a seed that started seconds ago is
// not mistaken for a permanent gap and re-enqueued.
type seedInFlight struct {
	mu      sync.Mutex
	entries map[string]int
}

func seedKey(exchange, marketType, symbol string) string {
	return strings.ToUpper(exchange + ":" + marketType + ":" + market.NormalizeSymbol(symbol))
}

// Begin marks one seed as in flight; concurrent seeds for the same symbol are counted.
func (s *seedInFlight) Begin(exchange, marketType, symbol string) {
	if s == nil || symbol == "" {
		return
	}
	key := seedKey(exchange, marketType, symbol)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = make(map[string]int)
	}
	s.entries[key]++
}

// End clears one in-flight seed for the symbol; the mark drops when the last owner ends.
func (s *seedInFlight) End(exchange, marketType, symbol string) {
	if s == nil || symbol == "" {
		return
	}
	key := seedKey(exchange, marketType, symbol)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries[key] <= 1 {
		delete(s.entries, key)
	} else {
		s.entries[key]--
	}
	if len(s.entries) == 0 {
		s.entries = nil
	}
}

func (s *seedInFlight) IsSeeding(exchange, marketType, symbol string) bool {
	if s == nil || symbol == "" {
		return false
	}
	key := seedKey(exchange, marketType, symbol)
	s.mu.Lock()
	n := s.entries[key]
	s.mu.Unlock()
	return n > 0
}
