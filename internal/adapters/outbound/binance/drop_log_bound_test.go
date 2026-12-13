package binancesdk

import (
	"fmt"
	"testing"

	"github.com/marxms/go-whale/internal/trade"
)

// firstDropLog keeps one line per (reason, symbol, partition) location. The key space is the
// cartesian product of those three, so an unbounded map is a slow leak on a long-lived
// process. The set must cap its size and keep behaving as a once-per-location log.
func TestFirstDropLogIsBounded(t *testing.T) {
	c := &SDKClient{}
	total := dropLogCap * 3
	for i := 0; i < total; i++ {
		c.firstDropLog(trade.DropMalformedFrame, fmt.Sprintf("SYM%05d", i), i%7)
	}

	c.dropLogMu.Lock()
	size := len(c.dropLogged)
	c.dropLogMu.Unlock()

	if size > dropLogCap {
		t.Fatalf("dropLogged size = %d, want at most %d: the map grows without limit", size, dropLogCap)
	}

	// A recent location is still deduplicated...
	last := total - 1
	if c.firstDropLog(trade.DropMalformedFrame, fmt.Sprintf("SYM%05d", last), last%7) {
		t.Fatal("a location already logged was logged again: dedup broke when the set was capped")
	}
	// ...and an evicted one may log again, which is the bounded-eviction contract.
	if !c.firstDropLog(trade.DropMalformedFrame, "SYM00000", 0) {
		t.Fatal("an evicted location must be allowed to log again")
	}
}

// The FIFO ring that backs the eviction must not grow past the cap either.
func TestFirstDropLogOrderRingIsBounded(t *testing.T) {
	c := &SDKClient{}
	for i := 0; i < dropLogCap*3; i++ {
		c.firstDropLog(trade.DropMalformedFrame, fmt.Sprintf("SYM%05d", i), i%7)
	}
	c.dropLogMu.Lock()
	order := len(c.dropLogOrder)
	c.dropLogMu.Unlock()
	if order > dropLogCap {
		t.Fatalf("dropLogOrder length = %d, want at most %d", order, dropLogCap)
	}
}
