package app

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"

	redisstore "github.com/marxms/go-whale/internal/adapters/outbound/redis"
	"github.com/marxms/go-whale/internal/candle"
	"github.com/marxms/go-whale/internal/market"
	"github.com/marxms/go-whale/internal/platform/config"
)

// staticDiscovery is the seam the boot uses to resolve a scope's universe. The test supplies the
// raw venue symbols (deliberately unnormalized) and the ceiling caps them.
type staticDiscovery struct {
	symbols []string
	err     error
	calls   int
}

func (d *staticDiscovery) DiscoverSymbols(context.Context, market.Exchange, market.MarketType, int) ([]string, error) {
	d.calls++
	return d.symbols, d.err
}

func newSubscribeTestStore(t *testing.T) *redisstore.RedisStore {
	t.Helper()
	mr := miniredis.RunT(t)
	store, err := redisstore.NewRedisStore(t.Context(), config.Config{
		RedisAddr:          mr.Addr(),
		RedisPoolSize:      4,
		RedisDialTimeoutS:  1,
		RedisReadTimeoutS:  1,
		RedisWriteTimeoutS: 1,
		RedisPoolTimeoutS:  1,
		RedisMaxRetries:    1,
	}, 10, candle.NewTimeframeRegistry([]string{"1h"}))
	if err != nil {
		t.Fatalf("NewRedisStore: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

// TestResolveScopeSymbolsArmsTheFleetBeforeRegistration pins the boot admission contract with a
// real store: the finalized, hard-capped symbol list is installed as the scope's fleet BEFORE the
// caller registers anything, so a symbol outside the ceiling can never enter active_symbols.
//
// The production failure this prevents: the boot cleared the registry and discovered 500, but
// armed the guard only on the periodic discovery's first tick — six hours later. Until then every
// seed and gap backfill re-registered a deranked symbol, the subscriptions surface grew to 530,
// and the orphan reconcile treated the registry as its own authority.
func TestResolveScopeSymbolsArmsTheFleetBeforeRegistration(t *testing.T) {
	t.Parallel()

	store := newSubscribeTestStore(t)
	// The discovery port returns the internal BASE/QUOTE form; SOL is discovered but falls
	// outside the ceiling.
	discovery := &staticDiscovery{symbols: []string{"BTC/USDT", "ETH/USDT", "SOL/USDT"}}
	a := &App{redisStore: store, discovery: discovery}
	exCfg := config.ExchangeConfig{
		ID:         "binance",
		MarketType: "future",
		Discovery:  config.DiscoveryConfig{Enabled: true, MaxAssets: 2},
	}
	exchangeID, err := market.ParseExchange(exCfg.ID)
	if err != nil {
		t.Fatalf("ParseExchange: %v", err)
	}
	marketType, err := market.FromConfig(exCfg.MarketType)
	if err != nil {
		t.Fatalf("FromConfig: %v", err)
	}

	symbols, err := a.resolveScopeSymbols(t.Context(), exCfg, exchangeID, marketType)
	if err != nil {
		t.Fatalf("resolveScopeSymbols: %v", err)
	}
	if discovery.calls != 1 {
		t.Fatalf("discovery calls = %d, want 1", discovery.calls)
	}
	if len(symbols) != 2 || symbols[0] != "BTC/USDT" || symbols[1] != "ETH/USDT" {
		t.Fatalf("finalized symbols = %v, want the normalized top-2 ceiling", symbols)
	}

	// The boot loop registers the final fleet.
	for _, symbol := range symbols {
		if err := store.AddActiveSymbol(t.Context(), exCfg.ID, marketType.String(), symbol); err != nil {
			t.Fatalf("AddActiveSymbol(%s): %v", symbol, err)
		}
	}
	// SOL was DISCOVERED but fell outside the ceiling. Registering it now must be refused.
	if err := store.AddActiveSymbol(t.Context(), exCfg.ID, marketType.String(), "SOL/USDT"); err != nil {
		t.Fatalf("AddActiveSymbol outside the fleet: %v", err)
	}

	members, err := store.GetActiveSymbols(t.Context(), exCfg.ID, marketType.String())
	if err != nil {
		t.Fatalf("GetActiveSymbols: %v", err)
	}
	if len(members) != 2 {
		t.Fatalf("active symbols = %v, want exactly the 2 fleet members", members)
	}
	for _, member := range members {
		if member != "BTC/USDT" && member != "ETH/USDT" {
			t.Fatalf("active symbols = %v, want only the fleet", members)
		}
	}
}

// TestResolveScopeSymbolsArmsExplicitConfigSymbols covers the other finalization path: an explicit
// list skips discovery and is armed with the same guard, so it cannot exceed max_assets either.
func TestResolveScopeSymbolsArmsExplicitConfigSymbols(t *testing.T) {
	t.Parallel()

	store := newSubscribeTestStore(t)
	// discovery is nil on purpose: an explicit list must never reach it.
	a := &App{redisStore: store}
	exCfg := config.ExchangeConfig{
		ID:         "binance",
		MarketType: "future",
		Symbols:    []string{"ADA/USDT", "DOT/USDT"},
		Discovery:  config.DiscoveryConfig{Enabled: true, MaxAssets: 10},
	}
	exchangeID, err := market.ParseExchange(exCfg.ID)
	if err != nil {
		t.Fatalf("ParseExchange: %v", err)
	}
	marketType, err := market.FromConfig(exCfg.MarketType)
	if err != nil {
		t.Fatalf("FromConfig: %v", err)
	}

	symbols, err := a.resolveScopeSymbols(t.Context(), exCfg, exchangeID, marketType)
	if err != nil {
		t.Fatalf("resolveScopeSymbols: %v", err)
	}
	if len(symbols) != 2 || symbols[0] != "ADA/USDT" || symbols[1] != "DOT/USDT" {
		t.Fatalf("explicit symbols = %v, want them normalized and kept", symbols)
	}

	for _, symbol := range symbols {
		if err := store.AddActiveSymbol(t.Context(), exCfg.ID, marketType.String(), symbol); err != nil {
			t.Fatalf("AddActiveSymbol(%s): %v", symbol, err)
		}
	}
	if err := store.AddActiveSymbol(t.Context(), exCfg.ID, marketType.String(), "XRP/USDT"); err != nil {
		t.Fatalf("AddActiveSymbol outside the explicit fleet: %v", err)
	}

	members, err := store.GetActiveSymbols(t.Context(), exCfg.ID, marketType.String())
	if err != nil {
		t.Fatalf("GetActiveSymbols: %v", err)
	}
	if len(members) != 2 {
		t.Fatalf("active symbols = %v, want exactly the 2 explicit symbols", members)
	}
}
