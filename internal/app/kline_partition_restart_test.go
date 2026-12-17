package app

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	binancesdk "github.com/marxms/go-whale/internal/adapters/outbound/binance"
	binancews "github.com/marxms/go-whale/internal/adapters/outbound/binancews"
	"github.com/marxms/go-whale/internal/candle"
	"github.com/marxms/go-whale/internal/candle/engine"
)

// episodeFeed models two independent partitions: one can fault and fail its redials while the
// other keeps delivering. It is deliberately stateful so the watchdog's per-partition decisions
// are observable without dialing a socket.
type episodeFeed struct {
	parts      []*episodePartition
	restarts   []int
	restartErr map[int]error
}

type episodePartition struct {
	id           int
	members      []string
	frames       int64
	lastFrameAge time.Duration
	faulted      bool
}

func newEpisodeFeed(parts ...*episodePartition) *episodeFeed {
	return &episodeFeed{parts: parts, restartErr: map[int]error{}}
}

func (f *episodeFeed) Start([]string) error      { return nil }
func (f *episodeFeed) AddSymbols([]string) error { return nil }
func (f *episodeFeed) Mute([]string)             {}
func (f *episodeFeed) Stop()                     {}
func (f *episodeFeed) NeedsRestart() bool        { return false }

func (f *episodeFeed) SecondsSinceLastFrame() (float64, bool) {
	if len(f.parts) == 0 {
		return 0, false
	}
	worst := 0.0
	for _, p := range f.parts {
		if age := p.lastFrameAge.Seconds(); age > worst {
			worst = age
		}
	}
	return worst, true
}

func (f *episodeFeed) QuietestPartition() (float64, int) {
	silent, symbols := 0.0, 0
	for _, p := range f.parts {
		if age := p.lastFrameAge.Seconds(); age > silent {
			silent, symbols = age, len(p.members)
		}
	}
	return silent, symbols
}

func (f *episodeFeed) SilentPartition(limit float64) (binancesdk.PartitionStat, []string, bool) {
	var victim *episodePartition
	fresh := 0
	for _, p := range f.parts {
		if p.lastFrameAge.Seconds() < limit {
			fresh++
			continue
		}
		if victim == nil || p.lastFrameAge > victim.lastFrameAge {
			victim = p
		}
	}
	if victim == nil || fresh == 0 {
		return binancesdk.PartitionStat{}, nil, false
	}
	return victim.stat(), append([]string(nil), victim.members...), true
}

func (f *episodeFeed) FaultedPartition(float64) (binancesdk.PartitionStat, []string, bool) {
	var victim *episodePartition
	delivering := 0
	for _, p := range f.parts {
		if p.faulted {
			if victim == nil || p.id < victim.id {
				victim = p
			}
			continue
		}
		delivering++
	}
	if victim == nil || delivering == 0 {
		return binancesdk.PartitionStat{}, nil, false
	}
	return victim.stat(), append([]string(nil), victim.members...), true
}

func (f *episodeFeed) RestartPartition(id int) error {
	f.restarts = append(f.restarts, id)
	if err := f.restartErr[id]; err != nil {
		return err
	}
	for _, p := range f.parts {
		if p.id == id {
			p.faulted = false
			p.frames = 0
			p.lastFrameAge = 0
		}
	}
	return nil
}

func (f *episodeFeed) PartitionStats() []binancesdk.PartitionStat {
	out := make([]binancesdk.PartitionStat, 0, len(f.parts))
	for _, p := range f.parts {
		out = append(out, p.stat())
	}
	return out
}

func (p *episodePartition) stat() binancesdk.PartitionStat {
	return binancesdk.PartitionStat{
		ID: p.id, Symbols: len(p.members), Frames: p.frames, LastFrameAge: p.lastFrameAge,
	}
}

func (f *episodeFeed) restartsFor(id int) int {
	n := 0
	for _, got := range f.restarts {
		if got == id {
			n++
		}
	}
	return n
}

func (f *episodeFeed) statFor(id int) binancesdk.PartitionStat {
	for _, p := range f.parts {
		if p.id == id {
			return p.stat()
		}
	}
	return binancesdk.PartitionStat{}
}

func (f *episodeFeed) deliver(id int) {
	for _, p := range f.parts {
		if p.id == id {
			p.frames++
			p.lastFrameAge = 0
		}
	}
}

func (f *episodeFeed) fault(id int, err error) {
	for _, p := range f.parts {
		if p.id == id {
			p.faulted = true
			p.lastFrameAge = 90 * time.Second
		}
	}
	f.restartErr[id] = err
}

// Regression: one silent partition made the watchdog restart the whole fleet, closing the healthy
// sister and marking every symbol. Only the silent partition may be touched, and only its members
// may be marked.
func TestWatchdogRestartsOnlyTheSilentPartition(t *testing.T) {
	ce := engine.NewCandleEngine(map[string]int{"default": 16})
	const bucket = int64(1_790_000_100_000)
	symbols := []string{"BTC/USDT", "ETH/USDT", "SOL/USDT"}
	for _, s := range symbols {
		ce.UpdateCandle("binance", "future", s, binancesdk.KlineFeedInterval, watchdogCandle(bucket, 8))
	}

	old := &controlledKlineFeed{
		have:            true,
		silent:          90,
		partitionSilent: true,
		victim:          binancesdk.PartitionStat{ID: 7, Symbols: 2, LastFrameAge: 90 * time.Second},
		victimMembers:   []string{"BTC/USDT", "ETH/USDT"},
	}
	a := &App{
		candleEngine: ce, streamCtx: context.Background(), klineFeed: old,
		klineScope: "binance:future", klineSymbols: symbols,
	}

	if a.restartKlineFeedIfSilent(t.Context(), "binance", "future") {
		t.Fatal("watchdog asked the loop to stop")
	}
	if old.stopped {
		t.Fatal("the fleet was stopped for a single partition's fault")
	}
	if a.klineFeed != old {
		t.Fatal("the feed was replaced for a partition-scoped fault")
	}
	if !reflect.DeepEqual(old.restartedParts, []int{7}) {
		t.Fatalf("restarted partitions = %v, want exactly [7]", old.restartedParts)
	}
	for _, s := range symbols {
		got := ce.GetCandlesAsc("binance", "future", s, binancesdk.KlineFeedInterval, 0)
		if len(got) != 1 {
			t.Fatalf("%s candles = %d, want 1", s, len(got))
		}
		wantMarked := s == "BTC/USDT" || s == "ETH/USDT"
		if got[0].HasGap != wantMarked {
			t.Fatalf("%s HasGap = %v, want %v — only the silent partition's symbols lost their producer",
				s, got[0].HasGap, wantMarked)
		}
	}
}

// A silent partition whose symbols show no trade within the silence window is market quiet, not
// a lost producer. The watchdog must hold it open; once a trade arrives and the frames are still
// missing, the same partition must be restarted and marked.
func TestWatchdogHoldsSilentPartitionWithoutRecentTrade(t *testing.T) {
	ce := engine.NewCandleEngine(map[string]int{"default": 16})
	const bucket = int64(1_790_000_100_000)
	symbols := []string{"BTC/USDT", "ETH/USDT"}
	for _, s := range symbols {
		ce.UpdateCandle("binance", "future", s, binancesdk.KlineFeedInterval, watchdogCandle(bucket, 8))
	}

	old := &controlledKlineFeed{
		have:            true,
		silent:          90,
		partitionSilent: true,
		victim:          binancesdk.PartitionStat{ID: 7, Symbols: 2, LastFrameAge: 90 * time.Second},
		victimMembers:   []string{"BTC/USDT", "ETH/USDT"},
	}
	tradeAt := time.Now().Add(-2 * time.Minute).UnixMilli()
	a := &App{
		candleEngine: ce, streamCtx: context.Background(), klineFeed: old,
		klineScope: "binance:future", klineSymbols: symbols,
		tradeRecency: tradeRecencyFunc(func(exchange, marketType, symbol string) (int64, bool) {
			if exchange != "binance" || marketType != "future" {
				return 0, false
			}
			return tradeAt, true
		}),
	}

	if a.restartKlineFeedIfSilent(t.Context(), "binance", "future") {
		t.Fatal("watchdog asked the loop to stop")
	}
	if len(old.restartedParts) != 0 || old.stopped {
		t.Fatalf("quiet market restarted a partition: restarts=%v stopped=%v", old.restartedParts, old.stopped)
	}
	for _, s := range symbols {
		if got := ce.GetCandlesAsc("binance", "future", s, binancesdk.KlineFeedInterval, 0); len(got) != 1 || got[0].HasGap {
			t.Fatalf("%s marked by held-open silence: %+v", s, got)
		}
	}

	tradeAt = time.Now().UnixMilli()
	if a.restartKlineFeedIfSilent(t.Context(), "binance", "future") {
		t.Fatal("watchdog asked the loop to stop")
	}
	if !reflect.DeepEqual(old.restartedParts, []int{7}) {
		t.Fatalf("restarted partitions = %v, want [7] once trades resumed", old.restartedParts)
	}
	for _, s := range symbols {
		got := ce.GetCandlesAsc("binance", "future", s, binancesdk.KlineFeedInterval, 0)
		if len(got) != 1 || !got[0].HasGap {
			t.Fatalf("%s not marked across restart with trading active: %+v", s, got)
		}
	}
}

// A quiet oldest partition must not hide a younger silent partition whose symbols are trading.
func TestWatchdogChecksAllSilentPartitions(t *testing.T) {
	ce := engine.NewCandleEngine(map[string]int{"default": 16})
	const bucket = int64(1_790_000_100_000)
	symbols := []string{"BTC/USDT", "ETH/USDT"}
	for _, s := range symbols {
		ce.UpdateCandle("binance", "future", s, binancesdk.KlineFeedInterval, watchdogCandle(bucket, 8))
	}

	old := &silentListFeed{
		controlledKlineFeed: &controlledKlineFeed{have: true, silent: 90, partitionSilent: true},
		candidates: []binancesdk.SilentPartitionCandidate{
			{
				Stat:    binancesdk.PartitionStat{ID: 7, Symbols: 1, LastFrameAge: 90 * time.Second},
				Members: []string{"BTC/USDT"},
			},
			{
				Stat:    binancesdk.PartitionStat{ID: 8, Symbols: 1, LastFrameAge: 70 * time.Second},
				Members: []string{"ETH/USDT"},
			},
		},
	}
	tradeAt := map[string]int64{
		"BTC/USDT": time.Now().Add(-2 * time.Minute).UnixMilli(),
		"ETH/USDT": time.Now().UnixMilli(),
	}
	a := &App{
		candleEngine: ce, streamCtx: context.Background(), klineFeed: old,
		klineScope: "binance:future", klineSymbols: symbols,
		tradeRecency: tradeRecencyFunc(func(_, _, symbol string) (int64, bool) {
			ts, ok := tradeAt[symbol]
			return ts, ok
		}),
	}

	if a.restartKlineFeedIfSilent(t.Context(), "binance", "future") {
		t.Fatal("watchdog asked the loop to stop")
	}
	if !reflect.DeepEqual(old.restartedParts, []int{8}) {
		t.Fatalf("restarted partitions = %v, want [8] (quiet oldest must not hide trading victim)", old.restartedParts)
	}
	if got := ce.GetCandlesAsc("binance", "future", "BTC/USDT", binancesdk.KlineFeedInterval, 0); len(got) != 1 || got[0].HasGap {
		t.Fatalf("BTC/USDT marked despite no recent trade: %+v", got)
	}
	if got := ce.GetCandlesAsc("binance", "future", "ETH/USDT", binancesdk.KlineFeedInterval, 0); len(got) != 1 || !got[0].HasGap {
		t.Fatalf("ETH/USDT not marked across its restart: %+v", got)
	}
}

type tradeRecencyFunc func(exchange, marketType, symbol string) (int64, bool)

func (f tradeRecencyFunc) LastTradeTimestamp(exchange, marketType, symbol string) (int64, bool) {
	return f(exchange, marketType, symbol)
}

type silentListFeed struct {
	*controlledKlineFeed
	candidates []binancesdk.SilentPartitionCandidate
	restartErr map[int]error
}

func (f *silentListFeed) SilentPartitions(float64) []binancesdk.SilentPartitionCandidate {
	return f.candidates
}

func (f *silentListFeed) RestartPartition(id int) error {
	f.restartedParts = append(f.restartedParts, id)
	return f.restartErr[id]
}

func TestWatchdogDoesNotStarveAnotherTradingSilentPartitionWhenFirstRedialFails(t *testing.T) {
	ce := engine.NewCandleEngine(map[string]int{"default": 16})
	const bucket = int64(1_790_000_100_000)
	symbols := []string{"BTC/USDT", "ETH/USDT"}
	for _, s := range symbols {
		ce.UpdateCandle("binance", "future", s, binancesdk.KlineFeedInterval, watchdogCandle(bucket, 8))
	}

	old := &silentListFeed{
		controlledKlineFeed: &controlledKlineFeed{have: true, silent: 90, partitionSilent: true},
		candidates: []binancesdk.SilentPartitionCandidate{
			{
				Stat:    binancesdk.PartitionStat{ID: 7, Symbols: 1, LastFrameAge: 90 * time.Second},
				Members: []string{"BTC/USDT"},
			},
			{
				Stat:    binancesdk.PartitionStat{ID: 8, Symbols: 1, LastFrameAge: 70 * time.Second},
				Members: []string{"ETH/USDT"},
			},
		},
		restartErr: map[int]error{7: errors.New("edge down")},
	}
	tradeAt := map[string]int64{
		"BTC/USDT": time.Now().UnixMilli(),
		"ETH/USDT": time.Now().UnixMilli(),
	}
	a := &App{
		candleEngine: ce, streamCtx: context.Background(), klineFeed: old,
		klineScope: "binance:future", klineSymbols: symbols,
		tradeRecency: tradeRecencyFunc(func(_, _, symbol string) (int64, bool) {
			ts, ok := tradeAt[symbol]
			return ts, ok
		}),
	}

	if a.restartKlineFeedIfSilent(t.Context(), "binance", "future") {
		t.Fatal("watchdog asked the loop to stop")
	}
	if !reflect.DeepEqual(old.restartedParts, []int{7, 8}) {
		t.Fatalf("restarted partitions = %v, want attempts [7,8]: a failed first redial must not starve the next trading victim", old.restartedParts)
	}
	if got := ce.GetCandlesAsc("binance", "future", "ETH/USDT", binancesdk.KlineFeedInterval, 0); len(got) != 1 || !got[0].HasGap {
		t.Fatalf("ETH/USDT not marked by its attempted restart: %+v", got)
	}
}

// When every partition is silent the partition-scoped path must decline and the fleet restart must
// run: healing one partition per tick would leave the rest dead behind a healthy-looking log.
func TestWatchdogFallsBackToFleetRestartWhenNoSisterIsAlive(t *testing.T) {
	ce := engine.NewCandleEngine(map[string]int{"default": 16})
	const bucket = int64(1_790_000_100_000)
	symbols := []string{"BTC/USDT", "ETH/USDT"}
	for _, s := range symbols {
		ce.UpdateCandle("binance", "future", s, binancesdk.KlineFeedInterval, watchdogCandle(bucket, 8))
	}

	old := &controlledKlineFeed{
		have:            true,
		silent:          90,
		partitionSilent: false, // all partitions silent: SilentPartition declines
	}
	a := &App{
		candleEngine: ce, streamCtx: context.Background(), klineFeed: old,
		klineScope: "binance:future", klineSymbols: symbols,
	}
	fresh := &controlledKlineFeed{have: true}
	a.newKlineFeed = func(_ context.Context, _, _, _ string, _ func(string, candle.Candle)) klineFeed {
		return fresh
	}

	if a.restartKlineFeedIfSilent(t.Context(), "binance", "future") {
		t.Fatal("watchdog asked the loop to stop")
	}
	if !old.stopped {
		t.Fatal("a fleet-wide silence must still restart the fleet")
	}
	if a.klineFeed != fresh {
		t.Fatal("the feed was not replaced after a fleet-wide silence")
	}
}

// A PARTITION THAT KEEPS FAILING MUST KEEP RETRYING, AND ONLY ITSELF.
//
// Production stopped redialing for the life of the process after six global attempts: the
// single App-wide counter was consumed by every partition's failures, and the latch ended the
// watchdog goroutine. Six of ten partitions stayed dead for 2.3-10.1 hours while their symbols
// had no producer. The budget is per partition now, so a partition that has failed seven or ten
// times is still redialed, a healthy sister is never touched, and no process-wide latch exists.
func TestPartitionRedialContinuesPastTheOldCapWithoutTouchingTheSister(t *testing.T) {
	ce := engine.NewCandleEngine(map[string]int{"default": 16})
	const bucket = int64(1_790_000_100_000)
	victimMembers := []string{"BTC/USDT", "ETH/USDT"}
	sisterMembers := []string{"SOL/USDT"}
	for _, s := range append(append([]string(nil), victimMembers...), sisterMembers...) {
		ce.UpdateCandle("binance", "future", s, binancesdk.KlineFeedInterval, watchdogCandle(bucket, 8))
	}

	feed := newEpisodeFeed(
		&episodePartition{id: 7, members: victimMembers, frames: 42, lastFrameAge: 90 * time.Second, faulted: true},
		&episodePartition{id: 8, members: sisterMembers, frames: 900, lastFrameAge: time.Second},
	)
	feed.restartErr[7] = errors.New("dial refused")

	a := &App{
		candleEngine: ce, streamCtx: context.Background(), klineFeed: feed,
		klineScope:   "binance:future",
		klineSymbols: append(append([]string(nil), victimMembers...), sisterMembers...),
		// Base is zero, so the delay is zero and every tick is due: this test is about the
		// terminal bound, not the cadence (the backoff test covers the schedule).
		klineBackoff: binancews.Backoff{Max: time.Second},
	}
	a.newKlineFeed = func(context.Context, string, string, string, func(string, candle.Candle)) klineFeed {
		t.Fatal("a partition-scoped fault fell through to a fleet restart")
		return nil
	}

	const ticks = 10 // seven is already past the old six-attempt terminal bound
	for i := range ticks {
		if a.restartKlineFeedIfSilent(t.Context(), "binance", "future") {
			t.Fatalf("watchdog stopped after %d tick(s): a failing partition must never latch the process", i)
		}
	}

	if got := feed.restartsFor(7); got != ticks {
		t.Fatalf("failed partition redials = %d, want %d: the old cap stopped at six", got, ticks)
	}
	if got := feed.restartsFor(8); got != 0 {
		t.Fatalf("healthy sister was redialed %d time(s): a partition fault must stay scoped", got)
	}
	if exhausted, configured := a.klineReconnectExhaustedProbe(); !configured || exhausted {
		t.Fatalf("terminal latch = %v (configured=%v), want never set", exhausted, configured)
	}

	sister := feed.statFor(8)
	if sister.Frames != 900 || sister.LastFrameAge != time.Second {
		t.Fatalf("healthy sister counters changed: %+v", sister)
	}
	for _, s := range victimMembers {
		got := ce.GetCandlesAsc("binance", "future", s, binancesdk.KlineFeedInterval, 0)
		if len(got) != 1 || !got[0].HasGap {
			t.Fatalf("victim member %s candles = %+v, want one gap-marked bucket", s, got)
		}
	}
	for _, s := range sisterMembers {
		got := ce.GetCandlesAsc("binance", "future", s, binancesdk.KlineFeedInterval, 0)
		if len(got) != 1 || got[0].HasGap {
			t.Fatalf("sister member %s candles = %+v, want one unmarked bucket", s, got)
		}
	}
}

// A SUCCESSFUL DIAL IS NOT RECOVERY; A DELIVERED FRAME IS.
//
// Resetting a partition's redial episode when the dial returns would let a flapping endpoint dial
// at the base cadence forever: every attempt would look like a fresh one. The custom policy below
// has no stability window (StableAfter 0), so the first frame clears it; the 30s window this test
// deliberately bypasses is covered by TestOneFrameThatDiesBeforeTheStabilityWindowKeepsTheGrownBackoff.
func TestFirstFrameAfterRedialResetsOnlyThatPartitionsEpisode(t *testing.T) {
	ce := engine.NewCandleEngine(map[string]int{"default": 16})
	const bucket = int64(1_790_000_100_000)
	for _, s := range []string{"BTC/USDT", "ETH/USDT"} {
		ce.UpdateCandle("binance", "future", s, binancesdk.KlineFeedInterval, watchdogCandle(bucket, 8))
	}

	feed := newEpisodeFeed(
		&episodePartition{id: 7, members: []string{"BTC/USDT"}, frames: 4, lastFrameAge: 90 * time.Second, faulted: true},
		&episodePartition{id: 8, members: []string{"ETH/USDT"}, frames: 100, lastFrameAge: time.Second},
	)
	a := &App{
		candleEngine: ce, streamCtx: context.Background(), klineFeed: feed,
		klineScope:   "binance:future",
		klineSymbols: []string{"BTC/USDT", "ETH/USDT"},
		klineBackoff: binancews.Backoff{Max: time.Second},
	}
	a.newKlineFeed = func(context.Context, string, string, string, func(string, candle.Candle)) klineFeed {
		t.Fatal("a partition-scoped fault fell through to a fleet restart")
		return nil
	}

	// The first tick redials the victim. The dial succeeds, but no frame has arrived.
	if a.restartKlineFeedIfSilent(t.Context(), "binance", "future") {
		t.Fatal("watchdog stopped after a successful first redial")
	}
	victim := a.klinePartitionEpisodes[7]
	if victim == nil || victim.attempts != 1 {
		t.Fatalf("victim episode = %+v, want one attempt recorded", victim)
	}

	// A healthy-looking socket with no frame is still the same episode.
	if a.restartKlineFeedIfSilent(t.Context(), "binance", "future") {
		t.Fatal("watchdog stopped while the redialed partition was still silent on frames")
	}
	if victim = a.klinePartitionEpisodes[7]; victim == nil || victim.attempts != 1 {
		t.Fatalf("episode after an empty dial = %+v: a dial alone must not reset the backoff", victim)
	}

	// The sister has its own episode, which A's first frame must leave alone.
	a.klinePartitionEpisodes[8] = &klinePartitionEpisode{attempts: 2, framesAt: 100}

	feed.deliver(7)
	if a.restartKlineFeedIfSilent(t.Context(), "binance", "future") {
		t.Fatal("watchdog stopped after the victim delivered its first frame")
	}

	if _, still := a.klinePartitionEpisodes[7]; still {
		t.Fatal("the victim's episode survived its first frame: the old backoff would outlive recovery")
	}
	if sister := a.klinePartitionEpisodes[8]; sister == nil || sister.attempts != 2 {
		t.Fatalf("sister episode = %+v, want attempts=2 untouched by the victim's frame", sister)
	}
}

// A CONNECTION THAT DELIVERS ONE FRAME AND DIES MUST NOT RESTART THE BACKOFF AT ITS BASE.
//
// Clearing the episode on the first frame lets a flapping partition redial at one second forever:
// every death looks like a fresh episode. The proof window is sustained delivery, so a partition
// that has not stayed up for StableAfter since its first frame keeps the grown attempt count.
func TestOneFrameThatDiesBeforeTheStabilityWindowKeepsTheGrownBackoff(t *testing.T) {
	ce := engine.NewCandleEngine(map[string]int{"default": 16})
	const bucket = int64(1_790_000_100_000)
	for _, s := range []string{"BTC/USDT", "ETH/USDT"} {
		ce.UpdateCandle("binance", "future", s, binancesdk.KlineFeedInterval, watchdogCandle(bucket, 8))
	}

	feed := newEpisodeFeed(
		&episodePartition{id: 7, members: []string{"BTC/USDT"}, frames: 10, lastFrameAge: 90 * time.Second, faulted: true},
		&episodePartition{id: 8, members: []string{"ETH/USDT"}, frames: 200, lastFrameAge: time.Second},
	)
	feed.restartErr[7] = errors.New("dial refused")

	a := &App{
		candleEngine: ce, streamCtx: context.Background(), klineFeed: feed,
		klineScope:   "binance:future",
		klineSymbols: []string{"BTC/USDT", "ETH/USDT"},
		klineBackoff: binancews.Backoff{
			Base: time.Second, Max: 30 * time.Second, StableAfter: 30 * time.Second,
		},
	}
	a.newKlineFeed = func(context.Context, string, string, string, func(string, candle.Candle)) klineFeed {
		t.Fatal("a partition-scoped fault fell through to a fleet restart")
		return nil
	}

	attempts := func() int {
		episode, ok := a.klinePartitionEpisodes[7]
		if !ok {
			return -1
		}
		return episode.attempts
	}
	// The scheduler tick arrives after the backoff in production; the test advances the deadline.
	due := func() {
		if episode := a.klinePartitionEpisodes[7]; episode != nil {
			episode.nextAttempt = time.Time{}
		}
	}

	// Three failed redials grow the episode beyond the base attempt.
	for range 3 {
		due()
		if a.restartKlineFeedIfSilent(t.Context(), "binance", "future") {
			t.Fatal("watchdog stopped during failed redials")
		}
	}
	if got := attempts(); got != 3 {
		t.Fatalf("attempts after three failed redials = %d, want 3", got)
	}

	// The next redial succeeds, and exactly one frame arrives.
	feed.restartErr[7] = nil
	due()
	if a.restartKlineFeedIfSilent(t.Context(), "binance", "future") {
		t.Fatal("watchdog stopped after the successful redial")
	}
	if got := attempts(); got != 4 {
		t.Fatalf("attempts after the successful redial = %d, want 4", got)
	}
	feed.deliver(7)
	if a.restartKlineFeedIfSilent(t.Context(), "binance", "future") {
		t.Fatal("watchdog stopped after the first frame")
	}
	if got := attempts(); got != 4 {
		t.Fatalf("attempts after one frame = %d, want 4: a single frame must not clear the episode", got)
	}
	if episode := a.klinePartitionEpisodes[7]; episode == nil || episode.provenAt.IsZero() {
		t.Fatal("the first frame did not start the stability proof window")
	}

	// The partition dies before the stable window. The next attempt must use attempt 4 (16s at
	// full jitter), not attempt 0 (1s): the grown backoff carries into the next episode step.
	feed.fault(7, errors.New("dial refused"))
	due()
	if a.restartKlineFeedIfSilent(t.Context(), "binance", "future") {
		t.Fatal("watchdog stopped after the partition died inside the proof window")
	}
	if got := attempts(); got != 5 {
		t.Fatalf("attempts after one frame and a death = %d, want 5: the backoff restarted instead of growing", got)
	}
}
