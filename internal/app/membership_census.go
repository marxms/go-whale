package app

import (
	"fmt"
	"sort"
	"strings"

	binancesdk "github.com/marxms/go-whale/internal/adapters/outbound/binance"
	"github.com/marxms/go-whale/internal/health"
	"github.com/marxms/go-whale/internal/market"
)

// membershipAnomalySampleMax bounds the anomaly list published on /health and in the
// change-triggered structured log. The gauges and counts are never truncated.
const membershipAnomalySampleMax = 20

type membershipSnapshotter interface {
	MembershipSnapshot() binancesdk.MembershipSnapshot
}

// membershipSymbolKey normalizes a symbol for comparison across the subscription list (which
// stores exchange:market_type:symbol keys) and the kline feed (which uppercases symbols).
func membershipSymbolKey(symbol string) string {
	return strings.ToUpper(market.NormalizeSymbol(symbol))
}

// isNonCoinMember checks the existing nonCoinSymbols truth source, tolerating the raw and
// normalized symbol spellings used by config and discovery.
func (a *App) isNonCoinMember(exchange, marketType, raw, normalized string) bool {
	for _, candidate := range []string{raw, market.NormalizeSymbol(raw), normalized} {
		if _, nonCoin := a.nonCoinSymbols.Load(exchange + ":" + marketType + ":" + candidate); nonCoin {
			return true
		}
	}
	return false
}

// membershipCensus builds the read-only diagnostic comparison of subscriptions against the kline
// feed's attached partitions and muted set. It uses only existing truth sources (HybridManager
// subscriptions, KlineFeed partition members/mute set, nonCoinSymbols) and never mutates
// membership. Returns false when no feed with membership state is mounted.
func (a *App) membershipCensus(subs []string) (health.MembershipCensus, bool) {
	feed, scope := a.klineHealthState()
	if feed == nil || scope == "" {
		return health.MembershipCensus{}, false
	}
	provider, ok := feed.(membershipSnapshotter)
	if !ok {
		return health.MembershipCensus{}, false
	}
	parts := strings.SplitN(scope, ":", 2)
	if len(parts) != 2 {
		return health.MembershipCensus{}, false
	}
	exchange, marketType := parts[0], parts[1]
	snapshot := provider.MembershipSnapshot()

	prefix := exchange + ":" + marketType + ":"
	subscribed := make(map[string]struct{})
	monitored := make(map[string]struct{})
	for _, key := range subs {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		raw := strings.TrimPrefix(key, prefix)
		if raw == "" {
			continue
		}
		normalized := membershipSymbolKey(raw)
		subscribed[normalized] = struct{}{}
		if !a.isNonCoinMember(exchange, marketType, raw, normalized) {
			monitored[normalized] = struct{}{}
		}
	}

	muted := make(map[string]struct{}, len(snapshot.Muted))
	for _, symbol := range snapshot.Muted {
		muted[membershipSymbolKey(symbol)] = struct{}{}
	}
	attached := make(map[string]int, len(snapshot.LiveProducers))
	for symbol, count := range snapshot.LiveProducers {
		attached[membershipSymbolKey(symbol)] += count
	}
	// A muted symbol discards every frame, so it has no live producer even though a handler
	// is attached to its partition.
	producerCount := make(map[string]int, len(attached))
	for symbol, count := range attached {
		if _, isMuted := muted[symbol]; isMuted {
			continue
		}
		producerCount[symbol] = count
	}

	census := health.MembershipCensus{
		Scope:            scope,
		Subscribed:       len(subscribed),
		Attached:         len(attached),
		Muted:            len(muted),
		Monitored:        len(monitored),
		PartitionSlotSum: snapshot.Slots,
	}

	anomalies := make([]health.MembershipAnomaly, 0)
	for symbol := range subscribed {
		if _, isMuted := muted[symbol]; isMuted {
			continue
		}
		if producerCount[symbol] == 0 {
			census.SymbolsWithoutProducer++
			anomalies = append(anomalies, health.MembershipAnomaly{Symbol: symbol, Kind: "without_producer"})
		}
	}
	for symbol, count := range producerCount {
		if count > 1 {
			census.SymbolsWithMultipleProducers++
			anomalies = append(anomalies, health.MembershipAnomaly{Symbol: symbol, Kind: "multiple_producers"})
		}
	}
	for symbol := range attached {
		if _, isMuted := muted[symbol]; isMuted {
			// A muted handler is intentionally retained on a live partition until a later
			// replacement removes it; it is disclosed separately, not subscription drift.
			census.MutedAttached++
			continue
		}
		if _, ok := subscribed[symbol]; !ok {
			census.AttachedNotSubscribed++
			anomalies = append(anomalies, health.MembershipAnomaly{Symbol: symbol, Kind: "attached_not_subscribed"})
		}
	}
	for symbol := range subscribed {
		if attached[symbol] == 0 {
			census.SubscribedNotAttached++
			anomalies = append(anomalies, health.MembershipAnomaly{Symbol: symbol, Kind: "subscribed_not_attached"})
		}
	}

	sort.Slice(anomalies, func(i, j int) bool {
		if anomalies[i].Symbol != anomalies[j].Symbol {
			return anomalies[i].Symbol < anomalies[j].Symbol
		}
		return anomalies[i].Kind < anomalies[j].Kind
	})
	if len(anomalies) > membershipAnomalySampleMax {
		anomalies = anomalies[:membershipAnomalySampleMax]
	}
	census.Anomalies = anomalies
	return census, true
}

// publishMembershipCensus refreshes the diagnostic gauges, the /health snapshot and, when the
// counts or bounded sample changed, one structured log line.
func (a *App) publishMembershipCensus(subs []string) {
	census, ok := a.membershipCensus(subs)
	if !ok {
		return
	}
	if a.metricsCollector != nil {
		a.metricsCollector.SetMembershipCensus(census)
	}
	if a.healthSink.MembershipCensus != nil {
		a.healthSink.MembershipCensus(census)
	}
	signature := membershipCensusSignature(census)
	a.membershipCensusMu.Lock()
	changed := signature != a.lastMembershipCensus
	if changed {
		a.lastMembershipCensus = signature
	}
	a.membershipCensusMu.Unlock()
	if !changed {
		return
	}
	attrs := []any{
		"scope", census.Scope,
		"subscribed", census.Subscribed,
		"attached", census.Attached,
		"muted", census.Muted,
		"muted_attached", census.MutedAttached,
		"monitored", census.Monitored,
		"partition_slot_sum", census.PartitionSlotSum,
		"symbols_without_producer", census.SymbolsWithoutProducer,
		"symbols_with_multiple_producers", census.SymbolsWithMultipleProducers,
		"attached_not_subscribed", census.AttachedNotSubscribed,
		"subscribed_not_attached", census.SubscribedNotAttached,
		"anomaly_sample", census.Anomalies,
	}
	if len(census.Anomalies) > 0 {
		a.logger().Warn("membership census anomalies", attrs...)
		return
	}
	a.logger().Info("membership census", attrs...)
}

func membershipCensusSignature(c health.MembershipCensus) string {
	return fmt.Sprintf("%s|%d|%d|%d|%d|%d|%d|%d|%d|%d|%d|%v",
		c.Scope, c.Subscribed, c.Attached, c.Muted, c.MutedAttached, c.Monitored, c.PartitionSlotSum,
		c.SymbolsWithoutProducer, c.SymbolsWithMultipleProducers,
		c.AttachedNotSubscribed, c.SubscribedNotAttached, c.Anomalies)
}
