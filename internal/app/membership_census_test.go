package app

import (
	"testing"

	binancesdk "github.com/marxms/go-whale/internal/adapters/outbound/binance"
	"github.com/marxms/go-whale/internal/health"
	"github.com/marxms/go-whale/internal/market"
	logger "github.com/marxms/go-whale/internal/platform/logging"
)

type censusFeed struct {
	controlledKlineFeed
	snapshot binancesdk.MembershipSnapshot
}

func (f *censusFeed) MembershipSnapshot() binancesdk.MembershipSnapshot { return f.snapshot }

func TestMembershipCensusComparesSubscriptionsWithLiveAttachments(t *testing.T) {
	feed := &censusFeed{snapshot: binancesdk.MembershipSnapshot{
		Slots: 6,
		LiveProducers: map[string]int{
			"BTC/USDT":    1,
			"ETH/USDT":    2,
			"AAPL/USDT":   1,
			"EXTRA/USDT":  1,
			"EXTRA2/USDT": 1,
		},
		Muted: []string{"EXTRA/USDT"},
	}}
	app := &App{klineFeed: feed, klineScope: "binance:future"}
	app.recordNonCoinSymbols("binance", market.Future, map[string]market.MarketInfo{
		"AAPL/USDT": {Symbol: strPtr("AAPL/USDT"), UnderlyingType: strPtr("EQUITY")},
	})
	subs := []string{
		"binance:future:BTC/USDT",
		"binance:future:ETH/USDT",
		"binance:future:SOL/USDT",
		"binance:future:AAPL/USDT",
		"binance:spot:OTHER/USDT",
	}

	census, ok := app.membershipCensus(subs)
	if !ok {
		t.Fatal("census unavailable although the feed exposes MembershipSnapshot")
	}
	if census.Scope != "binance:future" || census.Subscribed != 4 || census.Attached != 5 ||
		census.Muted != 1 || census.MutedAttached != 1 || census.Monitored != 3 || census.PartitionSlotSum != 6 {
		t.Fatalf("census counts = %+v", census)
	}
	if census.SymbolsWithoutProducer != 1 || census.SymbolsWithMultipleProducers != 1 ||
		census.AttachedNotSubscribed != 1 || census.SubscribedNotAttached != 1 {
		t.Fatalf("census anomalies = %+v, want without=1 multiple=1 attachedNotSub=1 subscribedNotAtt=1", census)
	}
	kinds := map[string]bool{}
	for _, anomaly := range census.Anomalies {
		kinds[anomaly.Symbol+":"+anomaly.Kind] = true
	}
	for _, want := range []string{
		"SOL/USDT:without_producer", "ETH/USDT:multiple_producers",
		"EXTRA2/USDT:attached_not_subscribed", "SOL/USDT:subscribed_not_attached",
	} {
		if !kinds[want] {
			t.Errorf("anomaly %q missing from sample: %+v", want, census.Anomalies)
		}
	}
	if kinds["EXTRA/USDT:attached_not_subscribed"] {
		t.Errorf("muted EXTRA/USDT must be disclosed as muted_attached, not subscription drift: %+v", census.Anomalies)
	}
}

func TestMembershipCensusLogsOnlyOnChange(t *testing.T) {
	feed := &censusFeed{snapshot: binancesdk.MembershipSnapshot{
		Slots:         1,
		LiveProducers: map[string]int{"BTC/USDT": 1},
	}}
	log, sink := logger.NewCapture(logger.LevelDebug)
	var published []health.MembershipCensus
	app := &App{
		klineFeed: feed, klineScope: "binance:future", log: log,
		healthSink: health.GaugeSink{MembershipCensus: func(c health.MembershipCensus) {
			published = append(published, c)
		}},
	}
	subs := []string{"binance:future:BTC/USDT"}
	app.publishMembershipCensus(subs)
	app.publishMembershipCensus(subs)
	if len(published) != 2 {
		t.Fatalf("gauge sink calls = %d, want refreshed on every sample", len(published))
	}
	if got := len(sink.Records()); got != 1 {
		t.Fatalf("log lines = %d, want one on initial change", got)
	}
	app.publishMembershipCensus([]string{"binance:future:BTC/USDT", "binance:future:ETH/USDT"})
	if got := len(sink.Records()); got != 2 {
		t.Fatalf("log lines after change = %d, want 2", got)
	}
}

func strPtr(v string) *string { return &v }
