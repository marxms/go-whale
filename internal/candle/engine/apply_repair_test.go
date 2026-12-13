package engine

import (
	"reflect"
	"testing"
	"time"

	"github.com/marxms/go-whale/internal/candle"
)

// repairFixture builds a ring holding three closed 5m buckets and the 15m parent folded from
// them, so an ApplyRepair call can prove both the bucket and its derived ancestor moved.
func repairFixture(t *testing.T) (*CandleEngine, int64, int64, []candle.Candle) {
	t.Helper()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "APPLYREPAIR/USDT"
		tf       = "5m"
	)
	step := int64(5 * 60 * 1000)
	base := candle.BucketTimestamp(time.Now().Add(-3*time.Hour).UnixMilli(), "15m")
	ce := NewCandleEngine(map[string]int{"default": 64})

	stamp := time.Now().Add(-3 * time.Hour).UnixMilli()
	children := []candle.Candle{
		{Timestamp: base, Open: 100, High: 110, Low: 90, Close: 105, Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4, Source: string(sourceRESTTotal), FetchedAt: stamp, RequestedAt: stamp},
		{Timestamp: base + step, Open: 100, High: 110, Low: 90, Close: 105, Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4, Source: string(sourceRESTTotal), FetchedAt: stamp, RequestedAt: stamp},
		{Timestamp: base + 2*step, Open: 100, High: 110, Low: 90, Close: 105, Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4, Source: string(sourceRESTTotal), FetchedAt: stamp, RequestedAt: stamp},
	}
	ce.SeedCandles(exchange, market, symbol, tf, children)
	for _, c := range children {
		ce.FoldUp(exchange, market, symbol, tf, c.Timestamp)
	}
	return ce, base, step, children
}

// TestApplyRepair_ClosedBucketRebuildsValuesAndAncestors pins the three duties of the single
// repair entry point for a bucket the ring retains: the value lands in memory, the derived
// parent is rebuilt and marked unproven, and the correction is published exactly once.
func TestApplyRepair_ClosedBucketRebuildsValuesAndAncestors(t *testing.T) {
	t.Parallel()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "APPLYREPAIR/USDT"
		tf       = "5m"
	)
	ce, base, step, _ := repairFixture(t)

	parentBefore := ce.GetCandleByTimestamp(exchange, market, symbol, "15m", base)
	if parentBefore == nil {
		t.Fatal("precondition: the 15m parent was never folded")
	}
	if parentBefore.Volume != 30 {
		t.Fatalf("precondition: parent volume = %v, want 30", parentBefore.Volume)
	}

	var revised []candle.Candle
	ce.OnCandleRevised(func(_ CompositeKey, c candle.Candle) { revised = append(revised, c) })

	repair := candle.Candle{
		Timestamp: base + step, Open: 100, High: 120, Low: 90, Close: 118,
		Volume: 25, TakerBuyVolume: 15, TakerSellVolume: 10,
		Source: string(sourceRESTTotal), FetchedAt: time.Now().UnixMilli(), RequestedAt: time.Now().UnixMilli(),
	}
	if !ce.ApplyRepair(exchange, market, symbol, tf, repair) {
		t.Fatal("the ring retains the bucket, but ApplyRepair refused it")
	}

	got := ce.GetCandleByTimestamp(exchange, market, symbol, tf, repair.Timestamp)
	if got == nil {
		t.Fatal("the repaired bucket vanished from the ring")
	}
	if got.Volume != 25 || got.High != 120 || got.Close != 118 {
		t.Errorf("repaired bucket = volume %v high %v close %v, want 25/120/118 — the REST total "+
			"did not reach the in-memory buffer", got.Volume, got.High, got.Close)
	}

	parent := ce.GetCandleByTimestamp(exchange, market, symbol, "15m", base)
	if parent == nil {
		t.Fatal("the 15m parent vanished during the repair")
	}
	if parent.Volume != 45 || parent.High != 120 {
		t.Errorf("15m parent = volume %v high %v, want 45/120 — the ancestor was not rebuilt from "+
			"the repaired child", parent.Volume, parent.High)
	}
	if !parent.HasGap || parent.GapKind != candle.GapProvisional {
		t.Errorf("15m parent mark = (%v, %v), want (true, provisional) — a parent folded from a "+
			"repaired child is not settled evidence", parent.HasGap, parent.GapKind)
	}

	var forBucket int
	for _, c := range revised {
		if c.Timestamp == repair.Timestamp {
			forBucket++
			if c.Volume != 25 {
				t.Errorf("published revision volume = %v, want 25", c.Volume)
			}
		}
	}
	if forBucket != 1 {
		t.Fatalf("revisions for the repaired bucket = %d, want exactly 1", forBucket)
	}
}

// TestApplyRepair_RepeatingTheSameRepairIsIdempotent makes a retried REST repair safe: the
// second application must leave every buffer byte-identical and publish nothing at all.
func TestApplyRepair_RepeatingTheSameRepairIsIdempotent(t *testing.T) {
	t.Parallel()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "APPLYREPAIR/USDT"
		tf       = "5m"
	)
	ce, base, step, _ := repairFixture(t)

	var revised []candle.Candle
	ce.OnCandleRevised(func(_ CompositeKey, c candle.Candle) { revised = append(revised, c) })

	repair := candle.Candle{
		Timestamp: base + step, Open: 100, High: 120, Low: 90, Close: 118,
		Volume: 25, TakerBuyVolume: 15, TakerSellVolume: 10,
		Source: string(sourceRESTTotal), FetchedAt: time.Now().UnixMilli(), RequestedAt: time.Now().UnixMilli(),
	}
	if !ce.ApplyRepair(exchange, market, symbol, tf, repair) {
		t.Fatal("the first application refused a retained bucket")
	}

	before := ce.Snapshot()
	published := len(revised)
	if published == 0 {
		t.Fatal("precondition: the first application published no revision")
	}

	if !ce.ApplyRepair(exchange, market, symbol, tf, repair) {
		t.Fatal("the second application refused a retained bucket")
	}

	after := ce.Snapshot()
	if !reflect.DeepEqual(before, after) {
		t.Fatal("the repeated repair changed the buffer — a retried REST repair must be idempotent")
	}
	if len(revised) != published {
		t.Fatalf("the repeated repair published %d more revision(s), want 0", len(revised)-published)
	}
}

// TestApplyRepair_OpenBucketUsesTheSnapshotMerge proves the same-bucket branch keeps the
// SeedCurrentBucketCandle rule: a REST total MAX-merges into the open bucket and installs the
// gap-recovered marker that stops an unknown-provenance total being summed onto it.
func TestApplyRepair_OpenBucketUsesTheSnapshotMerge(t *testing.T) {
	t.Parallel()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "APPLYREPAIR-OPEN/USDT"
		tf       = "5m"
	)
	step := int64(5 * 60 * 1000)
	ts := int64(1_700_000_000_000) / step * step
	ce := NewCandleEngine(map[string]int{"default": 16})

	ce.UpdateCandle(exchange, market, symbol, tf, candle.Candle{
		Timestamp: ts, Open: 100, High: 101, Low: 99, Close: 100,
		Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
		Source: string(candle.CandleMergeSourceWSDelta),
	})

	repair := candle.Candle{
		Timestamp: ts, Open: 100, High: 102, Low: 99, Close: 100,
		Volume: 25, TakerBuyVolume: 15, TakerSellVolume: 10,
		Source: string(sourceRESTTotal), FetchedAt: time.Now().UnixMilli(), RequestedAt: time.Now().UnixMilli(),
	}
	if !ce.ApplyRepair(exchange, market, symbol, tf, repair) {
		t.Fatal("the open bucket was not treated as retained")
	}

	got, ok := ce.PeekLatestCandle(exchange, market, symbol, tf)
	if !ok {
		t.Fatal("no candle in the ring")
	}
	if got.Volume != 25 || got.TakerBuyVolume != 15 || got.TakerSellVolume != 10 {
		t.Errorf("open bucket = volume %v taker %v/%v, want 25 and 15/10 — the REST total must "+
			"MAX-merge into the accumulated live value", got.Volume, got.TakerBuyVolume, got.TakerSellVolume)
	}

	// The marker SeedCurrentBucketCandle installs must survive: an unlabelled total is
	// replaced, never summed onto the snapshot.
	ce.UpdateCandle(exchange, market, symbol, tf, candle.Candle{Timestamp: ts, Close: 100, Volume: 30})
	got, _ = ce.PeekLatestCandle(exchange, market, symbol, tf)
	if got.Volume != 30 {
		t.Errorf("volume = %v after an unlabelled total, want 30 — the gap-recovered marker was "+
			"lost, so the repair was summed onto itself", got.Volume)
	}
}

// confirmationFixture builds a ring whose newest 5m bucket carries the boot mark, with the 15m
// parent already rebuilt from it, and returns the first settled REST read that repairs the bucket.
func confirmationFixture(t *testing.T) (*CandleEngine, int64, int64, candle.Candle) {
	t.Helper()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "CONFIRMATION/USDT"
		tf       = "5m"
	)
	step := int64(5 * 60 * 1000)
	base := candle.BucketTimestamp(time.Now().Add(-3*time.Hour).UnixMilli(), "15m")
	ce := NewCandleEngine(map[string]int{"default": 64})

	// Three live buckets finalised cleanly; the parent is folded while they are whole.
	for i := int64(0); i < 3; i++ {
		ce.UpdateCandle(exchange, market, symbol, tf, candle.Candle{
			Timestamp: base + i*step, Open: 100, High: 110, Low: 90, Close: 105,
			Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
			Source: string(candle.CandleMergeSourceWSKline), Final: true, FinalKnown: true,
		})
		ce.FoldUp(exchange, market, symbol, tf, base+i*step)
	}

	// The boot path: the newest bucket is stamped incomplete, then its existing ancestors are
	// rebuilt so none is served as clean.
	markedTS := base + 2*step
	marks := ce.MarkOpenBucketGapped(exchange, market, tf, []string{symbol})
	if len(marks) != 1 || marks[0].Timestamp != markedTS {
		t.Fatalf("boot mark = %+v, want exactly the newest bucket %d", marks, markedTS)
	}
	ce.RepairAncestors(exchange, market, tf, marks)

	now := time.Now().UnixMilli()
	first := candle.Candle{
		Timestamp: markedTS, Open: 100, High: 120, Low: 90, Close: 118,
		Volume: 25, TakerBuyVolume: 15, TakerSellVolume: 10,
		Source: string(sourceRESTTotal), FetchedAt: now - 5_000, RequestedAt: now - 6_000,
	}
	return ce, base, markedTS, first
}

// TestApplyRepair_SecondIndependentSettledReadClearsBootMark pins the confirmation rule at the
// repair entry point.
//
// The read that repairs a boot-marked bucket settles its VALUE but not its MARK: it is a
// reconstruction replacing a known-incomplete measurement, and only a SECOND read that started
// after the first response arrived can prove the exchange has stopped changing it. When that read
// is identical, the mark clears AND the derived parent is rebuilt from the now-settled child.
func TestApplyRepair_SecondIndependentSettledReadClearsBootMark(t *testing.T) {
	t.Parallel()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "CONFIRMATION/USDT"
		tf       = "5m"
	)
	step := int64(5 * 60 * 1000)
	for _, tc := range []struct {
		name string
		roll bool
	}{
		// A silent feed leaves the marked bucket at the ring head; a delivering one rolls it out
		// before the recovery read lands. Both are production shapes and must confirm identically.
		{name: "marked bucket still at the ring head"},
		{name: "marked bucket rolled out of the head", roll: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ce, base, markedTS, first := confirmationFixture(t)
			if tc.roll {
				ce.UpdateCandle(exchange, market, symbol, tf, candle.Candle{
					Timestamp: markedTS + step, Open: 105, High: 111, Low: 95, Close: 108,
					Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
					Source: string(candle.CandleMergeSourceWSKline), Final: true, FinalKnown: true,
				})
				ce.FoldUp(exchange, market, symbol, tf, markedTS+step)
			}

			identity := CompositeKey{exchange, market, symbol, tf}
			var confirmed []int64
			ce.OnRepairConfirmationNeeded(func(key CompositeKey, ts int64) {
				if key != identity {
					t.Errorf("confirmation requested for %+v, want %+v", key, identity)
				}
				confirmed = append(confirmed, ts)
			})
			var revised []candle.Candle
			ce.OnCandleRevised(func(_ CompositeKey, c candle.Candle) { revised = append(revised, c) })

			if !ce.ApplyRepair(exchange, market, symbol, tf, first) {
				t.Fatal("the first settled REST read was refused by the ring")
			}
			child := ce.GetCandleByTimestamp(exchange, market, symbol, tf, markedTS)
			if child == nil || !child.HasGap {
				t.Fatalf("first read cleared the boot mark: %+v — a reconstruction may not confirm itself", child)
			}
			if child.Volume != first.Volume {
				t.Errorf("repaired volume = %v, want %v — the settled record must settle the value", child.Volume, first.Volume)
			}
			if len(confirmed) != 1 || confirmed[0] != markedTS {
				t.Fatalf("confirmation requests = %v, want exactly one for %d", confirmed, markedTS)
			}
			// The provisional child blocks the fold, so the parent keeps its pre-hole value and
			// stays marked: an unconfirmed repair may not be laundered into a derived ancestor.
			parentBefore := ce.GetCandleByTimestamp(exchange, market, symbol, "15m", base)
			if parentBefore == nil || parentBefore.Volume != 30 || !parentBefore.HasGap {
				t.Fatalf("15m parent after the first read = %+v, want the blocked pre-hole value and the mark", parentBefore)
			}

			second := first
			second.RequestedAt = first.FetchedAt + 1_000
			second.FetchedAt = first.FetchedAt + 2_000
			if !ce.ApplyRepair(exchange, market, symbol, tf, second) {
				t.Fatal("the second settled REST read was refused by the ring")
			}
			child = ce.GetCandleByTimestamp(exchange, market, symbol, tf, markedTS)
			if child == nil || child.HasGap {
				t.Fatalf("second independent identical settled read did not clear the boot mark: %+v", child)
			}
			parent := ce.GetCandleByTimestamp(exchange, market, symbol, "15m", base)
			if parent == nil || parent.Volume != 45 {
				t.Fatalf("15m parent after confirmation = %+v, want volume 45 rebuilt from the confirmed child", parent)
			}
			if parent.HasGap {
				t.Fatalf("15m parent kept the provisional mark after its child was confirmed: %+v — a "+
					"confirmed bucket's ancestors must be rebuilt, not re-condemned", parent)
			}
			if len(confirmed) != 1 {
				t.Fatalf("confirmed read requested another confirmation: %v — the episode must be bounded", confirmed)
			}
			var rebuilt bool
			for _, c := range revised {
				if c.Timestamp == base && !c.HasGap {
					rebuilt = true
				}
			}
			if !rebuilt {
				t.Fatalf("no revision rebuilt the 15m parent from the confirmed child: %+v", revised)
			}
		})
	}
}

// TestApplyRepair_ConfirmationRequiresAnIndependentIdenticalSettledRead is the other half: an
// overlapping or duplicate request, a short total, a changed measurement or an incoming record
// that is itself marked may not clear the boot mark.
func TestApplyRepair_ConfirmationRequiresAnIndependentIdenticalSettledRead(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		alter func(*candle.Candle)
	}{
		{name: "overlapping request", alter: func(c *candle.Candle) { c.RequestedAt = c.FetchedAt - 5_000 }},
		{name: "duplicate response", alter: func(c *candle.Candle) { c.RequestedAt, c.FetchedAt = c.FetchedAt-6_000, c.FetchedAt-2_000 }},
		{name: "short total", alter: func(c *candle.Candle) { c.Volume, c.TakerSellVolume = 24, 9 }},
		{name: "mismatched close", alter: func(c *candle.Candle) { c.Close = 117 }},
		{name: "incoming still marked", alter: func(c *candle.Candle) { c.HasGap = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ce, _, markedTS, first := confirmationFixture(t)
			if !ce.ApplyRepair("binance", "future", "CONFIRMATION/USDT", "5m", first) {
				t.Fatal("the first settled REST read was refused by the ring")
			}

			second := first
			second.RequestedAt = first.FetchedAt + 1_000
			second.FetchedAt = first.FetchedAt + 2_000
			tc.alter(&second)
			if !ce.ApplyRepair("binance", "future", "CONFIRMATION/USDT", "5m", second) {
				t.Fatal("the second read was refused by the ring")
			}

			if child := ce.GetCandleByTimestamp("binance", "future", "CONFIRMATION/USDT", "5m", markedTS); child == nil || !child.HasGap {
				t.Fatalf("%s cleared the boot mark: %+v", tc.name, child)
			}
		})
	}
}

// TestApplyRepair_DuplicateSettledReadStillRequestsConfirmation pins the mark that a byte-identical
// first read cannot advance.
//
// A bucket seeded by REST on a previous boot carries source=rest_total and a settled FetchedAt.
// The current boot re-marks it (MarkOpenBucketGapped) without touching its values. The first
// gap-recovery read can return exactly that record — same OHLCV, taker pair and source — and the
// seed union refuses to treat it as a confirmation because its request does not start after the
// stored response. The record is unchanged, so the repair must still REQUEST the second,
// independent read; otherwise the mark has no path to clear in a symbol whose final frame never
// arrives.
func TestApplyRepair_DuplicateSettledReadStillRequestsConfirmation(t *testing.T) {
	t.Parallel()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "DUPLICATE/CONFIRM"
		tf       = "5m"
	)
	step := int64(5 * 60 * 1000)
	base := candle.BucketTimestamp(time.Now().Add(-3*time.Hour).UnixMilli(), "15m")
	markedTS := base + 2*step
	now := time.Now().UnixMilli()
	settledAt := now - 5*60*1000
	requestedAt := settledAt - 1_000

	ce := NewCandleEngine(map[string]int{"default": 64})
	ce.SeedCandles(exchange, market, symbol, tf, []candle.Candle{
		{Timestamp: base, Open: 100, High: 110, Low: 90, Close: 105, Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4, Source: string(candle.CandleMergeSourceWSKline), Final: true, FinalKnown: true},
		{Timestamp: base + step, Open: 100, High: 110, Low: 90, Close: 105, Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4, Source: string(candle.CandleMergeSourceWSKline), Final: true, FinalKnown: true},
		{Timestamp: markedTS, Open: 100, High: 120, Low: 90, Close: 118, Volume: 25, TakerBuyVolume: 15, TakerSellVolume: 10, Source: string(sourceRESTTotal), FetchedAt: settledAt, RequestedAt: requestedAt},
	})
	for i := int64(0); i < 3; i++ {
		ce.FoldUp(exchange, market, symbol, tf, base+i*step)
	}
	marks := ce.MarkOpenBucketGapped(exchange, market, tf, []string{symbol})
	if len(marks) != 1 || marks[0].Timestamp != markedTS {
		t.Fatalf("boot mark = %+v, want the newest bucket %d", marks, markedTS)
	}
	ce.RepairAncestors(exchange, market, tf, marks)
	// The feed delivers the next bucket, so the marked one is no longer the ring head when the
	// gap-recovery read lands. This is the production shape and the path where an unchanged
	// repair used to return before requesting the confirmation.
	ce.UpdateCandle(exchange, market, symbol, tf, candle.Candle{
		Timestamp: markedTS + step, Open: 105, High: 111, Low: 95, Close: 108,
		Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
		Source: string(candle.CandleMergeSourceWSKline), Final: true, FinalKnown: true,
	})
	ce.FoldUp(exchange, market, symbol, tf, markedTS+step)

	parentBefore := ce.GetCandleByTimestamp(exchange, market, symbol, "15m", base)
	if parentBefore == nil || parentBefore.Volume != 45 || !parentBefore.HasGap {
		t.Fatalf("15m parent before the repair = %+v, want volume 45 and the boot mark", parentBefore)
	}

	var confirmed []int64
	ce.OnRepairConfirmationNeeded(func(key CompositeKey, ts int64) {
		if key != (CompositeKey{exchange, market, symbol, tf}) {
			t.Errorf("confirmation requested for %+v", key)
		}
		confirmed = append(confirmed, ts)
	})
	var revised []candle.Candle
	ce.OnCandleRevised(func(_ CompositeKey, c candle.Candle) { revised = append(revised, c) })

	// The first read duplicates the stored response EXACTLY, clocks included: the seed union
	// cannot treat it as the independent confirmation, and the record stays byte-identical.
	first := candle.Candle{
		Timestamp: markedTS, Open: 100, High: 120, Low: 90, Close: 118,
		Volume: 25, TakerBuyVolume: 15, TakerSellVolume: 10,
		Source: string(sourceRESTTotal), FetchedAt: settledAt, RequestedAt: requestedAt,
	}
	before := ce.Snapshot()
	if !ce.ApplyRepair(exchange, market, symbol, tf, first) {
		t.Fatal("the duplicate settled read was refused by the ring")
	}
	if after := ce.Snapshot(); !reflect.DeepEqual(before, after) {
		t.Fatal("the duplicate settled read altered the record — an unchanged repair must stay idempotent")
	}
	if len(revised) != 0 {
		t.Fatalf("the duplicate settled read published %d revision(s), want 0", len(revised))
	}
	if len(confirmed) != 1 || confirmed[0] != markedTS {
		t.Fatalf("confirmation requests = %v, want exactly one for %d — an unchanged read must "+
			"still ask for the independent confirmation", confirmed, markedTS)
	}

	// The second read starts after the stored response and measures the same bucket, so it IS
	// the confirmation: the mark clears and the ancestor is rebuilt from the settled child.
	second := first
	second.RequestedAt = settledAt + 1_000
	second.FetchedAt = settledAt + 2_000
	if !ce.ApplyRepair(exchange, market, symbol, tf, second) {
		t.Fatal("the confirming read was refused by the ring")
	}
	child := ce.GetCandleByTimestamp(exchange, market, symbol, tf, markedTS)
	if child == nil || child.HasGap {
		t.Fatalf("independent identical settled read did not clear the mark: %+v", child)
	}
	parent := ce.GetCandleByTimestamp(exchange, market, symbol, "15m", base)
	if parent == nil || parent.HasGap {
		t.Fatalf("15m parent kept its mark after the child was confirmed: %+v", parent)
	}
	var rebuilt bool
	for _, c := range revised {
		if c.Timestamp == base && !c.HasGap {
			rebuilt = true
		}
	}
	if !rebuilt {
		t.Fatalf("no revision rebuilt the 15m parent from the confirmed child: %+v", revised)
	}
	if len(confirmed) != 1 {
		t.Fatalf("the confirmed read requested another confirmation: %v", confirmed)
	}
}

// TestClosedBucketMarkedChainClearsThroughTwoSettledReads drives the full post-close chain: a
// bucket closes carrying a mark, the post-close request names it, the FIRST settled read keeps the
// mark and asks for the confirmation, and the SECOND clears it and rebuilds the ancestor via
// FoldUp. This is the path that clears a bucket marked while it was open (the boot snapshot is
// non-authoritative) once it can no longer receive a final frame.
func TestClosedBucketMarkedChainClearsThroughTwoSettledReads(t *testing.T) {
	t.Parallel()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "CLOSECHAIN/USDT"
		tf       = "5m"
	)
	step := int64(5 * 60 * 1000)
	base := candle.BucketTimestamp(time.Now().Add(-3*time.Hour).UnixMilli(), "15m")
	ce := NewCandleEngine(map[string]int{"default": 64})

	// The first two buckets finalise; the third arrives without its x=true frame, so the next
	// bucket closes it and the close transition writes the mark. The parent is folded while the
	// children still look whole.
	for i := int64(0); i < 3; i++ {
		ce.UpdateCandle(exchange, market, symbol, tf, candle.Candle{
			Timestamp: base + i*step, Open: 100, High: 110, Low: 90, Close: 105,
			Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
			Source: string(candle.CandleMergeSourceWSKline), Final: i < 2, FinalKnown: true,
		})
		ce.FoldUp(exchange, market, symbol, tf, base+i*step)
	}
	var closedRequests []int64
	ce.OnClosedBucketMarked(func(_ CompositeKey, ts int64) { closedRequests = append(closedRequests, ts) })
	ce.UpdateCandle(exchange, market, symbol, tf, candle.Candle{
		Timestamp: base + 3*step, Open: 105, High: 111, Low: 95, Close: 108,
		Volume: 10, TakerBuyVolume: 6, TakerSellVolume: 4,
		Source: string(candle.CandleMergeSourceWSKline), Final: true, FinalKnown: true,
	})
	closedTS := base + 2*step
	if len(closedRequests) != 1 || closedRequests[0] != closedTS {
		t.Fatalf("post-close requests = %v, want exactly [%d]", closedRequests, closedTS)
	}

	var confirmed []int64
	ce.OnRepairConfirmationNeeded(func(_ CompositeKey, ts int64) { confirmed = append(confirmed, ts) })
	now := time.Now().UnixMilli()
	first := candle.Candle{
		Timestamp: closedTS, Open: 100, High: 120, Low: 90, Close: 118,
		Volume: 25, TakerBuyVolume: 15, TakerSellVolume: 10,
		Source: string(sourceRESTTotal), FetchedAt: now - 5_000, RequestedAt: now - 6_000,
	}
	if !ce.ApplyRepair(exchange, market, symbol, tf, first) {
		t.Fatal("the first settled post-close read was refused")
	}
	if child := ce.GetCandleByTimestamp(exchange, market, symbol, tf, closedTS); child == nil || !child.HasGap {
		t.Fatalf("first settled read cleared the mark: %+v — only the confirmation may clear it", child)
	}
	if len(confirmed) != 1 || confirmed[0] != closedTS {
		t.Fatalf("confirmation requests = %v, want exactly [%d]", confirmed, closedTS)
	}
	parentBefore := ce.GetCandleByTimestamp(exchange, market, symbol, "15m", base)
	if parentBefore == nil || parentBefore.Volume != 30 || !parentBefore.HasGap {
		t.Fatalf("15m parent after the first read = %+v, want the blocked pre-hole value and the mark", parentBefore)
	}

	second := first
	second.RequestedAt = first.FetchedAt + 1_000
	second.FetchedAt = first.FetchedAt + 2_000
	if !ce.ApplyRepair(exchange, market, symbol, tf, second) {
		t.Fatal("the confirming read was refused")
	}
	if child := ce.GetCandleByTimestamp(exchange, market, symbol, tf, closedTS); child == nil || child.HasGap {
		t.Fatalf("second independent settled read did not clear the mark: %+v", child)
	}
	parent := ce.GetCandleByTimestamp(exchange, market, symbol, "15m", base)
	if parent == nil || parent.Volume != 45 || parent.HasGap {
		t.Fatalf("15m parent after confirmation = %+v, want volume 45 rebuilt clean by FoldUp", parent)
	}
}

// TestApplyRepair_OutsideTheRingLeavesMemoryUntouched pins the other half of the routing rule:
// a bucket the ring does not retain must not create or modify a buffer. The projection store is
// the only destination for it.
func TestApplyRepair_OutsideTheRingLeavesMemoryUntouched(t *testing.T) {
	t.Parallel()

	const (
		exchange = "binance"
		market   = "future"
		symbol   = "APPLYREPAIR-OUT/USDT"
		tf       = "5m"
	)
	step := int64(5 * 60 * 1000)
	base := int64(1_700_000_000_000) / step * step
	ce := NewCandleEngine(map[string]int{"default": 8})
	ce.SeedCandles(exchange, market, symbol, tf, []candle.Candle{
		{Timestamp: base, Volume: 1},
		{Timestamp: base + step, Volume: 1},
		{Timestamp: base + 2*step, Volume: 1},
	})

	var revised int
	ce.OnCandleRevised(func(CompositeKey, candle.Candle) { revised++ })

	before := ce.Snapshot()
	countBefore := ce.CandleCount(exchange, market, symbol, tf)

	for _, tc := range []struct {
		name     string
		exchange string
		symbol   string
		ts       int64
	}{
		{name: "older than the ring", exchange: exchange, symbol: symbol, ts: base - step},
		{name: "newer than the ring", exchange: exchange, symbol: symbol, ts: base + 3*step},
		{name: "no buffer at all", exchange: exchange, symbol: "APPLYREPAIR-UNSEEN/USDT", ts: base},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if ce.ApplyRepair(tc.exchange, market, tc.symbol, tf, candle.Candle{
				Timestamp: tc.ts, Volume: 99, Source: string(sourceRESTTotal),
			}) {
				t.Fatal("an out-of-ring bucket was reported as retained")
			}
		})
	}

	after := ce.Snapshot()
	if !reflect.DeepEqual(before, after) {
		t.Fatal("an out-of-ring repair modified engine memory")
	}
	if got := ce.CandleCount(exchange, market, symbol, tf); got != countBefore {
		t.Errorf("ring length = %d, want %d", got, countBefore)
	}
	if _, ok := after[CompositeKey{exchange, market, "APPLYREPAIR-UNSEEN/USDT", tf}]; ok {
		t.Fatal("an out-of-ring repair created a stray buffer")
	}
	if revised != 0 {
		t.Errorf("out-of-ring repairs published %d revision(s), want 0", revised)
	}
}
