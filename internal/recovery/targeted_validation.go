package recovery

import (
	"math"

	"github.com/marxms/go-whale/internal/candle"
)

// TargetValidationResult is the CLOSED enum describing why a targeted repair's store comparison
// succeeded or failed. It exists so "validTarget=false" stops being an unexplained outcome: each
// projection cell and counter sample names one of these nine reasons, and no bucket/symbol label
// is attached to the metric (cardinality stays bounded).
type TargetValidationResult string

const (
	// TargetValidationMatched means the fetched candle was written and read back with equal values.
	TargetValidationMatched TargetValidationResult = "matched"
	// TargetValidationValuesMismatch means a fetched target exists and a stored row exists but
	// its values differ beyond float64 representation noise.
	TargetValidationValuesMismatch TargetValidationResult = "values_mismatch"
	// TargetValidationStoredMissing means a fetched target exists but the read-back store has
	// no row for the named bucket (stored_count=0).
	TargetValidationStoredMissing TargetValidationResult = "stored_missing"
	// TargetValidationNoFetchedTarget means the filler returned no candle for the named bucket.
	TargetValidationNoFetchedTarget TargetValidationResult = "no_fetched_target"
	// TargetValidationQueryError means the store read-back failed.
	TargetValidationQueryError TargetValidationResult = "query_error"
	// TargetValidationWriteFailed means the prepared candle could not be written.
	TargetValidationWriteFailed TargetValidationResult = "write_failed"
	// TargetValidationBucketOpen means the targeted bucket is still the open (current) bucket.
	TargetValidationBucketOpen TargetValidationResult = "bucket_open"
	// TargetValidationConfirmedEmpty means the venue answered empty for a confirmed-empty bucket.
	TargetValidationConfirmedEmpty TargetValidationResult = "confirmed_empty"
	// TargetValidationEmptyUnconfirmed means the venue answered empty but confirmation is pending.
	TargetValidationEmptyUnconfirmed TargetValidationResult = "empty_unconfirmed"
)

// classifyTargetedValidation maps the validation facts to the closed result enum. Precedence is
// deterministic: a store/query or write failure is named before a missing target, an open bucket
// before a value mismatch, the confirmed/empty distinction before the generic no-target case,
// and a fetched-but-unreadable row is stored_missing before values_mismatch.
func classifyTargetedValidation(
	queryErr error,
	fetchedTarget, matchesTarget, writeFailed, targetedEmpty, bucketOpen, confirmedEmpty bool,
	storedCount int,
) TargetValidationResult {
	switch {
	case queryErr != nil:
		return TargetValidationQueryError
	case writeFailed:
		return TargetValidationWriteFailed
	case targetedEmpty:
		if confirmedEmpty {
			return TargetValidationConfirmedEmpty
		}
		return TargetValidationEmptyUnconfirmed
	case bucketOpen:
		return TargetValidationBucketOpen
	case !fetchedTarget:
		return TargetValidationNoFetchedTarget
	case storedCount == 0:
		return TargetValidationStoredMissing
	case !matchesTarget:
		return TargetValidationValuesMismatch
	default:
		return TargetValidationMatched
	}
}

// targetedValuesEqual reports whether two float64 fields represent the same market observation.
// A strict relative tolerance absorbs only float64 representation noise (for example 11945.81 vs
// 11945.809999999998) while rejecting any meaningful price/volume difference. The comparison is
// symmetric and uses a 1.0 floor so values near zero still get a tiny absolute allowance.
func targetedValuesEqual(a, b float64) bool {
	if math.IsNaN(a) || math.IsNaN(b) {
		return false
	}
	scale := math.Max(1, math.Max(math.Abs(a), math.Abs(b)))
	return math.Abs(a-b) <= 1e-9*scale
}

// targetedDivergence names the first OHLCV or taker field that differs between the stored and
// incoming candle, returning the pair of values for the log line. It mirrors the order in
// sameTargetedValues and uses the same tolerance, so representation noise never reports a field.
// Empty field means the two records agreed on every compared field.
func targetedDivergence(stored, incoming candle.Candle, takerAuthoritative bool) (string, float64, float64) {
	switch {
	case stored.Timestamp != incoming.Timestamp:
		return "timestamp", float64(stored.Timestamp), float64(incoming.Timestamp)
	case !targetedValuesEqual(stored.Open, incoming.Open):
		return "open", stored.Open, incoming.Open
	case !targetedValuesEqual(stored.High, incoming.High):
		return "high", stored.High, incoming.High
	case !targetedValuesEqual(stored.Low, incoming.Low):
		return "low", stored.Low, incoming.Low
	case !targetedValuesEqual(stored.Close, incoming.Close):
		return "close", stored.Close, incoming.Close
	case !targetedValuesEqual(stored.Volume, incoming.Volume):
		return "volume", stored.Volume, incoming.Volume
	case takerAuthoritative && !targetedValuesEqual(stored.TakerBuyVolume, incoming.TakerBuyVolume):
		return "taker_buy_volume", stored.TakerBuyVolume, incoming.TakerBuyVolume
	case takerAuthoritative && !targetedValuesEqual(stored.TakerSellVolume, incoming.TakerSellVolume):
		return "taker_sell_volume", stored.TakerSellVolume, incoming.TakerSellVolume
	default:
		return "", 0, 0
	}
}
