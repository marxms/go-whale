package recovery

import "github.com/marxms/go-whale/internal/candle"

// TargetValidationResult is the CLOSED enum describing why a targeted repair's store comparison
// succeeded or failed. It exists so "validTarget=false" stops being an unexplained outcome: each
// projection cell and counter sample names one of these eight reasons, and no bucket/symbol label
// is attached to the metric (cardinality stays bounded).
type TargetValidationResult string

const (
	// TargetValidationMatched means the fetched candle was written and read back with equal values.
	TargetValidationMatched TargetValidationResult = "matched"
	// TargetValidationValuesMismatch means a fetched target exists but the stored row differs.
	TargetValidationValuesMismatch TargetValidationResult = "values_mismatch"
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
// before a value mismatch, and the confirmed/empty distinction before the generic no-target case.
func classifyTargetedValidation(
	queryErr error,
	fetchedTarget, matchesTarget, writeFailed, targetedEmpty, bucketOpen, confirmedEmpty bool,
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
	case !matchesTarget:
		return TargetValidationValuesMismatch
	default:
		return TargetValidationMatched
	}
}

// targetedDivergence names the first OHLCV or taker field that differs between the stored and
// incoming candle, returning the pair of values for the log line. It mirrors the order in
// sameTargetedValues. Empty field means the two records agreed on every compared field.
func targetedDivergence(stored, incoming candle.Candle, takerAuthoritative bool) (string, float64, float64) {
	switch {
	case stored.Timestamp != incoming.Timestamp:
		return "timestamp", float64(stored.Timestamp), float64(incoming.Timestamp)
	case stored.Open != incoming.Open:
		return "open", stored.Open, incoming.Open
	case stored.High != incoming.High:
		return "high", stored.High, incoming.High
	case stored.Low != incoming.Low:
		return "low", stored.Low, incoming.Low
	case stored.Close != incoming.Close:
		return "close", stored.Close, incoming.Close
	case stored.Volume != incoming.Volume:
		return "volume", stored.Volume, incoming.Volume
	case takerAuthoritative && stored.TakerBuyVolume != incoming.TakerBuyVolume:
		return "taker_buy_volume", stored.TakerBuyVolume, incoming.TakerBuyVolume
	case takerAuthoritative && stored.TakerSellVolume != incoming.TakerSellVolume:
		return "taker_sell_volume", stored.TakerSellVolume, incoming.TakerSellVolume
	default:
		return "", 0, 0
	}
}
