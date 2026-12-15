package httpapi

import (
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/marxms/go-whale/internal/candle/engine"
	"github.com/marxms/go-whale/internal/market"
	"github.com/marxms/go-whale/internal/recovery"
)

// The states that produce a cell. PROVEN and NO_DATA are counts only, so they have no cell
// constant. Uppercase is semantic: these are the tokens the operator panel and runbook consume.
const (
	projectionInRepair = "IN_REPAIR"
	projectionUnproven = "UNPROVEN"
)

const (
	recoveryProjectionDefaultLimit = 50
	recoveryProjectionMaxLimit     = 500
)

// RecoveryMarkSource is the engine read the projection derives UNPROVEN/PROVEN from: the newest
// bucket per (symbol, timeframe), never the whole ring.
type RecoveryMarkSource interface {
	NewestBucketMarks(exchange, marketType string, symbols, timeframes []string) []engine.NewestBucketMark
}

// PendingRepairSource is the manager read the projection derives IN_REPAIR from. It must be a
// snapshot: the projection is read-only and cannot consume or block repair work.
type PendingRepairSource interface {
	PendingRepairs(exchangeID, marketType string, limit int) recovery.PendingRepairSnapshot
}

// RecoveryProjectionCounts is the per-state count over the scope's GRID — symbols × timeframes —
// so the four values always sum exactly to that product and the operator can read how many pairs
// are in each state. Repairs for older buckets are not grid states; they are reported as
// RecoveryProjectionResponse.PendingRepairs. Counts are never truncated by the cell limit.
type RecoveryProjectionCounts struct {
	Proven   int `json:"PROVEN"`
	InRepair int `json:"IN_REPAIR"`
	Unproven int `json:"UNPROVEN"`
	NoData   int `json:"NO_DATA"`
}

// RecoveryProjectionCell is one sparse exception: a bucket that is UNPROVEN, or one that has a
// targeted/confirmation repair pending. PROVEN and NO_DATA never produce a cell.
type RecoveryProjectionCell struct {
	Symbol        string `json:"symbol"`
	Timeframe     string `json:"timeframe"`
	State         string `json:"state"`
	Cause         string `json:"cause,omitempty"`
	Bucket        int64  `json:"bucket"`
	AgeMs         int64  `json:"ageMs"`
	NextAttemptAt int64  `json:"nextAttemptAt,omitempty"`
	// The additive repair-progress detail: how many attempts the retry scheduler has recorded,
	// when the last failed attempt happened, and which closed validation cause it failed with.
	// Omitted (zero) when the repair is a first delayed attempt or the data is not tracked.
	Attempts         int    `json:"attempts,omitempty"`
	LastAttemptAt    int64  `json:"lastAttemptAt,omitempty"`
	LastFailureCause string `json:"lastFailureCause,omitempty"`
}

// RecoveryProjectionResponse is the bounded, read-only projection payload.
type RecoveryProjectionResponse struct {
	Exchange   string                   `json:"exchange"`
	MarketType string                   `json:"marketType"`
	Limit      int                      `json:"limit"`
	Counts     RecoveryProjectionCounts `json:"counts"`
	Cells      []RecoveryProjectionCell `json:"cells"`
	// PendingRepairs counts repair cells whose bucket is NOT the newest for their (symbol,
	// timeframe). They are real work but outside the grid partition, so they must not inflate
	// Counts; the cells stay in Cells and Truncated still bounds the listing.
	PendingRepairs int  `json:"pendingRepairs"`
	Truncated      bool `json:"truncated"`
}

// GetRecoveryProjection serves GET /api/recovery/projection?exchange=<id>&marketType=<type>&limit=<n>.
//
// It reads the engine's newest-bucket marks and the manager's parked repairs, writes nothing, and
// blocks nothing in the ingest path: both ports take short read locks and copy. The fleet comes
// from the same subscription source /api/subscriptions serves.
func (h *Handler) GetRecoveryProjection(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	exchange := strings.TrimSpace(query.Get("exchange"))
	if exchange == "" {
		writeJSON(h.log, w, http.StatusBadRequest, map[string]string{responseKeyError: "exchange is required"})
		return
	}
	rawMarketType := strings.TrimSpace(query.Get("marketType"))
	if rawMarketType == "" {
		writeJSON(h.log, w, http.StatusBadRequest, map[string]string{responseKeyError: "marketType is required"})
		return
	}
	marketType, err := market.ParseMarketType(rawMarketType)
	if err != nil {
		writeJSON(h.log, w, http.StatusBadRequest, map[string]string{responseKeyError: "invalid marketType"})
		return
	}
	if h.recoveryMarks == nil || h.pendingRepairs == nil || h.symbols == nil || h.tfReg == nil {
		writeJSON(h.log, w, http.StatusServiceUnavailable, map[string]string{
			responseKeyError: "recovery projection is not wired",
		})
		return
	}

	limit := recoveryProjectionLimit(query.Get("limit"))
	symbols, err := h.symbols.GetActiveSymbols(r.Context(), exchange, marketType.String())
	if err != nil {
		writeJSON(h.log, w, http.StatusInternalServerError, map[string]string{responseKeyError: err.Error()})
		return
	}
	timeframes := h.tfReg.All()
	marks := h.recoveryMarks.NewestBucketMarks(exchange, marketType.String(), symbols, timeframes)
	repairs := h.pendingRepairs.PendingRepairs(exchange, marketType.String(), recovery.PendingRepairSnapshotMax)

	writeJSON(h.log, w, http.StatusOK, buildRecoveryProjection(
		exchange, marketType.String(), symbols, timeframes, marks, repairs, limit, time.Now().UnixMilli(),
	))
}

// recoveryProjectionLimit clamps the request: absent or invalid keeps the default, and no value
// exceeds the hard cap.
func recoveryProjectionLimit(raw string) int {
	if raw == "" {
		return recoveryProjectionDefaultLimit
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		return recoveryProjectionDefaultLimit
	}
	if value > recoveryProjectionMaxLimit {
		return recoveryProjectionMaxLimit
	}
	return value
}

type projectionPair struct {
	symbol    string
	timeframe string
}

type projectionCellKey struct {
	symbol    string
	timeframe string
	bucket    int64
}

func buildRecoveryProjection(
	exchange, marketType string,
	symbols, timeframes []string,
	marks []engine.NewestBucketMark,
	repairs recovery.PendingRepairSnapshot,
	limit int,
	nowMs int64,
) RecoveryProjectionResponse {
	fleetSymbols := uniqueStrings(symbols)
	fleetTimeframes := uniqueStrings(timeframes)
	inFleetSymbol := make(map[string]struct{}, len(fleetSymbols))
	for _, symbol := range fleetSymbols {
		inFleetSymbol[symbol] = struct{}{}
	}
	inFleetTimeframe := make(map[string]struct{}, len(fleetTimeframes))
	for _, tf := range fleetTimeframes {
		inFleetTimeframe[tf] = struct{}{}
	}

	// The engine accessor returns at most one row per pair; keeping the newest defends the
	// projection against a caller that passes a duplicate fleet.
	markByPair := make(map[projectionPair]engine.NewestBucketMark, len(marks))
	for _, mark := range marks {
		pair := projectionPair{symbol: mark.Symbol, timeframe: mark.Timeframe}
		if existing, ok := markByPair[pair]; !ok || mark.Timestamp > existing.Timestamp {
			markByPair[pair] = mark
		}
	}

	// Only repairs inside the fleet can be cells. A repair for a symbol that left the
	// subscription list is not part of this scope's projection.
	repairByKey := make(map[projectionCellKey]recovery.PendingRepair, len(repairs.Repairs))
	for _, repair := range repairs.Repairs {
		if _, ok := inFleetSymbol[repair.Symbol]; !ok {
			continue
		}
		if _, ok := inFleetTimeframe[repair.Timeframe]; !ok {
			continue
		}
		key := projectionCellKey{symbol: repair.Symbol, timeframe: repair.Timeframe, bucket: repair.Bucket}
		if existing, ok := repairByKey[key]; ok {
			if existing.NextAttemptAt.IsZero() ||
				(!repair.NextAttemptAt.IsZero() && repair.NextAttemptAt.Before(existing.NextAttemptAt)) {
				repairByKey[key] = repair
			}
			continue
		}
		repairByKey[key] = repair
	}

	var counts RecoveryProjectionCounts
	// pendingRepairs counts repair cells OUTSIDE the grid (older buckets). Keeping them out of
	// counts is what makes the four states a partition: the production payload summed 6.494 for a
	// 4.000-cell grid because every old-bucket repair incremented IN_REPAIR again.
	pendingRepairs := 0
	allCells := make([]RecoveryProjectionCell, 0, len(marks)+len(repairByKey))

	for _, symbol := range fleetSymbols {
		for _, tf := range fleetTimeframes {
			pair := projectionPair{symbol: symbol, timeframe: tf}
			mark, hasMark := markByPair[pair]
			if !hasMark {
				// No bucket at all for this key: NO_DATA, never a false PROVEN.
				counts.NoData++
				continue
			}

			key := projectionCellKey{symbol: symbol, timeframe: tf, bucket: mark.Timestamp}
			if repair, pending := repairByKey[key]; pending {
				counts.InRepair++
				allCells = append(allCells, projectionCellFromRepair(repair, mark.Cause, nowMs))
				delete(repairByKey, key)
				continue
			}
			if mark.HasGap {
				counts.Unproven++
				allCells = append(allCells, RecoveryProjectionCell{
					Symbol:    symbol,
					Timeframe: tf,
					State:     projectionUnproven,
					Cause:     mark.Cause,
					Bucket:    mark.Timestamp,
					AgeMs:     bucketAge(nowMs, mark.Timestamp),
				})
				continue
			}
			counts.Proven++
		}
	}

	// A targeted repair can name an older bucket while the newest one is clean. It is a real
	// pending attempt, so it is a cell of its own; the newest bucket keeps the state its mark
	// proves. It is NOT a grid state: the grid cell for this pair was already counted above, so
	// counting the old repair again would make the states exceed symbols × timeframes.
	for _, repair := range repairByKey {
		pendingRepairs++
		allCells = append(allCells, projectionCellFromRepair(repair, "", nowMs))
	}

	// Worst-first: the oldest bucket has been unproven the longest. Ties are deterministic.
	sort.Slice(allCells, func(i, j int) bool {
		if allCells[i].Bucket != allCells[j].Bucket {
			return allCells[i].Bucket < allCells[j].Bucket
		}
		if allCells[i].Symbol != allCells[j].Symbol {
			return allCells[i].Symbol < allCells[j].Symbol
		}
		if allCells[i].Timeframe != allCells[j].Timeframe {
			return allCells[i].Timeframe < allCells[j].Timeframe
		}
		return allCells[i].State < allCells[j].State
	})

	truncated := len(allCells) > limit
	if truncated {
		allCells = allCells[:limit]
	}
	return RecoveryProjectionResponse{
		Exchange:       exchange,
		MarketType:     marketType,
		Limit:          limit,
		Counts:         counts,
		Cells:          allCells,
		PendingRepairs: pendingRepairs,
		Truncated:      truncated,
	}
}

func projectionCellFromRepair(repair recovery.PendingRepair, cause string, nowMs int64) RecoveryProjectionCell {
	cell := RecoveryProjectionCell{
		Symbol:           repair.Symbol,
		Timeframe:        repair.Timeframe,
		State:            projectionInRepair,
		Cause:            cause,
		Bucket:           repair.Bucket,
		AgeMs:            bucketAge(nowMs, repair.Bucket),
		Attempts:         repair.Attempts,
		LastFailureCause: repair.LastFailureCause,
	}
	if !repair.NextAttemptAt.IsZero() {
		cell.NextAttemptAt = repair.NextAttemptAt.UnixMilli()
	}
	if !repair.LastAttemptAt.IsZero() {
		cell.LastAttemptAt = repair.LastAttemptAt.UnixMilli()
	}
	return cell
}

func bucketAge(nowMs, bucketMs int64) int64 {
	age := nowMs - bucketMs
	if age < 0 {
		return 0
	}
	return age
}

func uniqueStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}
