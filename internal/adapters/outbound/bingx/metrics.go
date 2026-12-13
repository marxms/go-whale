package bingx

// Metrics is the optional drop-observability port. The zero value is a no-op,
// so a fixture built without metrics keeps working.
type Metrics struct {
	TradesDroppedClassified func(exchange, marketType, symbol string, partition int, reason string)
	// TradesDroppedClassifiedDelete removes every classified-drop series of one symbol
	// (all partitions and reasons). Cleanup is bound to Unsubscribe, not to a TTL: the vec
	// is keyed by symbol+partition+reason, so without it the cardinality follows the
	// history of subscribed symbols, and a re-subscribed symbol inherits the previous
	// subscription's counts under the same labels. The delete is idempotent, so repeated
	// teardown is safe.
	TradesDroppedClassifiedDelete func(exchange, marketType, symbol string)
}

func (m Metrics) incTradesDroppedClassified(exchange, marketType, symbol string, partition int, reason string) {
	if m.TradesDroppedClassified != nil {
		m.TradesDroppedClassified(exchange, marketType, symbol, partition, reason)
	}
}

func (m Metrics) deleteTradesDroppedClassified(exchange, marketType, symbol string) {
	if m.TradesDroppedClassifiedDelete != nil {
		m.TradesDroppedClassifiedDelete(exchange, marketType, symbol)
	}
}
