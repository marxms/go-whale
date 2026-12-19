package binancesdk

// Metrics is the Binance adapter's observability port. Every field is a function so the
// owning package never imports Prometheus and a zero value is a usable no-op.
type Metrics struct {
	GoroutinesTotal              func(exchange, marketType string, n float64)
	ReconnectAttemptsTotal       func(exchange, marketType, reason string)
	ReconnectFailuresTotal       func(exchange, marketType string)
	DisconnectCauseTotal         func(exchange, marketType, cause string)
	LastMessageAgeSeconds        func(exchange, marketType string, age float64)
	PartitionStaleFraction       func(exchange, marketType, partition string, fraction float64)
	PartitionStaleFractionDelete func(exchange, marketType string)
	HealthState                  func(exchange, marketType string, state float64)
	MessagesInTotal              func(exchange, marketType string)
	TradesDroppedTotal           func(exchange, marketType string)
	TradesDroppedClassified      func(exchange, marketType, symbol string, partition int, reason string)
	// TradesDroppedClassifiedDelete removes every classified-drop series of one symbol
	// (all partitions and reasons). Cleanup is bound to Unsubscribe, not to a TTL: the
	// series is keyed by symbol+partition+reason, so a TTL would keep exporting a dead
	// symbol's losses and hand them to the next subscription under the same labels. The
	// delete is idempotent, so repeated teardown is safe.
	TradesDroppedClassifiedDelete func(exchange, marketType, symbol string)
	TradesIngestedTotal           func(exchange, marketType string)
	ReconnectSignalsDropped       func(exchange, marketType string)
	ResubscribeIncompleteTotal    func(exchange, marketType string, n float64)
	ResubscribeUnverifiedTotal    func(exchange, marketType string, n float64)
	DynamicSubscribeDeferredTotal func(exchange, marketType string)
	StarvationSuppressedTotal     func(exchange, marketType string)
	// EdgeBannedTotal counts new per-edge circuit breakers armed by short-lived peer closes.
	// It has no IP label: the cardinality belongs to the venue's DNS, not to the metric.
	EdgeBannedTotal func(exchange, marketType string)
	// PongErrorsTotal counts unanswered client pings (and failed pong writes) reported by the
	// transport's close evidence. Low cardinality: no edge/IP label.
	PongErrorsTotal func(exchange, marketType string, n float64)

	KlineFramesTotal     func(exchange, marketType string)
	KlineFramesRejected  func(exchange, marketType string)
	KlineSymbolsAttached func(exchange, marketType string, n float64)
	KlinePartitionFrame  func(exchange, marketType string, partition int)
	KlineRoute           func(exchange, marketType, route string)
	KlineInit            func(exchange, marketType string)
	// Kline transport discriminators, per partition. The partition id is finite for the life
	// of the feed and the cause set is closed, keeping cardinality bounded.
	KlineHandlerDurationSeconds     func(exchange, marketType string, partition int, seconds float64)
	KlinePongRTTSeconds             func(exchange, marketType string, partition int, seconds float64)
	KlinePongProcessingDelaySeconds func(exchange, marketType string, partition int, seconds float64)
	KlinePingOutstanding            func(exchange, marketType string, partition int, value float64)
	KlinePartitionRestart           func(exchange, marketType string, partition int, cause string)
	KlinePartitionRedialFailure     func(exchange, marketType string, partition int, cause string)
	// InitScope materializes the fixed-label series at zero before first resolution.
	InitScope func(exchange, marketType string)
}

func (m Metrics) incKlinePartitionFrame(exchange, marketType string, partition int) {
	if m.KlinePartitionFrame != nil {
		m.KlinePartitionFrame(exchange, marketType, partition)
	}
}

func (m Metrics) setKlineRoute(exchange, marketType, route string) {
	if m.KlineRoute != nil {
		m.KlineRoute(exchange, marketType, route)
	}
}

func (m Metrics) initScope(exchange, marketType string) {
	if m.InitScope != nil {
		m.InitScope(exchange, marketType)
	}
}

func (m Metrics) setGoroutines(exchange, marketType string, n float64) {
	if m.GoroutinesTotal != nil {
		m.GoroutinesTotal(exchange, marketType, n)
	}
}

func (m Metrics) incReconnectAttempt(exchange, marketType, reason string) {
	if m.ReconnectAttemptsTotal != nil {
		m.ReconnectAttemptsTotal(exchange, marketType, reason)
	}
}

func (m Metrics) incReconnectFailure(exchange, marketType string) {
	if m.ReconnectFailuresTotal != nil {
		m.ReconnectFailuresTotal(exchange, marketType)
	}
}

func (m Metrics) incDisconnectCause(exchange, marketType, cause string) {
	if m.DisconnectCauseTotal != nil {
		m.DisconnectCauseTotal(exchange, marketType, cause)
	}
}

func (m Metrics) setLastMessageAge(exchange, marketType string, age float64) {
	if m.LastMessageAgeSeconds != nil {
		m.LastMessageAgeSeconds(exchange, marketType, age)
	}
}

func (m Metrics) resetPartitionStale(exchange, marketType string) {
	if m.PartitionStaleFractionDelete != nil {
		m.PartitionStaleFractionDelete(exchange, marketType)
	}
}

func (m Metrics) setPartitionStale(exchange, marketType, partition string, fraction float64) {
	if m.PartitionStaleFraction != nil {
		m.PartitionStaleFraction(exchange, marketType, partition, fraction)
	}
}

func (m Metrics) setHealthState(exchange, marketType string, state float64) {
	if m.HealthState != nil {
		m.HealthState(exchange, marketType, state)
	}
}

func (m Metrics) incMessagesIn(exchange, marketType string) {
	if m.MessagesInTotal != nil {
		m.MessagesInTotal(exchange, marketType)
	}
}

func (m Metrics) incTradesDropped(exchange, marketType string) {
	if m.TradesDroppedTotal != nil {
		m.TradesDroppedTotal(exchange, marketType)
	}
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

func (m Metrics) incTradesIngested(exchange, marketType string) {
	if m.TradesIngestedTotal != nil {
		m.TradesIngestedTotal(exchange, marketType)
	}
}

func (m Metrics) incReconnectSignalDropped(exchange, marketType string) {
	if m.ReconnectSignalsDropped != nil {
		m.ReconnectSignalsDropped(exchange, marketType)
	}
}

func (m Metrics) addResubscribeIncomplete(exchange, marketType string, n float64) {
	if m.ResubscribeIncompleteTotal != nil {
		m.ResubscribeIncompleteTotal(exchange, marketType, n)
	}
}

func (m Metrics) addResubscribeUnverified(exchange, marketType string, n float64) {
	if m.ResubscribeUnverifiedTotal != nil {
		m.ResubscribeUnverifiedTotal(exchange, marketType, n)
	}
}

func (m Metrics) incDynamicSubscribeDeferred(exchange, marketType string) {
	if m.DynamicSubscribeDeferredTotal != nil {
		m.DynamicSubscribeDeferredTotal(exchange, marketType)
	}
}

func (m Metrics) incStarvationSuppressed(exchange, marketType string) {
	if m.StarvationSuppressedTotal != nil {
		m.StarvationSuppressedTotal(exchange, marketType)
	}
}

func (m Metrics) incEdgeBanned(exchange, marketType string) {
	if m.EdgeBannedTotal != nil {
		m.EdgeBannedTotal(exchange, marketType)
	}
}

func (m Metrics) addPongErrors(exchange, marketType string, n float64) {
	if m.PongErrorsTotal != nil {
		m.PongErrorsTotal(exchange, marketType, n)
	}
}

func (m Metrics) incKlineFrame(exchange, marketType string) {
	if m.KlineFramesTotal != nil {
		m.KlineFramesTotal(exchange, marketType)
	}
}

func (m Metrics) incKlineRejected(exchange, marketType string) {
	if m.KlineFramesRejected != nil {
		m.KlineFramesRejected(exchange, marketType)
	}
}

func (m Metrics) setKlineAttached(exchange, marketType string, n float64) {
	if m.KlineSymbolsAttached != nil {
		m.KlineSymbolsAttached(exchange, marketType, n)
	}
}

func (m Metrics) observeKlineHandlerDuration(exchange, marketType string, partition int, seconds float64) {
	if m.KlineHandlerDurationSeconds != nil {
		m.KlineHandlerDurationSeconds(exchange, marketType, partition, seconds)
	}
}

func (m Metrics) observeKlinePongRTT(exchange, marketType string, partition int, seconds float64) {
	if m.KlinePongRTTSeconds != nil {
		m.KlinePongRTTSeconds(exchange, marketType, partition, seconds)
	}
}

func (m Metrics) observeKlinePongProcessingDelay(exchange, marketType string, partition int, seconds float64) {
	if m.KlinePongProcessingDelaySeconds != nil {
		m.KlinePongProcessingDelaySeconds(exchange, marketType, partition, seconds)
	}
}

func (m Metrics) setKlinePingOutstanding(exchange, marketType string, partition int, value float64) {
	if m.KlinePingOutstanding != nil {
		m.KlinePingOutstanding(exchange, marketType, partition, value)
	}
}

// IncKlinePartitionRestart records one partition restart attempt with its bounded cause.
func (m Metrics) IncKlinePartitionRestart(exchange, marketType string, partition int, cause string) {
	if m.KlinePartitionRestart != nil {
		m.KlinePartitionRestart(exchange, marketType, partition, cause)
	}
}

// IncKlinePartitionRedialFailure records one failed partition redial with its bounded cause.
func (m Metrics) IncKlinePartitionRedialFailure(exchange, marketType string, partition int, cause string) {
	if m.KlinePartitionRedialFailure != nil {
		m.KlinePartitionRedialFailure(exchange, marketType, partition, cause)
	}
}
