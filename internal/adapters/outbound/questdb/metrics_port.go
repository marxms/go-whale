package questdb

// Metrics is the QuestDB adapter's observability port. The zero value is a safe no-op.
type Metrics struct {
	DerivativesColdDegraded func(outcome string, n float64)
	ColdPipelineBlocked     func(v float64)
	ColdPipelinePendingRows func(v float64)
	// Quarantine is the permanent part of an unconfirmed DAY: a lost outcome leaves the retry
	// path forever, so cold_pipeline_blocked returning to 0 cannot be the last signal.
	ColdPipelineQuarantinedDays func(v float64)
	ColdPipelineQuarantinedRows func(v float64)
	ColdSeedNoopRows            func(n float64)
	ColdPipelineDropped         func(exchange, marketType string)
	// ColdDayFenceTotal counts DAY writes fenced mid-apply, by phase and a closed reason
	// (deadline_exceeded, canceled, other). It survives log rotation.
	ColdDayFenceTotal func(phase, reason string)
	// ColdDayAttemptTotal counts DAY resolution outcomes (apply or confirmed no-op)
	// by phase and result (success, fence), exposing retry rate separately from the
	// retained blocked gauge.
	ColdDayAttemptTotal func(phase, result string)
}

func (m Metrics) incColdPipelineDropped(exchange, marketType string) {
	if m.ColdPipelineDropped != nil {
		m.ColdPipelineDropped(exchange, marketType)
	}
}

func (m Metrics) addDerivativesColdDegraded(outcome string, n float64) {
	if m.DerivativesColdDegraded != nil {
		m.DerivativesColdDegraded(outcome, n)
	}
}

func (m Metrics) setColdPipelineBlocked(v float64) {
	if m.ColdPipelineBlocked != nil {
		m.ColdPipelineBlocked(v)
	}
}

func (m Metrics) setColdPipelinePendingRows(v float64) {
	if m.ColdPipelinePendingRows != nil {
		m.ColdPipelinePendingRows(v)
	}
}

func (m Metrics) setColdPipelineQuarantined(days, rows float64) {
	if m.ColdPipelineQuarantinedDays != nil {
		m.ColdPipelineQuarantinedDays(days)
	}
	if m.ColdPipelineQuarantinedRows != nil {
		m.ColdPipelineQuarantinedRows(rows)
	}
}

func (m Metrics) addColdSeedNoopRows(n float64) {
	if m.ColdSeedNoopRows != nil {
		m.ColdSeedNoopRows(n)
	}
}

func (m Metrics) incColdDayFence(phase, reason string) {
	if m.ColdDayFenceTotal != nil {
		m.ColdDayFenceTotal(phase, reason)
	}
}

func (m Metrics) incColdDayAttempt(phase, result string) {
	if m.ColdDayAttemptTotal != nil {
		m.ColdDayAttemptTotal(phase, result)
	}
}
