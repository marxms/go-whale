package redisstore

// Metrics is the Redis derivatives adapter's observability port. The zero value is a safe
// no-op.
type Metrics struct {
	SeriesNonFiniteDiscarded func(field string)
	// GapMarkClearedTotal counts durable candle rows whose HasGap mark was cleared by an
	// authoritative seed, by proof source.
	GapMarkClearedTotal func(source string)
}

func (m Metrics) incSeriesNonFiniteDiscarded(field string) {
	if m.SeriesNonFiniteDiscarded != nil {
		m.SeriesNonFiniteDiscarded(field)
	}
}

func (m Metrics) incGapMarkCleared(source string) {
	if m.GapMarkClearedTotal != nil {
		m.GapMarkClearedTotal(source)
	}
}
