package derivatives

import "errors"

// ErrCanonicalBaselineUnavailable marks a canonical baseline that has not been built yet
// (for example a newly listed symbol, or a period the canonical source does not serve).
// It is a declared absence, distinct from a store/transport failure.
var ErrCanonicalBaselineUnavailable = errors.New("canonical baseline unavailable")
