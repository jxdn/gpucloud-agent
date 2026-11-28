// Package backoff holds the retry timing shared by the agent's loops that
// talk to the hub (spec 09 §9.1-§9.3).
package backoff

import (
	"math/rand/v2"
	"time"
)

// Next doubles the previous backoff within [lo, hi].
func Next(prev, lo, hi time.Duration) time.Duration {
	if prev < lo {
		return lo
	}
	return min(prev*2, hi)
}

// Jitter spreads d by ±20 %, so agents restarted together don't retry in step.
func Jitter(d time.Duration) time.Duration {
	return time.Duration(float64(d) * (0.8 + 0.4*rand.Float64()))
}
