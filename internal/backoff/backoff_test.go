package backoff

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNext(t *testing.T) {
	lo, hi := 2*time.Second, 30*time.Second
	var got []time.Duration
	var d time.Duration
	for range 6 {
		d = Next(d, lo, hi)
		got = append(got, d)
	}
	require.Equal(t, []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}, got)
}

func TestJitter(t *testing.T) {
	for range 1000 {
		j := Jitter(10 * time.Second)
		require.GreaterOrEqual(t, j, 8*time.Second)
		require.LessOrEqual(t, j, 12*time.Second)
	}
}
