package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestNextSampleDelay(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 7, 0, 59, 0, 0, time.FixedZone("UTC+8", 8*60*60))
	for _, tc := range []struct{ offset, want time.Duration }{
		{0, 30 * time.Second},
		{29 * time.Second, time.Second},
		{30 * time.Second, time.Minute},
		{59*time.Second + 500*time.Millisecond, 30*time.Second + 500*time.Millisecond},
	} {
		assert.Equal(t, tc.want, nextSampleDelay(now.Add(tc.offset)))
	}
}
