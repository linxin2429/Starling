package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

func TestTokenCoveredUntil(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.UnixMilli(1234567890))
	for _, ttl := range []time.Duration{15*time.Minute + 30*time.Second, 20 * time.Minute} {
		covered := tokenCoveredUntil(clk, ttl)
		for range 2 {
			at, err := covered(t.Context())
			require.NoError(t, err)
			assert.Equal(t, clk.Now().Add(-ttl-time.Minute), at)
			clk.Advance(time.Minute)
		}
	}
}

func TestTenantCoveredUntil(t *testing.T) {
	t.Parallel()
	failed := errors.New("读取失败")
	now := time.UnixMilli(1234567890)
	for _, tc := range []struct {
		synced time.Time
		err    error
		want   time.Time
	}{
		{now, nil, now.Add(-time.Hour)},
		{time.Time{}, nil, time.Time{}},
		{now, failed, time.Time{}},
	} {
		covered := tenantCoveredUntil(func(context.Context) (time.Time, error) { return tc.synced, tc.err })
		at, err := covered(t.Context())
		require.ErrorIs(t, err, tc.err)
		assert.Equal(t, tc.want, at)
	}
}
