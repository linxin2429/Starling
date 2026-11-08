package authn

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
)

func TestMemoryNonceStore(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	clk := clock.NewFake(testStart)
	s, err := NewMemoryNonceStore(clk, 2)
	require.NoError(t, err)

	ok, err := s.Claim(ctx, "a", time.Minute)
	require.NoError(t, err)
	assert.True(t, ok)
	ok, err = s.Claim(ctx, "a", time.Minute)
	require.NoError(t, err)
	assert.False(t, ok, "重放")

	ok, err = s.Claim(ctx, "b", 2*time.Minute)
	require.NoError(t, err)
	assert.True(t, ok)
	_, err = s.Claim(ctx, "c", time.Minute)
	require.ErrorIs(t, err, ErrNonceStoreFull)

	clk.Advance(time.Minute)
	assert.Equal(t, 2, s.Len(), "惰性清理")
	ok, err = s.Claim(ctx, "a", time.Minute)
	require.NoError(t, err)
	assert.True(t, ok, "过期后可再次占用")
	assert.Equal(t, 2, s.Len())

	clk.Advance(2 * time.Minute)
	ok, err = s.Claim(ctx, "c", time.Minute)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, 1, s.Len(), "a、b 均已过期并被清理")

	_, err = s.Claim(ctx, "d", 0)
	require.Error(t, err)
	_, err = NewMemoryNonceStore(clk, 0)
	require.Error(t, err)
	_, err = NewMemoryNonceStore(nil, 1)
	require.Error(t, err)
}

func TestValkeyNonceStoreValidation(t *testing.T) {
	t.Parallel()
	_, err := NewValkeyNonceStore(nil, "")
	require.Error(t, err)
}
