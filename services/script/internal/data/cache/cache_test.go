package cache

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLimits(t *testing.T) {
	c := New[string, int](2, 3)
	c.Put("a", 1, 1)
	c.Put("b", 2, 1)
	v, ok := c.Get("a")
	require.True(t, ok)
	require.Equal(t, 1, v)
	c.Put("c", 3, 1)
	_, ok = c.Get("b")
	require.False(t, ok)
	c.Put("c", 4, 3)
	_, ok = c.Get("a")
	require.False(t, ok)
	v, ok = c.Get("c")
	require.True(t, ok)
	require.Equal(t, 4, v)
	c.Put("c", 3, 4)
	require.Empty(t, c.index)
}
