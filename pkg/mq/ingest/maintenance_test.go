package ingest

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMaintenanceCostAndProbe(t *testing.T) {
	ctx := t.Context()
	s := newStore(t)
	cost := func(guard, plan int) {
		t.Helper()
		g, p := s.MaintenanceCost(0)
		require.Equal(t, guard, g)
		require.Equal(t, plan, p)
	}
	cost(3, 3)
	g := initial(t, s, 0)
	cost(1, 3)
	other := NewStoreFromJS(s.js)
	_, err := other.Select(ctx, g, 1, "ingress", []byte{7})
	require.NoError(t, err)
	_, err = other.Select(ctx, g, 5, "ingress", []byte{8})
	require.NoError(t, err)
	_, err = s.HasClosed(ctx, g, 1, 1)
	require.ErrorIs(t, err, ErrInvalid)
	g, err = s.AdvanceGuard(ctx, g, 4)
	require.NoError(t, err)
	before := s.js.Conn().Stats().OutMsgs
	found, err := s.HasClosed(ctx, g, 1, 4)
	require.NoError(t, err)
	require.True(t, found)
	require.EqualValues(t, 3, s.js.Conn().Stats().OutMsgs-before)
	cost(1, 1)
	_, err = s.Purge(ctx, g, 1, 4)
	require.NoError(t, err)
	before = s.js.Conn().Stats().OutMsgs
	found, err = s.HasClosed(ctx, g, 1, 4)
	require.NoError(t, err)
	require.False(t, found)
	require.EqualValues(t, 1, s.js.Conn().Stats().OutMsgs-before)
	plan, found, err := s.Lookup(ctx, g, 5, "ingress")
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, []byte{8}, plan.Data)
}

func TestMaintenanceProbeInvalid(t *testing.T) {
	for _, data := range []string{
		"", "{}", `{"state":{},"total":5}`, `{"error":{"code":400}}`,
		`{"state":{"subjects":{"other":1}}}`, `{"state":{"subjects":{"key.1":2}}}`,
	} {
		_, err := hasClosed([]byte(data), "key.>")
		require.Error(t, err)
	}
}
