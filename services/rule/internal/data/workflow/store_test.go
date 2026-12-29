package workflow

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestClaimRequiresWorkGuard(t *testing.T) {
	s := NewStore(Options{})
	tenant := idgen.NewString()
	_, ok, err := s.ClaimCron(t.Context(), tenant)
	require.False(t, ok)
	require.ErrorIs(t, err, unavailable(""))

	loads := 0
	s.WorkGuard = func(context.Context, string) (func(context.Context) error, error) {
		loads++
		return nil, nil
	}
	_, _, err = s.ClaimCron(db.WithTenant(t.Context(), idgen.NewString()), tenant)
	require.ErrorIs(t, err, denied())
	require.Zero(t, loads)
	_, ok, err = s.ClaimCron(t.Context(), tenant)
	require.False(t, ok)
	require.ErrorIs(t, err, unavailable(""))
	require.Equal(t, 1, loads)
}
