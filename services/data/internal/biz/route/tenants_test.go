package route

import (
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestTenantRotationSnapshot(t *testing.T) {
	a, b := idgen.New(), idgen.New()
	c := &Cache{storage: map[uuid.UUID]Storage{a: {}, b: {}}}
	first := c.Tenants()
	require.Len(t, first, 2)
	require.Less(t, first[0].String(), first[1].String())
	require.ElementsMatch(t, []uuid.UUID{a, b}, first)
	slices.Reverse(first)
	require.NotEqual(t, first, c.Tenants())
}
