//go:build integration

package data

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

func TestHandoverMatrixCatalogBacklog(t *testing.T) {
	pools := testkit.Open(t)
	bus, _ := releaseBus(t, pools.App)
	m := &matrixCatalog{releaseReplica: openSurvivor(t, pools)}
	m.prepare(t, bus, 299*time.Second)
	late := m.point(m.C, m.cut.Add(-time.Millisecond))
	m.advance(t, m.cut)
	require.NoError(t, m.cat.Refresh(t.Context(), m.Tenant))
	_, err := m.runtime.Process(t.Context(), late)
	require.NoError(t, err)
	m.decision(t, late, m.q.Version.ID)
}
