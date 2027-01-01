package pgbatch

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestRejectInvalidDeletion(t *testing.T) {
	base := Target{Table: "history", Key: []string{"id"}, Tenant: idgen.New(), TenantColumn: "tenant_id"}
	for _, change := range []func(*Target){
		func(q *Target) { q.Tenant = uuid.Nil },
		func(q *Target) { q.Table = "invalid.name" },
		func(q *Target) { q.IDs = []uuid.UUID{idgen.New()} },
		func(q *Target) { q.FilterColumn = "device_id" },
		func(q *Target) { q.Cursor = []string{"a", "b"} },
	} {
		q := base
		change(&q)
		_, err := Exists(nil, q)
		require.Error(t, err)
		_, err = Delete(nil, q, 100)
		require.Error(t, err)
	}
	_, err := Delete(nil, base, 1001)
	require.Error(t, err)
}
