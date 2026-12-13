//go:build integration

package data_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
)

func TestIdentityRepo(t *testing.T) {
	e := newDeviceEnv(t)
	f := newPointFixture(t, e)
	repo := data.NewIdentityRepo(e.data)
	get := func(tenant uuid.UUID, name string) (biz.IdentityRecord, bool) {
		t.Helper()
		var (
			rec   biz.IdentityRecord
			found bool
		)
		require.NoError(t, e.tx.InReadOnly(t.Context(), tenant, func(ctx context.Context) error {
			var err error
			rec, found, err = repo.GetIdentity(ctx, tenant, f.product, name)
			return err
		}))
		return rec, found
	}

	rec, found := get(f.tenant, "dev-0001")
	require.True(t, found)
	assert.Equal(t, biz.IdentityRecord{
		DeviceID: f.live.ID, ProductID: f.product, Enabled: true,
		Owner: biz.Owner{TenantID: f.tenant, OrgID: f.live.OrgID, CreatedBy: f.live.CreatedBy},
	}, rec, "归属含部门与创建者")
	rec, found = get(f.tenant, "dev-0002")
	require.True(t, found, "禁用的设备照常返回")
	assert.False(t, rec.Enabled)
	assert.Equal(t, uuid.Nil, rec.Owner.OrgID, "未指定部门")

	for name, tc := range map[string]struct {
		tenant uuid.UUID
		device string
	}{
		"deleted":      {f.tenant, "dev-0003"},
		"absent":       {f.tenant, "dev-9999"},
		"other_tenant": {idgen.New(), "dev-0004"},
	} {
		_, found := get(tc.tenant, tc.device)
		assert.False(t, found, name)
	}
	f.tombstone(t, e)
	_, found = get(f.tenant, "dev-0001")
	assert.False(t, found, "产品有墓碑时视为不存在")

	_, _, err := repo.GetIdentity(t.Context(), f.tenant, f.product, "dev-0001")
	require.Error(t, err, "事务外调用")
}
