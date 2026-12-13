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

// 认证上下文与设备身份的点查询（设计第 6.7、6.12 节）：在租户只读事务内按 (product_id, name) 读取未删除、产品无墓碑的设备；
// 已删除、墓碑、他租户与不存在的设备都是 found=false。

// pointFixture 是点查询的数据集：一个产品下的正常、禁用、已删除设备，另有他租户的同名设备。
type pointFixture struct {
	tenant, product         uuid.UUID
	live, disabled, deleted *biz.Device
}

func newPointFixture(t *testing.T, e *deviceEnv) *pointFixture {
	t.Helper()
	f := &pointFixture{tenant: idgen.New(), product: idgen.New()}
	live := newDevice(f.tenant, f.product, "a1B2c3D4e5F", "dev-0001")
	live.OrgID = idgen.New()
	ds := e.insert(t, live, newDevice(f.tenant, f.product, "a1B2c3D4e5F", "dev-0002"),
		newDevice(f.tenant, f.product, "a1B2c3D4e5F", "dev-0003"))
	f.live, f.disabled, f.deleted = ds[0], ds[1], ds[2]
	e.exec(t, `UPDATE device SET enabled = false, revision = 5, credential_revision = 3 WHERE id = $1`, f.disabled.ID)
	e.exec(t, `UPDATE device SET deleted_at = now(), secret_cipher = NULL, key_version = NULL WHERE id = $1`,
		f.deleted.ID)
	e.insert(t, newDevice(idgen.New(), f.product, "a1B2c3D4e5F", "dev-0004")) // 他租户（同一产品 ID）的设备
	return f
}

// tombstone 给产品状态行写入墓碑。
func (f *pointFixture) tombstone(t *testing.T, e *deviceEnv) {
	t.Helper()
	e.exec(t, `UPDATE device_product_state SET tombstone_time = now(), product_delete_time = now()
WHERE tenant_id = $1 AND product_id = $2`, f.tenant, f.product)
}

func TestAuthContextRepo(t *testing.T) {
	e := newDeviceEnv(t)
	f := newPointFixture(t, e)
	repo := data.NewAuthContextRepo(e.data)
	get := func(tenant uuid.UUID, name string) (biz.AuthRecord, bool) {
		t.Helper()
		var (
			rec   biz.AuthRecord
			found bool
		)
		require.NoError(t, e.tx.InReadOnly(t.Context(), tenant, func(ctx context.Context) error {
			var err error
			rec, found, err = repo.GetAuthRecord(ctx, tenant, f.product, name)
			return err
		}))
		return rec, found
	}

	rec, found := get(f.tenant, "dev-0001")
	require.True(t, found)
	assert.Equal(t, biz.AuthRecord{
		DeviceID: f.live.ID, ProductID: f.product, Enabled: true, Revision: f.live.Revision,
		CredentialRevision: 1, Sealed: testSealed,
	}, rec)
	rec, found = get(f.tenant, "dev-0002")
	require.True(t, found, "禁用的设备照常返回")
	assert.False(t, rec.Enabled)
	assert.Equal(t, int64(5), rec.Revision)
	assert.Equal(t, int64(3), rec.CredentialRevision)

	for name, tc := range map[string]struct {
		tenant uuid.UUID
		device string
	}{
		"deleted":      {f.tenant, "dev-0003"},
		"absent":       {f.tenant, "dev-9999"},
		"other_tenant": {idgen.New(), "dev-0004"},
		"other_name":   {f.tenant, "dev-0004"},
	} {
		_, found := get(tc.tenant, tc.device)
		assert.False(t, found, name)
	}

	f.tombstone(t, e)
	_, found = get(f.tenant, "dev-0001")
	assert.False(t, found, "产品有墓碑时视为不存在")

	_, _, err := repo.GetAuthRecord(t.Context(), f.tenant, f.product, "dev-0001")
	require.Error(t, err, "事务外调用")
}

func TestAuthContextRepoInvalidCipher(t *testing.T) {
	e := newDeviceEnv(t)
	f := newPointFixture(t, e)
	e.exec(t, `UPDATE device SET secret_cipher = '\x' WHERE id = $1`, f.live.ID) // 表约束只要求非空值，不约束长度
	repo := data.NewAuthContextRepo(e.data)
	err := e.tx.InReadOnly(t.Context(), f.tenant, func(ctx context.Context) error {
		_, _, err := repo.GetAuthRecord(ctx, f.tenant, f.product, "dev-0001")
		return err
	})
	require.ErrorContains(t, err, "密文或密钥版本不合法", "未删除的设备缺少合法密文是数据损坏，不当作不存在")
}
