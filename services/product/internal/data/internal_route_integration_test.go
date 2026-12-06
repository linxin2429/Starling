//go:build integration

package data_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/data"
	"github.com/linxin2429/Starling/services/product/internal/testutil"
)

func TestRouteReaderResolveProductKey(t *testing.T) {
	e := newRepoEnv(t)
	reader := data.NewRouteReader(data.New(e.db.App, e.clk, idgen.V7{}))
	tenant := idgen.New()
	p := e.create(t, newProduct(tenant, "路由"), emptyDoc(t))

	// 路由表是平台级表：不带租户（服务主体）或带其他租户的上下文都能读到（读取策略不受租户限制）
	for name, ctx := range map[string]context.Context{
		"无租户":  t.Context(),
		"其他租户": db.WithTenant(t.Context(), idgen.New().String()),
		"所属租户": db.WithTenant(t.Context(), tenant.String()),
	} {
		got, err := reader.ResolveProductKey(ctx, p.ProductKey)
		require.NoError(t, err, name)
		assert.Equal(t, biz.ProductRoute{TenantID: tenant, ProductID: p.ID}, got, name)
	}

	_, err := reader.ResolveProductKey(t.Context(), "ZZZZZZZZZZZ")
	assert.Equal(t, "PRODUCT_NOT_FOUND", errorx.ReasonOf(err))
	assert.Equal(t, "ZZZZZZZZZZZ", errorx.From(err).Metadata()["product_key"])

	// 写墓碑后视为不存在（键永不复用）
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		return e.routes.TombstoneRoute(ctx, tenant, p.ID)
	}))
	_, err = reader.ResolveProductKey(t.Context(), p.ProductKey)
	assert.Equal(t, "PRODUCT_NOT_FOUND", errorx.ReasonOf(err))

	// 数据库不可用时返回映射后的错误，不伪装为不存在
	closed := testClosedData(t, e)
	_, err = data.NewRouteReader(closed).ResolveProductKey(t.Context(), p.ProductKey)
	require.Error(t, err)
	assert.NotEqual(t, "PRODUCT_NOT_FOUND", errorx.ReasonOf(err))
}

// testClosedData 返回连接池已关闭的数据层。
func testClosedData(t *testing.T, e *repoEnv) *data.Data {
	t.Helper()
	pool, err := db.Open(t.Context(), testutil.Config(e.db.Database.AppDSN, e.db.Database.Password, nil))
	require.NoError(t, err)
	pool.Close()
	return data.New(pool, e.clk, idgen.V7{})
}

// interleavedClasses 在读取 Topic 类之前执行 before（模拟与 Topic 类变更交错）。
type interleavedClasses struct {
	biz.TopicClassRepo
	before func()
}

func (r interleavedClasses) ListTopicClasses(ctx context.Context, tenantID, productID uuid.UUID,
) ([]*biz.TopicClass, error) {
	r.before()
	return r.TopicClassRepo.ListTopicClasses(ctx, tenantID, productID)
}

// TestResolveConfigSnapshot 验证 ResolveProductConfig 的读取一致性（第 6.3 节）：读产品行之后、读 Topic 类之前提交的
// Topic 类变更不可见，返回的 revision 与 Topic 类属于同一快照（READ COMMITTED 下会得到「旧 revision 配新 Topic 类」）。
func TestResolveConfigSnapshot(t *testing.T) {
	e := newTCEnv(t)
	tenant := idgen.New()
	p := e.create(t, newProduct(tenant, "快照"), emptyDoc(t))
	owner := userCtx(t.Context(), tenant)
	_, err := e.uc.Create(owner, classInput(p, "a", biz.TopicAccessPub))
	require.NoError(t, err)

	dt := data.New(e.db.App, e.clk, idgen.V7{})
	var interleaved bool
	uc := biz.NewInternalUsecase(biz.InternalDeps{
		Tx: e.tx, Routes: data.NewRouteReader(dt), Products: e.products, ThingModels: data.NewThingModelRepo(dt),
		TopicClasses: interleavedClasses{TopicClassRepo: e.repo, before: func() {
			if interleaved {
				return
			}
			interleaved = true
			// 新事务（不在快照的 ctx 中）：新增 Topic 类并递增产品 revision，提交后才返回
			_, err := e.uc.Create(owner, classInput(p, "b", biz.TopicAccessSub))
			require.NoError(t, err)
		}},
	})
	got, err := uc.ResolveConfig(t.Context(), biz.ProductLookup{ProductKey: p.ProductKey})
	require.NoError(t, err)
	require.True(t, interleaved)
	assert.Equal(t, int64(2), got.Product.Revision, "快照中的产品 revision")
	require.Len(t, got.TopicClasses, 1, "快照之后提交的 Topic 类不可见")
	assert.Equal(t, "a", got.TopicClasses[0].Path)

	// 再次读取：新 revision 与新 Topic 类一起出现
	got, err = uc.ResolveConfig(t.Context(), biz.ProductLookup{TenantID: tenant, ProductID: p.ID})
	require.NoError(t, err)
	assert.Equal(t, int64(3), got.Product.Revision)
	assert.Len(t, got.TopicClasses, 2)
}
