//go:build integration

package data_test

import (
	"context"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/data"
)

// keySeq 是按顺序返回固定键的 productKey 生成器（模拟冲突，D1）。
type keySeq struct {
	mu   sync.Mutex
	keys []string
}

func (s *keySeq) next() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := s.keys[0]
	if len(s.keys) > 1 {
		s.keys = s.keys[1:]
	}
	return k
}

func (s *keySeq) set(keys ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.keys = keys
}

func TestRouteAllocateKeyConflict(t *testing.T) {
	seq := &keySeq{keys: []string{"AAAAAAAAAAA"}}
	e := newRepoEnv(t, data.WithKeyGenerator(seq.next))
	ctx := t.Context()
	tenant, other := idgen.New(), idgen.New()

	first := e.create(t, newProduct(tenant, "first"), emptyDoc(t))
	assert.Equal(t, "AAAAAAAAAAA", first.ProductKey)

	// 第一个键已被他租户的产品占用：同一事务内换键，冲突不使事务中止，产品照常写入
	seq.set("AAAAAAAAAAA", "BBBBBBBBBBB")
	second := e.create(t, newProduct(other, "second"), emptyDoc(t))
	assert.Equal(t, "BBBBBBBBBBB", second.ProductKey)
	assert.InDelta(t, 1, e.metricValue(t, "iot_product_key_collisions_total"), 0)

	// 连续 3 次冲突返回 INTERNAL，事务回滚
	seq.set("AAAAAAAAAAA")
	p := newProduct(tenant, "third")
	err := e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		_, err := e.routes.AllocateKey(ctx, tenant, p.ID)
		return err
	})
	require.Error(t, err)
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	assert.Equal(t, "3", errorx.From(err).Metadata()["attempts"])
	assert.InDelta(t, 4, e.metricValue(t, "iot_product_key_collisions_total"), 0)
	assert.Equal(t, 2, e.countRows(t, "product_key_route"))

	// 路由行：所属租户与产品 ID 正确，墓碑只能写一次
	var owner, product uuid.UUID
	require.NoError(t, e.adminRow(t,
		"SELECT owner_tenant_id, product_id FROM product_key_route WHERE product_key = $1", "BBBBBBBBBBB").
		Scan(&owner, &product))
	assert.Equal(t, [2]uuid.UUID{other, second.ID}, [2]uuid.UUID{owner, product})
	require.NoError(t, e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		return e.routes.TombstoneRoute(ctx, tenant, first.ID)
	}))
	assert.Equal(t, 1, e.countRows(t, "product_key_route WHERE product_id = $1 AND deleted_at = $2", first.ID, testNow))
	err = e.tx.InTx(ctx, tenant, func(ctx context.Context) error { return e.routes.TombstoneRoute(ctx, tenant, first.ID) })
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), "已有墓碑")
	err = e.tx.InTx(ctx, tenant, func(ctx context.Context) error { return e.routes.TombstoneRoute(ctx, tenant, second.ID) })
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), "他租户的路由行对写入不可见")

	// 墓碑后的键不复用
	seq.set("AAAAAAAAAAA", "CCCCCCCCCCC")
	third := e.create(t, newProduct(tenant, "third"), emptyDoc(t))
	assert.Equal(t, "CCCCCCCCCCC", third.ProductKey)
}

// TestConcurrentCreateUniqueKeys 覆盖并发创建 1000 个产品：productKey 无重复，路由行与产品行一一对应。
func TestConcurrentCreateUniqueKeys(t *testing.T) {
	if testing.Short() {
		t.Skip("并发用例")
	}
	e := newRepoEnv(t)
	tenants := []uuid.UUID{idgen.New(), idgen.New(), idgen.New(), idgen.New()}
	const total, workers = 1000, 20
	var g errgroup.Group
	g.SetLimit(workers)
	var mu sync.Mutex
	keys := map[string]bool{}
	for i := range total {
		tenant := tenants[i%len(tenants)]
		g.Go(func() error {
			p := newProduct(tenant, "p")
			err := e.tx.InTx(context.Background(), tenant, func(ctx context.Context) error {
				key, err := e.routes.AllocateKey(ctx, tenant, p.ID)
				if err != nil {
					return err
				}
				p.ProductKey = key
				_, err = e.products.InsertProduct(ctx, p, biz.SealedSecret{Cipher: []byte("c"), KeyVersion: 1})
				return err
			})
			if err == nil {
				mu.Lock()
				keys[p.ProductKey] = true
				mu.Unlock()
			}
			return err
		})
	}
	require.NoError(t, g.Wait())
	assert.Len(t, keys, total, "productKey 无重复")
	assert.Equal(t, total, e.countRows(t, "product"))
	assert.Equal(t, total, e.countRows(t, "product_key_route r JOIN product p ON p.id = r.product_id "+
		"AND p.product_key = r.product_key AND p.tenant_id = r.owner_tenant_id"))
}

// TestRouteRollsBackWithProduct 验证键分配与产品写入共享事务。后者违反约束时路由不得残留。
func TestRouteRollsBackWithProduct(t *testing.T) {
	e := newRepoEnv(t)
	tenant := idgen.New()
	p := newProduct(tenant, "invalid")
	err := e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		key, err := e.routes.AllocateKey(ctx, tenant, p.ID)
		require.NoError(t, err)
		p.ProductKey = key
		// 违反产品显示名约束；写入前路由已分配。
		p.DisplayName = ""
		_, err = e.products.InsertProduct(ctx, p, biz.SealedSecret{Cipher: []byte("c"), KeyVersion: 1})
		return err
	})
	require.Error(t, err)
	assert.NotEmpty(t, p.ProductKey)
	assert.Zero(t, e.countRows(t, "product_key_route WHERE product_id = $1", p.ID))
}
