//go:build integration

package data_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/data"
	"github.com/linxin2429/Starling/services/product/internal/testutil"
)

// repoEnv 是仓储集成测试的环境：迁移完成的独立库与全部 T2 仓储（运行时账号，受 RLS 约束）。
type repoEnv struct {
	db         *testutil.DB
	clk        *clock.Fake
	tx         *data.Transactor
	reg        *prometheus.Registry
	products   *data.ProductRepo
	routes     *data.RouteRepo
	usage      *data.UsageRepo
	init       *data.ProductInitRepo
	categories *data.CategoryRepo
	// admin 为超级用户连接（按需建立）。
	admin *pgx.Conn
}

func newRepoEnv(t *testing.T, opts ...data.RouteOption) *repoEnv {
	t.Helper()
	clk := clock.NewFake(testNow)
	d := testutil.NewDB(t, pg, clk)
	dt := data.New(d.App, clk, idgen.V7{})
	reg := prometheus.NewRegistry()
	m, err := data.NewMetrics(reg)
	require.NoError(t, err)
	return &repoEnv{
		db: d, clk: clk, tx: data.NewTransactor(dt), reg: reg, products: data.NewProductRepo(dt),
		routes: data.NewRouteRepo(dt, m, opts...), usage: data.NewUsageRepo(dt, m), init: data.NewProductInitRepo(dt),
		categories: data.NewCategoryRepo(dt),
	}
}

// metricValue 返回注册表中指标 name（标签 labels 为键值对）的取值；不存在时为 0。
func (e *repoEnv) metricValue(t *testing.T, name string, labels ...string) float64 {
	t.Helper()
	families, err := e.reg.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			if labelsMatch(m.GetLabel(), labels) {
				if c := m.GetCounter(); c != nil {
					return c.GetValue()
				}
				return float64(m.GetHistogram().GetSampleCount())
			}
		}
	}
	return 0
}

func labelsMatch(got []*dto.LabelPair, want []string) bool {
	for i := 0; i+1 < len(want); i += 2 {
		found := false
		for _, l := range got {
			if l.GetName() == want[i] && l.GetValue() == want[i+1] {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// newProduct 返回待写入的开发中产品（配置已补齐默认值）。
func newProduct(tenant uuid.UUID, name string) *biz.Product {
	return &biz.Product{
		ID: idgen.New(), TenantID: tenant,
		ProductSettings: biz.ProductSettings{
			DisplayName: name,
			Access:      biz.AccessConfig{TokenTTL: biz.DurationUnset, PasswordMaxTTL: biz.DurationUnset}.WithDefaults(),
			Runtime: biz.RuntimeConfig{
				HeartbeatInterval: biz.DurationUnset, OfflineDebounce: biz.DurationUnset, LateThreshold: biz.DurationUnset,
			}.WithDefaults(),
		},
		NodeType: biz.NodeDirect, DataFormat: biz.DataFormatAlinkJSON, State: biz.ProductDeveloping, Revision: 1,
	}
}

// create 在一个事务内分配 productKey、写入产品与初始草稿（与 CreateProduct 的写入顺序相同，不含事件与用量）。
func (e *repoEnv) create(t *testing.T, p *biz.Product, doc biz.ThingModelDoc) *biz.Product {
	t.Helper()
	var out *biz.Product
	require.NoError(t, e.tx.InTx(t.Context(), p.TenantID, func(ctx context.Context) error {
		key, err := e.routes.AllocateKey(ctx, p.TenantID, p.ID)
		if err != nil {
			return err
		}
		in := *p
		in.ProductKey = key
		if out, err = e.products.InsertProduct(ctx, &in, biz.SealedSecret{Cipher: []byte("ct"), KeyVersion: 1}); err != nil {
			return err
		}
		return e.init.InitThingModel(ctx, p.TenantID, p.ID, doc)
	}))
	return out
}

// get 在快照中读取产品。
func (e *repoEnv) get(ctx context.Context, tenant, id uuid.UUID) (*biz.Product, error) {
	var out *biz.Product
	err := e.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
		var err error
		out, err = e.products.GetProduct(ctx, tenant, id, biz.LockNone)
		return err
	})
	return out, err
}

func emptyDoc(t *testing.T) biz.ThingModelDoc {
	t.Helper()
	doc, err := biz.EmptyThingModel()
	require.NoError(t, err)
	return doc
}

func TestProductRepo(t *testing.T) {
	e := newRepoEnv(t)
	ctx := t.Context()
	tenant, other := idgen.New(), idgen.New()
	category := uuid.MustParse("00000000-0000-7000-8100-000000000002")

	a := newProduct(tenant, "温控器 A")
	a.CategoryID = category
	created := e.create(t, a, emptyDoc(t))
	assert.Len(t, created.ProductKey, data.ProductKeyLength)
	assert.Equal(t, "system:product", created.CreatedBy)
	assert.Equal(t, testNow, created.CreatedAt)
	e.create(t, newProduct(tenant, "网关 B"), emptyDoc(t))
	gw := newProduct(tenant, "温控器 C")
	gw.NodeType = biz.NodeGateway
	e.create(t, gw, emptyDoc(t))
	e.create(t, newProduct(other, "他租户"), emptyDoc(t))

	got, err := e.get(ctx, tenant, a.ID)
	require.NoError(t, err)
	assert.Equal(t, a.ProductSettings, got.ProductSettings, "配置默认值已落库")
	assert.Equal(t, category, got.CategoryID)
	_, err = e.get(ctx, other, a.ID)
	require.ErrorIs(t, err, biz.ErrProductNotFound, "他租户 BOLA")

	// 列表：过滤、排序、分页与计数
	list := func(q listing.Query) []string {
		var names []string
		require.NoError(t, e.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
			rows, err := e.products.ListProducts(ctx, tenant, q)
			for _, p := range rows {
				names = append(names, p.DisplayName)
			}
			return err
		}))
		return names
	}
	assert.Equal(t, []string{"网关 B", "温控器 C", "温控器 A"},
		list(listing.Query{OrderBy: []listing.OrderField{{Field: "display_name", Desc: true}}}))
	assert.Equal(t, []string{"温控器 A", "温控器 C"}, list(listing.Query{
		Filter:  []listing.FilterCondition{{Field: "display_name", Op: listing.OpEq, Value: "温控器", Prefix: true}},
		OrderBy: []listing.OrderField{{Field: "create_time"}},
	}))
	assert.Equal(t, []string{"温控器 C"}, list(listing.Query{
		Filter: []listing.FilterCondition{{Field: "node_type", Op: listing.OpEq, Value: "NODE_TYPE_GATEWAY"}},
	}))
	assert.Equal(t, []string{"温控器 A"}, list(listing.Query{Filter: []listing.FilterCondition{
		{Field: "category", Op: listing.OpEq, Value: category.String()},
		{Field: "state", Op: listing.OpEq, Value: "STATE_DEVELOPING"},
		{Field: "data_format", Op: listing.OpEq, Value: "DATA_FORMAT_ALINK_JSON"},
		{Field: "product_key", Op: listing.OpEq, Value: created.ProductKey},
	}}))
	assert.Len(t, list(listing.Query{Page: listing.Page{Offset: 1, Limit: 1}}), 1)
	var n int64
	require.NoError(t, e.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
		n, err = e.products.CountProducts(ctx, tenant, []listing.FilterCondition{
			{Field: "display_name", Op: listing.OpEq, Value: "温控器", Prefix: true},
		})
		return err
	}))
	assert.Equal(t, int64(2), n)
	require.Error(t, e.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
		_, err := e.products.ListProducts(ctx, tenant, listing.Query{
			Filter: []listing.FilterCondition{{Field: "state", Op: listing.OpEq, Value: "BOGUS"}},
		})
		return err
	}), "未知的枚举取值")
	require.Error(t, e.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
		_, err := e.products.CountProducts(ctx, tenant, []listing.FilterCondition{{Field: "x", Op: listing.OpEq}})
		return err
	}))
	require.Error(t, e.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
		_, err := e.products.ListProducts(ctx, tenant, listing.Query{OrderBy: []listing.OrderField{{Field: "x"}}})
		return err
	}))
}

func TestProductRepoUpdateSecretAndDelete(t *testing.T) {
	e := newRepoEnv(t)
	ctx := t.Context()
	tenant, other := idgen.New(), idgen.New()
	p := e.create(t, newProduct(tenant, "温控器"), emptyDoc(t))

	// 发布需要已发布的物模型版本（ck_product_published）：先模拟物模型发布
	e.adminExec(t, "UPDATE product SET thing_model_version = 2 WHERE id = $1", p.ID)
	e.clk.Advance(time.Minute)
	published := e.clk.Now()
	next := *p
	next.DisplayName, next.Description, next.State, next.PublishTime = "新名称", "描述", biz.ProductPublished, &published
	next.Runtime.DebugEnabled, next.Runtime.OfflineDebounce = true, 0
	var updated *biz.Product
	require.NoError(t, e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		if _, err := e.products.GetProduct(ctx, tenant, p.ID, biz.LockUpdate); err != nil {
			return err
		}
		var err error
		updated, err = e.products.UpdateProduct(ctx, &next)
		return err
	}))
	assert.Equal(t, int64(2), updated.Revision)
	assert.Equal(t, "新名称", updated.DisplayName)
	assert.Equal(t, biz.ProductPublished, updated.State)
	assert.Equal(t, published, *updated.PublishTime)
	assert.Equal(t, int64(2), updated.ThingModelVersion)
	assert.Equal(t, time.Duration(0), updated.Runtime.OfflineDebounce, "0 秒防抖原样保存")
	assert.Equal(t, published, updated.UpdatedAt)

	err := e.tx.InTx(ctx, other, func(ctx context.Context) error {
		bad := next
		bad.TenantID = other
		_, err := e.products.UpdateProduct(ctx, &bad)
		return err
	})
	require.ErrorIs(t, err, biz.ErrProductNotFound, "他租户不能更新")

	// 密钥只以密文读写
	var secret biz.SealedSecret
	require.NoError(t, e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		if _, err := e.products.UpdateSecret(ctx, tenant, p.ID, biz.SealedSecret{Cipher: []byte("new"), KeyVersion: 2}); err != nil {
			return err
		}
		var err error
		secret, err = e.products.GetSecret(ctx, tenant, p.ID)
		return err
	}))
	assert.Equal(t, biz.SealedSecret{Cipher: []byte("new"), KeyVersion: 2}, secret)
	err = e.tx.InSnapshot(ctx, other, func(ctx context.Context) error {
		_, err := e.products.GetSecret(ctx, other, p.ID)
		return err
	})
	require.ErrorIs(t, err, biz.ErrProductNotFound)

	// 软删除后任何读取都返回不存在
	var deleted *biz.Product
	require.NoError(t, e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		var err error
		deleted, err = e.products.SoftDeleteProduct(ctx, tenant, p.ID)
		return err
	}))
	assert.Equal(t, int64(4), deleted.Revision)
	_, err = e.get(ctx, tenant, p.ID)
	require.ErrorIs(t, err, biz.ErrProductNotFound)
	err = e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		_, err := e.products.SoftDeleteProduct(ctx, tenant, p.ID)
		return err
	})
	require.ErrorIs(t, err, biz.ErrProductNotFound)
	err = e.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
		_, err := e.products.GetSecret(ctx, tenant, p.ID)
		return err
	})
	require.ErrorIs(t, err, biz.ErrProductNotFound)
}

// TestProductConfigReadBack 覆盖配置 jsonb 含未知字段或缺少字段的行：可以读出并补齐默认值（PG-51）。
func TestProductConfigReadBack(t *testing.T) {
	e := newRepoEnv(t)
	ctx := t.Context()
	tenant := idgen.New()
	p := e.create(t, newProduct(tenant, "温控器"), emptyDoc(t))
	e.adminExec(t, `UPDATE product SET
access_config = '{"authTypes":["AUTH_TYPE_X509"],"jitpEnabled":true,"futureField":{"x":1}}',
runtime_config = '{"debugEnabled":true,"newMode":"FAST"}' WHERE id = $1`, p.ID)
	got, err := e.get(ctx, tenant, p.ID)
	require.NoError(t, err)
	wantAccess := biz.AccessConfig{
		AuthTypes: []biz.AuthType{biz.AuthX509}, JITPEnabled: true, TokenTTL: biz.DurationUnset,
		PasswordMaxTTL: biz.DurationUnset,
	}.WithDefaults()
	assert.Equal(t, wantAccess, got.Access)
	assert.True(t, got.Runtime.DebugEnabled)
	assert.Equal(t, biz.DefaultOfflineDebounce, got.Runtime.OfflineDebounce)
	assert.Equal(t, biz.ValidationStrict, got.Runtime.ValidationMode)

	// 无法解析的配置不静默放行
	e.adminExec(t, `UPDATE product SET runtime_config = '{"debugEnabled":"yes"}' WHERE id = $1`, p.ID)
	_, err = e.get(ctx, tenant, p.ID)
	require.Error(t, err)
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
}

// TestProductStoresOnlyCiphertext 覆盖库中只保存 productSecret 的密文（真实信封加密）。
func TestProductStoresOnlyCiphertext(t *testing.T) {
	e := newRepoEnv(t)
	ctx := t.Context()
	tenant := idgen.New()
	env := newEnvelope(t, e)
	secrets, err := data.NewProductSecrets(env)
	require.NoError(t, err)
	p := newProduct(tenant, "温控器")
	plain := secrets.Generate()
	sealed, err := secrets.Seal(ctx, tenant, p.ID, plain)
	require.NoError(t, err)
	require.NoError(t, e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		key, err := e.routes.AllocateKey(ctx, tenant, p.ID)
		if err != nil {
			return err
		}
		p.ProductKey = key
		_, err = e.products.InsertProduct(ctx, p, sealed)
		return err
	}))
	var stored []byte
	require.NoError(t, e.adminRow(t, "SELECT secret_cipher FROM product WHERE id = $1", p.ID).Scan(&stored))
	assert.NotContains(t, string(stored), plain, "库中只有密文")
	var got biz.SealedSecret
	require.NoError(t, e.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
		got, err = e.products.GetSecret(ctx, tenant, p.ID)
		return err
	}))
	opened, err := secrets.Open(ctx, tenant, p.ID, got)
	require.NoError(t, err)
	assert.Equal(t, plain, opened)
	_, err = secrets.Open(ctx, tenant, idgen.New(), got)
	require.Error(t, err, "AAD 绑定产品 ID：密文不能挪用到其他产品")
}

// newEnvelope 返回真实的信封加密：本地 KMS + DEKStore（独立连接池，与运行时装配相同）。
func newEnvelope(t *testing.T, e *repoEnv) *crypto.Envelope {
	t.Helper()
	pool, err := db.Open(t.Context(), testutil.Config(e.db.Database.AppDSN, e.db.Database.Password, nil),
		db.WithClock(e.clk))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	store, err := data.NewDEKStore(pool, e.clk, idgen.V7{})
	require.NoError(t, err)
	kms, err := crypto.NewKMS(crypto.KMSConfig{Provider: crypto.KMSProviderLocal, Local: crypto.LocalKMSConfig{
		Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey()),
	}}, nil)
	require.NoError(t, err)
	env, err := crypto.NewEnvelope(kms, store, e.clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	return env
}

// adminConn 返回测试库的超级用户连接（准备与核对数据，不受 RLS 约束；租户表 FORCE RLS，表 owner 也受约束）。
func (e *repoEnv) adminConn(t *testing.T) *pgx.Conn {
	t.Helper()
	if e.admin == nil {
		e.admin = adminConn(t, e.db)
	}
	return e.admin
}

// countRows 以超级用户统计满足条件的行数（参数占位符为 $n）。
func (e *repoEnv) countRows(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, e.adminConn(t).QueryRow(t.Context(), "SELECT count(*) FROM "+query, args...).Scan(&n))
	return n
}

// adminExec 以超级用户执行 SQL（参数占位符为 $n）。
func (e *repoEnv) adminExec(t *testing.T, query string, args ...any) {
	t.Helper()
	_, err := e.adminConn(t).Exec(t.Context(), query, args...)
	require.NoError(t, err)
}

// adminRow 以超级用户读取一行（参数占位符为 $n）。
func (e *repoEnv) adminRow(t *testing.T, query string, args ...any) pgx.Row {
	t.Helper()
	return e.adminConn(t).QueryRow(t.Context(), query, args...)
}

// execAs 在租户 tenant 的事务中以运行时账号执行 SQL（测试准备数据）。
func execAs(t *testing.T, e *repoEnv, tenant uuid.UUID, query string, args ...any) {
	t.Helper()
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		return e.db.App.Conn(ctx).Exec(query, args...).Error
	}))
}
