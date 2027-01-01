//go:build integration

package server

import (
	"context"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

type recoveryProduct struct {
	version int64
	unit    string
}

func (p recoveryProduct) Resolve(context.Context, schema.Key) (*schema.Storage, error) {
	return &schema.Storage{
		Version: p.version, Columns: []tsl.Column{{Name: "c_temp", Type: tsl.ColumnFloat, FirstVersion: 1}},
		ExtProperties: []tsl.ExtProperty{{Identifier: "Note", Encoding: tsl.ExtText}},
	}, nil
}

func (p recoveryProduct) Model(context.Context, schema.Key, int64) (*tsl.Model, error) {
	return &tsl.Model{Properties: []tsl.Property{
		{Identifier: "Temp", DataType: tsl.DataType{Type: tsl.TypeFloat, Float: &tsl.FloatSpecs{Unit: p.unit}}},
		{Identifier: "Note", DataType: tsl.DataType{Type: tsl.TypeText}},
	}}, nil
}

func TestModelRecovery(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cluster, err := pkgtest.StartDurablePostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cluster.Terminate()) })
	d := testutil.NewDB(t, cluster, clock.Real())
	now := clock.Real().Now().UTC().Truncate(time.Millisecond)
	i := recoveryInspector(t, now.Add(-time.Hour))
	r := newRecoveryRig(t, d, i)
	r.round(t)
	clk := clock.NewFake(now)
	r.job.Clock = clk
	key := schema.Key{TenantID: idgen.New(), ProductID: idgen.New()}
	e := pg.Evidence{DB: d.Writer, Clock: clk}
	setup := func(product recoveryProduct) schema.Directory {
		c := schema.NewCache(product, schema.Options{Clock: clk, Semantics: e})
		dir, err := c.Directory(ctx, key.TenantID, key.ProductID, product.version)
		require.NoError(t, err)
		r.job.Models = product
		return dir
	}
	require.False(t, setup(recoveryProduct{1, "C"})["Temp"].Frozen)
	cur := recoveryProduct{3, "K"}
	dir := setup(cur)
	require.True(t, dir["Temp"].Frozen)
	require.True(t, dir["Note"].Frozen)
	witness := coverage.ModelWitness{TenantID: key.TenantID, ProductID: key.ProductID, Path: "Temp"}
	other := witness
	other.TenantID = idgen.New()
	_, err = r.job.InspectModel(ctx, r.j.Epoch, &other)
	require.Error(t, err)
	manifest, err := r.job.InspectModel(ctx, r.j.Epoch, &witness)
	require.NoError(t, err)
	var req coverage.RecoveryRequest
	require.NoError(t, json.Unmarshal(manifest, &req))
	require.NotEqual(t, req.Model.Previous, req.Model.Digest)
	require.NotZero(t, req.Model.MirrorRevision)
	approval := r.approve(t, manifest)
	clk.Advance(302 * time.Second)
	require.Error(t, r.job.Apply(ctx, manifest, approval), "旧点可能恰好位于未来界")
	clk.Advance(time.Nanosecond)
	r.job.Models = recoveryProduct{4, "K"}
	require.Error(t, r.job.Apply(ctx, manifest, approval), "签署后产品版本变化")
	r.job.Models = cur
	require.NoError(t, r.job.Apply(ctx, manifest, approval))
	require.NoError(t, r.job.Apply(ctx, manifest, approval), "丢失提交结果后幂等复查")
	require.NoError(t, d.Migrator.InTx(db.WithTenant(ctx, key.TenantID.String()), func(ctx context.Context) error {
		const verify = `SELECT count(*) FROM data_coverage WHERE tenant_id=? AND product_id=? AND property_path='Temp'
  AND source IN ('raw','mirror') AND compatible_since=3 AND unit='K' AND frozen=false
  AND model_from=? AND complete_from>=model_from AND semantic_digest=decode(?,'hex')`
		var n int
		if err := d.Migrator.Conn(ctx).Raw(verify, key.TenantID, key.ProductID, now.Add(302*time.Second+time.Millisecond),
			req.Model.Digest).Scan(&n).Error; err != nil {
			return err
		}
		require.Equal(t, 2, n)
		return nil
	}))
	dir = setup(cur)
	require.False(t, dir["Temp"].Frozen)
	require.True(t, dir["Note"].Frozen)
	guard := pg.WriteModels{Evidence: e, Epoch: r.j.Epoch}
	f, _, err := schema.ResolvePath(ctx, cur, key, "Temp")
	require.NoError(t, err)
	paths := []ingest.ModelPath{
		{ProductID: key.ProductID, Version: 3, Field: f, Mirror: true},
		{ProductID: key.ProductID, Version: 1, Field: f, Mirror: true},
		{ProductID: key.ProductID, Field: f},
	}
	limits, err := guard.Limits(ctx, key.TenantID, paths)
	require.NoError(t, err)
	cut := now.Add(302*time.Second + time.Millisecond)
	require.Len(t, limits, 3)
	require.True(t, limits[paths[0]].Equal(cut))
	require.Zero(t, limits[paths[1]])
	require.Zero(t, limits[paths[2]])
	r.checkBoundaries(t, key, cut)
	_, err = r.job.InspectModel(ctx, r.j.Epoch, &witness)
	require.Error(t, err, "不能把已恢复的路径再次核定")
	witness.Path = "Note"
	manifest, err = r.job.InspectModel(ctx, r.j.Epoch, &witness)
	require.NoError(t, err)
	approval = r.approve(t, manifest)
	clk.Advance(303 * time.Second)
	require.NoError(t, r.job.Apply(ctx, manifest, approval))
	require.False(t, setup(cur)["Note"].Frozen)
	// 再次切换同一路径，前一次的旧边界不可被覆盖或忘记。
	next := recoveryProduct{4, "F"}
	require.True(t, setup(next)["Temp"].Frozen)
	witness.Path = "Temp"
	r.checkSecondBoundary(t, clk, &witness, cut)
	require.False(t, setup(next)["Temp"].Frozen)
}

func (r *recoveryRig) checkSecondBoundary(t *testing.T, clk *clock.Fake, m *coverage.ModelWitness, first time.Time) {
	t.Helper()
	ctx := t.Context()
	manifest, err := r.job.InspectModel(ctx, r.j.Epoch, m)
	require.NoError(t, err)
	approval := r.approve(t, manifest)
	clk.Advance(303 * time.Second)
	require.NoError(t, r.d.Writer.InTx(db.WithTenant(ctx, m.TenantID.String()), func(ctx context.Context) error {
		const change = `UPDATE data_coverage SET revision=revision+1 WHERE tenant_id=? AND product_id=?
  AND property_path=? AND source='raw'`
		return r.d.Writer.Conn(ctx).Exec(change, m.TenantID, m.ProductID, m.Path).Error
	}))
	require.ErrorIs(t, r.job.Apply(ctx, manifest, approval), coverage.ErrIdentity, "签署后源修订变化")
	manifest, err = r.job.InspectModel(ctx, r.j.Epoch, m)
	require.NoError(t, err)
	clk.Advance(303 * time.Second)
	require.NoError(t, r.job.Apply(ctx, manifest, r.approve(t, manifest)))
	last := clk.Now().UTC().Add(time.Millisecond - time.Nanosecond).Truncate(time.Millisecond)
	api := pg.Evidence{DB: r.d.App, Clock: clk}
	check := func(start, end time.Time) error {
		return api.CheckAggregate(ctx, m.TenantID, m.ProductID, []string{m.Path}, query.Range{Start: start, End: end})
	}
	require.NoError(t, check(first, last))
	require.ErrorIs(t, check(first.Add(-time.Millisecond), last), biz.ErrCoverageIncomplete)
	require.ErrorIs(t, check(first, last.Add(time.Millisecond)), biz.ErrCoverageIncomplete)
}

func TestModelRecoveryClient(t *testing.T) {
	r := writerRig{cfg: conf.DefaultConfig(), tenant: idgen.New(), product: idgen.New(), device: idgen.New()}
	r.keys(t)
	r.grpc(t)
	path := filepath.Join(t.TempDir(), "config.yaml")
	t.Setenv(conf.EnvPrefix+"APP__ENV", "test")
	t.Setenv(conf.EnvPrefix+"PRODUCT__TARGET", "")
	_, _, err := openRecoveryModel(t.Context(), path, clock.Real())
	require.Error(t, err)
	t.Setenv(conf.EnvPrefix+"PRODUCT__TARGET", r.cfg.Product.Target)
	t.Setenv(conf.EnvPrefix+"SERVICE_TOKEN__ACTIVE", "data1")
	keyFile := filepath.Join(t.TempDir(), "data.pem")
	require.NoError(t, os.WriteFile(keyFile, []byte(r.cfg.ServiceToken.Keys["data1"].PrivateKey), 0o600))
	t.Setenv(conf.EnvPrefix+"SERVICE_TOKEN__KEYS__DATA1__PRIVATE_KEY_FILE", keyFile)
	t.Setenv(conf.EnvPrefix+"PRINCIPAL_TOKEN__TTL", "10s")
	_, _, err = openRecoveryModel(t.Context(), path, clock.Real())
	require.Error(t, err, "签发时限不能短于提前刷新时间")
	t.Setenv(conf.EnvPrefix+"PRINCIPAL_TOKEN__TTL", "30s")
	source, closeConn, err := openRecoveryModel(t.Context(), path, clock.Real())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, closeConn(context.Background())) })
	key := schema.Key{TenantID: r.tenant, ProductID: r.product}
	_, v, err := schema.ResolvePath(t.Context(), source, key, "rpm")
	require.NoError(t, err)
	require.EqualValues(t, 1, v)
	r.products.version.Store(2)
	field, v, err := schema.ResolvePath(t.Context(), source, key, "voltage")
	require.NoError(t, err)
	require.EqualValues(t, 2, v)
	require.Equal(t, "c_voltage", field.Column)
	r.products.down.Store(true)
	_, _, err = schema.ResolvePath(t.Context(), source, key, "voltage")
	require.Error(t, err)
}

func (r *recoveryRig) checkBoundaries(t *testing.T, key schema.Key, cut time.Time) {
	t.Helper()
	api := pg.Evidence{DB: r.d.App, Clock: r.j.Clock}
	window := query.Range{Start: cut.Add(-time.Millisecond), End: cut.Add(time.Millisecond)}
	paths := []string{"Temp"}
	check := func(k schema.Key, rangeOf query.Range) error {
		return api.CheckAggregate(t.Context(), k.TenantID, k.ProductID, paths, rangeOf)
	}
	require.ErrorIs(t, check(key, window), biz.ErrCoverageIncomplete)
	require.NoError(t, check(key, query.Range{Start: window.Start, End: cut}))
	require.NoError(t, check(key, query.Range{Start: cut, End: window.End}))
	require.NoError(t, check(schema.Key{TenantID: idgen.New(), ProductID: key.ProductID}, window))
	require.NoError(t, check(schema.Key{TenantID: key.TenantID, ProductID: idgen.New()}, window))
	paths = []string{"Note"}
	require.ErrorIs(t, check(key, window), biz.ErrCoverageIncomplete, "只允许单独解除核准路径")
	// 两类常驻账号均无权伪造、抹除切点或查看审计摘要。
	for _, pool := range []*db.DB{r.d.Writer, r.d.App} {
		var writable bool
		const sql = `SELECT has_table_privilege('data_model_boundary','INSERT,UPDATE,DELETE')
  OR has_column_privilege('data_model_boundary','semantic_digest','SELECT')`
		require.NoError(t, pool.Conn(t.Context()).Raw(sql).Scan(&writable).Error)
		require.False(t, writable)
	}
}
