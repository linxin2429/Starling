//go:build integration

package data_test

import (
	"context"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/data"
	"github.com/linxin2429/Starling/services/product/internal/service"
)

// unlimited 是始终放行的限流器（限流由 biz 单测覆盖）。
type unlimited struct{}

func (unlimited) Allow(context.Context, uuid.UUID) error { return nil }

// tmEnv 是物模型集成测试的环境：真实的仓储、outbox 事件、审计与用例。
type tmEnv struct {
	*repoEnv
	repo *data.ThingModelRepo
	uc   *biz.ThingModelUsecase
}

func newTMEnv(t *testing.T, quota biz.Quota) *tmEnv {
	t.Helper()
	e := newRepoEnv(t)
	dt := data.New(e.db.App, e.clk, idgen.V7{})
	m, err := data.NewMetrics(nil)
	require.NoError(t, err)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: e.clk, IDs: idgen.V7{}})
	eventCodec, auditCodec := aip.NewCodec("事件载荷"), aip.NewCodec("审计值")
	service.RegisterThingModelEvents(eventCodec)
	service.RegisterThingModelAudit(auditCodec)
	rec, err := audit.NewRecorder(data.ServiceName, writer, audit.WithClock(e.clk))
	require.NoError(t, err)
	repo := data.NewThingModelRepo(dt)
	return &tmEnv{repoEnv: e, repo: repo, uc: biz.NewThingModelUsecase(biz.ThingModelDeps{
		Tx: e.tx, Events: data.NewEventPublisher(dt, writer, eventCodec),
		Auditor: data.NewAuditor(dt, rec, auditCodec), Clock: e.clk, IDs: idgen.V7{}, Products: e.products,
		ThingModels: repo, Usage: e.usage, Schemas: service.StorageSchemaSizer{}, Compute: unlimited{},
		Publish: unlimited{}, Metrics: m, Quota: quota, TextExtThreshold: tsl.DefaultTextExtThreshold,
	})}
}

// userCtx 返回租户中用户主体的 context（审计操作者与 created_by）。
func userCtx(ctx context.Context, tenant uuid.UUID) context.Context {
	return principal.WithPrincipal(ctx, &principal.Principal{Type: principal.TypeUser, ID: "u1", TenantID: tenant.String()})
}

// newProductWithUsage 创建产品（空草稿）并按 CreateProduct 的口径计入租户用量。
func (e *tmEnv) newProductWithUsage(t *testing.T, tenant uuid.UUID, quota biz.Quota) *biz.Product {
	t.Helper()
	doc := emptyDoc(t)
	p := e.create(t, newProduct(tenant, "p"), doc)
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		return e.usage.AddProduct(ctx, tenant, biz.ProductOverheadBytes+int64(len(doc.Content)), quota)
	}))
	return p
}

func props(ids ...string) *tsl.Model {
	m := &tsl.Model{}
	for _, id := range ids {
		m.Properties = append(m.Properties, tsl.Property{
			Identifier: id, Name: id, AccessMode: tsl.ReadOnly, DataType: tsl.DataType{Type: tsl.TypeDouble},
		})
	}
	return m
}

func target(p *biz.Product) biz.DraftTarget {
	return biz.DraftTarget{TenantID: p.TenantID, ProductID: p.ID}
}

var tmQuota = biz.Quota{ProductsPerTenant: 100, TSLBytesPerTenant: 1 << 30, ThingModelVersionsPerProduct: 500}

// TestThingModelRepo 覆盖仓储：字节与摘要往返、条件更新、台账版本连续、版本读取与列表、数据损坏与较新格式。
func TestThingModelRepo(t *testing.T) {
	e := newTMEnv(t, tmQuota)
	tenant, other := idgen.New(), idgen.New()
	p := e.create(t, newProduct(tenant, "p"), emptyDoc(t))
	ctx := t.Context()
	in := func(fn func(ctx context.Context) error) error { return e.tx.InTx(ctx, tenant, fn) }

	docA := docOf(t, props("temperature"))
	l1 := planNext(t, &tsl.Ledger{}, props("temperature"), nil)
	var v1 *biz.ThingModelVersion
	require.NoError(t, in(func(ctx context.Context) error {
		d, err := e.repo.GetDraft(ctx, tenant, p.ID)
		require.NoError(t, err)
		next := *d
		next.Doc, next.BaseVersion = docA, 0
		updated, err := e.repo.UpdateDraft(ctx, &next)
		require.NoError(t, err)
		assert.Equal(t, d.Revision+1, updated.Revision)
		assert.Equal(t, docA, updated.Doc, "读出的字节与写入的相同")
		_, err = e.repo.UpdateDraft(ctx, &next)
		assert.ErrorIs(t, err, biz.ErrConflict, "revision 条件不满足")

		l, err := e.repo.GetLedger(ctx, tenant, p.ID)
		require.NoError(t, err)
		assert.Zero(t, l.Version())
		require.NoError(t, e.repo.SaveLedger(ctx, tenant, p.ID, l1))
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(e.repo.SaveLedger(ctx, tenant, p.ID, l1)), "版本不连续")
		got, err := e.repo.GetLedger(ctx, tenant, p.ID)
		require.NoError(t, err)
		assert.Equal(t, l1.Columns(), got.Columns(), "台账 jsonb 往返")

		v1, err = e.repo.InsertVersion(userCtx(ctx, tenant), &biz.ThingModelVersion{
			ID: idgen.New(), TenantID: tenant, ProductID: p.ID, Version: 1, Doc: docA, Description: "v1",
			RowBytes: 16, ColumnCount: 5, ChargedBytes: 100,
		})
		require.NoError(t, err)
		assert.Equal(t, "user:u1", v1.CreatedBy)
		return nil
	}))
	err := in(func(ctx context.Context) error {
		_, err := e.repo.InsertVersion(ctx, &biz.ThingModelVersion{
			ID: idgen.New(), TenantID: tenant, ProductID: p.ID, Version: 1, Doc: docA,
		})
		return err
	})
	assert.ErrorIs(t, err, biz.ErrConflict, "版本号唯一约束翻译为 CONFLICT")
	assert.Equal(t, "1", errorx.From(err).Metadata()["version"])
	require.NoError(t, in(func(ctx context.Context) error {
		updated, err := e.repo.SetThingModelVersion(ctx, tenant, p.ID, 1)
		require.NoError(t, err)
		assert.Equal(t, int64(1), updated.ThingModelVersion)
		assert.Equal(t, p.Revision+1, updated.Revision)
		return nil
	}))

	require.NoError(t, e.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
		got, err := e.repo.GetVersion(ctx, tenant, p.ID, v1.ID)
		require.NoError(t, err)
		assert.Equal(t, docA, got.Doc)
		assert.Equal(t, int64(100), got.ChargedBytes)
		assert.Equal(t, testNow, got.CreatedAt)
		sum, err := e.repo.GetVersionByNumber(ctx, tenant, p.ID, 1, false)
		require.NoError(t, err)
		assert.Empty(t, sum.Doc.Content, "只读摘要")
		assert.Equal(t, docA.SHA256, sum.Doc.SHA256)
		_, err = e.repo.GetVersionByNumber(ctx, tenant, p.ID, 2, true)
		assert.ErrorIs(t, err, biz.ErrThingModelVersionNotFound)
		_, err = e.repo.GetVersion(ctx, tenant, idgen.New(), v1.ID)
		assert.ErrorIs(t, err, biz.ErrThingModelVersionNotFound, "跨产品的子资源")
		return nil
	}))
	require.NoError(t, e.tx.InSnapshot(ctx, other, func(ctx context.Context) error {
		_, err := e.repo.GetVersion(ctx, tenant, p.ID, v1.ID)
		assert.ErrorIs(t, err, biz.ErrThingModelVersionNotFound, "他租户 BOLA（RLS）")
		return nil
	}))

	// 数据损坏：内容与摘要不一致返回 INTERNAL；台账 format 高于本副本支持的版本返回 UNAVAILABLE
	e.adminExec(t, "UPDATE product_tsl_draft SET content = content || ' ' WHERE product_id = $1", p.ID)
	e.adminExec(t, "UPDATE product_tsl_ledger SET ledger = jsonb_set(ledger, '{format}', '99') WHERE product_id = $1",
		p.ID)
	require.NoError(t, e.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
		_, err := e.repo.GetDraft(ctx, tenant, p.ID)
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
		_, err = e.repo.GetLedger(ctx, tenant, p.ID)
		assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
		return nil
	}))
	e.adminExec(t, "UPDATE product_tsl_ledger SET ledger = '{\"format\":1,\"version\":\"x\"}' WHERE product_id = $1", p.ID)
	require.NoError(t, e.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
		_, err := e.repo.GetLedger(ctx, tenant, p.ID)
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), "台账损坏")
		_, err = e.repo.GetDraft(ctx, tenant, idgen.New())
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), "草稿缺失")
		_, err = e.repo.GetLedger(ctx, tenant, idgen.New())
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), "台账缺失")
		return nil
	}))
}

func docOf(t *testing.T, m *tsl.Model) biz.ThingModelDoc {
	t.Helper()
	b, err := m.Marshal()
	require.NoError(t, err)
	return biz.ThingModelDoc{Content: b, SHA256: tsl.Digest(b)}
}

func planNext(t *testing.T, l *tsl.Ledger, m, prev *tsl.Model) *tsl.Ledger {
	t.Helper()
	p, err := l.Plan(m, tsl.PlanOptions{Previous: prev})
	require.NoError(t, err)
	require.Empty(t, p.Errors())
	return p.Next
}

// outboxPayloads 返回 subject（dom.*）的全部领域事件。
func (e *tmEnv) outboxPayloads(t *testing.T, subject string) []*eventv1.DomainEvent {
	t.Helper()
	rows, err := e.adminConn(t).Query(t.Context(),
		"SELECT payload FROM mq_outbox WHERE subject = $1 ORDER BY created_at, id", subject)
	require.NoError(t, err)
	raws, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	require.NoError(t, err)
	out := make([]*eventv1.DomainEvent, 0, len(raws))
	for _, raw := range raws {
		de := &eventv1.DomainEvent{}
		require.NoError(t, proto.Unmarshal(raw, de))
		out = append(out, de)
	}
	return out
}

// outboxCount 返回 subject 的 outbox 记录数。
func (e *tmEnv) outboxCount(t *testing.T, subject string) int {
	t.Helper()
	return e.countRows(t, "mq_outbox WHERE subject = $1", subject)
}

// TestThingModelPublishFlow 经用例走通：编辑草稿 → 发布（版本、台账、产品、事件、审计与计费同事务）→ 改类型被拒 →
// 回溯 → 删除要素需确认 → 再次发布。
func TestThingModelPublishFlow(t *testing.T) {
	e := newTMEnv(t, tmQuota)
	tenant := idgen.New()
	ctx := userCtx(t.Context(), tenant)
	p := e.newProductWithUsage(t, tenant, tmQuota)
	_, baseBytes := usageOf(t, e.repoEnv, tenant)

	ab := props("temperature", "humidity")
	d, err := e.uc.UpdateDraft(ctx, target(p), ab)
	require.NoError(t, err)
	_, bytes := usageOf(t, e.repoEnv, tenant)
	assert.Equal(t, baseBytes+int64(len(docOf(t, ab).Content)-len(emptyDoc(t).Content)), bytes, "按字节差计费")

	v1, err := e.uc.Publish(ctx, biz.PublishThingModelInput{
		DraftTarget: biz.DraftTarget{TenantID: tenant, ProductID: p.ID, ExpectedRevision: d.Revision},
		Description: "v1",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), v1.Version)
	got, err := e.get(t.Context(), tenant, p.ID)
	require.NoError(t, err)
	assert.Equal(t, int64(1), got.ThingModelVersion)
	assert.Equal(t, p.Revision+1, got.Revision)

	// 事件：tsl.published 携带累积存储 schema；product.changed 的 revision 与产品一致
	tp := e.outboxPayloads(t, "dom.product.tsl.published")
	require.Len(t, tp, 1)
	assert.Equal(t, int64(1), tp[0].GetAggregateVersion())
	payload := &productv1.TslPublishedPayload{}
	require.NoError(t, tp[0].GetPayload().UnmarshalTo(payload))
	assert.Equal(t, got.ProductKey, payload.GetProductKey())
	assert.Equal(t, docOf(t, ab).SHA256, payload.GetContentSha256())
	cols := payload.GetStorageSchema().GetColumns()
	require.Len(t, cols, 2)
	assert.Equal(t, "c_humidity", cols[0].GetColumnName())
	pc := e.outboxPayloads(t, "dom.product.product.changed")
	require.Len(t, pc, 1)
	changed := &productv1.ProductChangedPayload{}
	require.NoError(t, pc[0].GetPayload().UnmarshalTo(changed))
	assert.Equal(t, productv1.ProductChangedPayload_CHANGE_THING_MODEL_PUBLISHED, changed.GetChange())
	assert.Equal(t, got.Revision, changed.GetRevision())
	assert.Equal(t, 1, e.outboxCount(t, "audit.product.thing_model_version.published"))
	assert.Equal(t, 1, e.outboxCount(t, "audit.product.thing_model_draft.updated"))

	// 计费：版本文档 + 存储 schema 的编码字节
	var charged int64
	require.NoError(t, e.adminRow(t, "SELECT charged_bytes FROM product_tsl_version WHERE product_id = $1", p.ID).
		Scan(&charged))
	assert.Equal(t, int64(len(docOf(t, ab).Content)+proto.Size(payload.GetStorageSchema())), charged)
	_, after := usageOf(t, e.repoEnv, tenant)
	assert.Equal(t, bytes+charged, after)

	// 改类型被拒，草稿保存不受影响
	changedType := props("humidity")
	changedType.Properties = append(changedType.Properties, tsl.Property{
		Identifier: "temperature", Name: "t", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{Type: tsl.TypeInt},
	})
	_, err = e.uc.UpdateDraft(ctx, target(p), changedType)
	require.NoError(t, err)
	_, err = e.uc.Publish(ctx, biz.PublishThingModelInput{DraftTarget: target(p)})
	assert.Equal(t, "PRODUCT_TSL_INCOMPATIBLE", errorx.ReasonOf(err))

	// 回溯到 v1 后内容与最新版本相同；再删除 humidity 需确认
	d, err = e.uc.RevertDraft(ctx, target(p), v1.ID)
	require.NoError(t, err)
	assert.False(t, d.Changed)
	assert.Equal(t, int64(1), d.BaseVersion)
	_, err = e.uc.Publish(ctx, biz.PublishThingModelInput{DraftTarget: target(p)})
	assert.Equal(t, "PRODUCT_TSL_UNCHANGED", errorx.ReasonOf(err))
	_, err = e.uc.UpdateDraft(ctx, target(p), props("temperature"))
	require.NoError(t, err)
	_, err = e.uc.Publish(ctx, biz.PublishThingModelInput{DraftTarget: target(p)})
	assert.Equal(t, "PRODUCT_TSL_WARNINGS_NOT_ACKNOWLEDGED", errorx.ReasonOf(err))
	v2, err := e.uc.Publish(ctx, biz.PublishThingModelInput{DraftTarget: target(p), AcknowledgeWarnings: true})
	require.NoError(t, err)
	assert.Equal(t, int64(2), v2.Version)

	// 版本列表按版本号降序；导出原样返回存储的字节
	list, err := e.uc.ListVersions(ctx, tenant, p.ID, listing.Query{Page: listing.Page{Limit: 10}})
	require.NoError(t, err)
	require.Len(t, list, 2)
	assert.Equal(t, []int64{2, 1}, []int64{list[0].Version, list[1].Version})
	list, err = e.uc.ListVersions(ctx, tenant, p.ID, listing.Query{
		Filter: []listing.FilterCondition{{Field: "version", Op: listing.OpLe, Value: "1"}}, Page: listing.Page{Limit: 10},
	})
	require.NoError(t, err)
	require.Len(t, list, 1)
	exp, err := e.uc.ExportVersion(ctx, tenant, p.ID, v1.ID)
	require.NoError(t, err)
	assert.Equal(t, docOf(t, ab), exp.Doc)
	ledger := func() (version int64, cols int) {
		require.NoError(t, e.adminRow(t,
			"SELECT version, column_count FROM product_tsl_ledger WHERE product_id = $1", p.ID).Scan(&version, &cols))
		return version, cols
	}
	version, columns := ledger()
	assert.Equal(t, int64(2), version)
	assert.Equal(t, 1+2+tsl.TagColumns, columns, "已废弃的列保留")
}

// TestThingModelConcurrentPublish 覆盖同一产品的并发发布只产生连续版本号，以及发布与草稿更新交错时不出现死锁
// （一切写事务先锁产品行，D6）。
func TestThingModelConcurrentPublish(t *testing.T) {
	e := newTMEnv(t, tmQuota)
	tenant := idgen.New()
	ctx := userCtx(t.Context(), tenant)
	p := e.newProductWithUsage(t, tenant, tmQuota)

	var published atomic.Int64
	var g errgroup.Group
	for i := range 12 {
		g.Go(func() error {
			ids := []string{"base", fmt.Sprintf("p%d", i)}
			if _, err := e.uc.UpdateDraft(ctx, target(p), props(ids...)); err != nil {
				return fmt.Errorf("更新草稿 %d: %w", i, err)
			}
			_, err := e.uc.Publish(ctx, biz.PublishThingModelInput{DraftTarget: target(p), AcknowledgeWarnings: true})
			switch {
			case err == nil:
				published.Add(1)
				return nil
			case errorx.IsReason(err, "PRODUCT_TSL_UNCHANGED"):
				return nil
			default:
				return fmt.Errorf("发布 %d: %w", i, err)
			}
		})
	}
	require.NoError(t, g.Wait(), "没有死锁或其他失败")

	rows, err := e.adminConn(t).Query(t.Context(),
		"SELECT version FROM product_tsl_version WHERE product_id = $1 ORDER BY version", p.ID)
	require.NoError(t, err)
	versions, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	require.NoError(t, err)
	n := published.Load()
	require.Positive(t, n)
	want := make([]int64, n)
	for i := range want {
		want[i] = int64(i + 1)
	}
	assert.Equal(t, want, versions, "版本号连续")
	got, err := e.get(t.Context(), tenant, p.ID)
	require.NoError(t, err)
	assert.Equal(t, n, got.ThingModelVersion)
	var version int64
	require.NoError(t, e.adminRow(t, "SELECT version FROM product_tsl_ledger WHERE product_id = $1", p.ID).
		Scan(&version))
	assert.Equal(t, n, version)
	assert.Len(t, e.outboxPayloads(t, "dom.product.tsl.published"), int(n))
}

// TestThingModelStorageQuotaConcurrent 覆盖租户物模型存储配额边界：多个产品并发扩大草稿，tsl_bytes 不超过配额且与草稿字节一致。
func TestThingModelStorageQuotaConcurrent(t *testing.T) {
	big := &tsl.Model{}
	for i := range 40 {
		big.Properties = append(big.Properties, props(fmt.Sprintf("property_with_a_long_identifier_%02d", i)).Properties...)
	}
	growth := int64(len(docOf(t, big).Content) - len(emptyDoc(t).Content))
	const products = 8
	base := products * (biz.ProductOverheadBytes + int64(len(emptyDoc(t).Content)))
	quota := tmQuota
	quota.TSLBytesPerTenant = base + 3*growth + growth/2 // 只够 3 个产品扩大草稿
	e := newTMEnv(t, quota)
	tenant := idgen.New()
	ctx := userCtx(t.Context(), tenant)
	ps := make([]*biz.Product, products)
	for i := range ps {
		ps[i] = e.newProductWithUsage(t, tenant, quota)
	}

	var ok atomic.Int64
	var g errgroup.Group
	for _, p := range ps {
		g.Go(func() error {
			_, err := e.uc.UpdateDraft(ctx, target(p), big)
			switch {
			case err == nil:
				ok.Add(1)
				return nil
			case errorx.IsReason(err, errorx.ReasonQuotaExceeded):
				return nil
			default:
				return err
			}
		})
	}
	require.NoError(t, g.Wait())
	assert.Equal(t, int64(3), ok.Load())
	_, bytes := usageOf(t, e.repoEnv, tenant)
	assert.Equal(t, base+3*growth, bytes)
	assert.LessOrEqual(t, bytes, quota.TSLBytesPerTenant)
	var sum int64
	require.NoError(t, e.adminRow(t, "SELECT sum(octet_length(content)) FROM product_tsl_draft WHERE tenant_id = $1",
		tenant).Scan(&sum))
	assert.Equal(t, bytes, sum+products*biz.ProductOverheadBytes, "用量与草稿字节一致（被拒的写入已回滚）")
}

// TestPublish1000PropertiesLatency 在真实 PostgreSQL 上连续发布 1000 个属性的物模型并测量耗时（G4：P99 < 1s，设计第 12 节）：
// 每轮修改一个属性的显示名后发布（含解析、规划、版本 / 台账 / 草稿 / 产品写入、事件、审计与计费），断言版本号连续，
// 输出 P50 与最大值供改动记录登记。墙钟耗时随运行环境波动，不作断言（TEST-02）；纯计算部分由
// service 包的 BenchmarkPlan1000Properties 测量。
func TestPublish1000PropertiesLatency(t *testing.T) {
	quota := tmQuota
	quota.TSLBytesPerTenant, quota.ThingModelVersionsPerProduct = 1<<40, 1000
	e := newTMEnv(t, quota)
	tenant := idgen.New()
	ctx := userCtx(t.Context(), tenant)
	p := e.newProductWithUsage(t, tenant, quota)
	ids := make([]string, tsl.MaxProperties)
	for i := range ids {
		ids[i] = fmt.Sprintf("property_%04d", i)
	}
	m := props(ids...)
	const rounds = 30
	durations := make([]time.Duration, 0, rounds)
	for i := range rounds {
		m.Properties[0].Name = fmt.Sprintf("显示名 %d", i)
		_, err := e.uc.UpdateDraft(ctx, target(p), m)
		require.NoError(t, err)
		start := time.Now()
		v, err := e.uc.Publish(ctx, biz.PublishThingModelInput{DraftTarget: target(p)})
		durations = append(durations, time.Since(start))
		require.NoError(t, err)
		require.Equal(t, int64(i+1), v.Version)
	}
	slices.Sort(durations)
	t.Logf("1000 个属性的发布耗时：P50 %v，最大 %v（%d 轮）", durations[rounds/2], durations[rounds-1], rounds)
}
