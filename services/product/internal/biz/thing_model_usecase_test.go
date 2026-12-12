package biz_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/biz/mock"
)

var (
	tmProductID = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000bb")
	versionID   = uuid.MustParse("0193a1b2-0000-7000-8000-000000000001") // seqIDs 的第一个 ID
	errLimited  = errorx.ResourceExhausted(errorx.ReasonRateLimited, "限流")
)

// schemaSizer 是固定字节数的存储 schema 计量。
type schemaSizer int

func (s schemaSizer) StorageSchemaBytes(*tsl.Ledger) int { return int(s) }

const testSchemaBytes = 120

// tmEnv 是物模型用例的测试环境：真实用例 + mock 仓储与端口。
type tmEnv struct {
	products *mock.MockProductRepo
	repo     *mock.MockThingModelRepo
	usage    *mock.MockUsageRepo
	events   *mock.MockEventPublisher
	auditor  *mock.MockAuditor
	metrics  *mock.MockThingModelMetrics
	compute  *mock.MockRateLimiter
	publish  *mock.MockRateLimiter
	clk      *clock.Fake
	quota    biz.Quota
	uc       *biz.ThingModelUsecase
	ctx      context.Context
}

func newTMEnv(t *testing.T) *tmEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &tmEnv{
		products: mock.NewMockProductRepo(ctrl), repo: mock.NewMockThingModelRepo(ctrl),
		usage: mock.NewMockUsageRepo(ctrl), events: mock.NewMockEventPublisher(ctrl),
		auditor: mock.NewMockAuditor(ctrl), metrics: mock.NewMockThingModelMetrics(ctrl),
		compute: mock.NewMockRateLimiter(ctrl), publish: mock.NewMockRateLimiter(ctrl), clk: clock.NewFake(testNow),
		quota: biz.Quota{TSLBytesPerTenant: 1 << 30, ThingModelVersionsPerProduct: 3}, ctx: userCtx(testTenant),
	}
	e.uc = biz.NewThingModelUsecase(biz.ThingModelDeps{
		Tx: directTx{}, Events: e.events, Auditor: e.auditor, Clock: e.clk, IDs: &seqIDs{},
		Products: e.products, ThingModels: e.repo, Usage: e.usage, Schemas: schemaSizer(testSchemaBytes),
		Compute: e.compute, Publish: e.publish, Metrics: e.metrics, Quota: e.quota,
		TextExtThreshold: tsl.DefaultTextExtThreshold,
	})
	return e
}

// 测试物模型。
func doubleProp(id string) tsl.Property {
	return tsl.Property{
		Identifier: id, Name: id, AccessMode: tsl.ReadOnly, DataType: tsl.DataType{Type: tsl.TypeDouble},
	}
}

func modelOf(props ...tsl.Property) *tsl.Model { return &tsl.Model{Properties: props} }

func docOf(t *testing.T, m *tsl.Model) biz.ThingModelDoc {
	t.Helper()
	b, err := m.Marshal()
	require.NoError(t, err)
	return biz.ThingModelDoc{Content: b, SHA256: tsl.Digest(b)}
}

// ledgerOf 返回依次发布 models 后的台账。
func ledgerOf(t *testing.T, models ...*tsl.Model) *tsl.Ledger {
	t.Helper()
	l := &tsl.Ledger{}
	var prev *tsl.Model
	for _, m := range models {
		p, err := l.Plan(m, tsl.PlanOptions{Previous: prev})
		require.NoError(t, err)
		require.Empty(t, p.Errors())
		l, prev = p.Next, m
	}
	return l
}

func productAt(version int64) *biz.Product {
	p := storedProduct(tmProductID)
	p.ThingModelVersion = version
	return p
}

func draftOf(doc biz.ThingModelDoc, base int64) *biz.ThingModelDraft {
	return &biz.ThingModelDraft{
		TenantID: testTenant, ProductID: tmProductID, Doc: doc, BaseVersion: base, Revision: 5, UpdatedAt: testNow,
	}
}

func versionOf(n int64, doc biz.ThingModelDoc) *biz.ThingModelVersion {
	return &biz.ThingModelVersion{
		ID: uuid.MustParse(fmt.Sprintf("0193a1b2-0000-7000-9000-%012d", n)), TenantID: testTenant,
		ProductID: tmProductID, Version: n, Doc: doc, CreatedAt: testNow,
	}
}

func (e *tmEnv) allowCompute() { e.compute.EXPECT().Allow(gomock.Any(), testTenant).Return(nil) }

func (e *tmEnv) allowPublish() {
	e.allowCompute()
	e.publish.EXPECT().Allow(gomock.Any(), testTenant).Return(nil)
}

// expectBasis 期望发布或试算读取产品、草稿、台账与最新版本（latest 为 nil 表示尚未发布）。
func (e *tmEnv) expectBasis(p *biz.Product, lock biz.LockMode, d *biz.ThingModelDraft, l *tsl.Ledger,
	latest *biz.ThingModelVersion,
) {
	e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, lock).Return(p, nil)
	e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(d, nil)
	e.repo.EXPECT().GetLedger(gomock.Any(), testTenant, tmProductID).Return(l, nil)
	if latest != nil {
		e.repo.EXPECT().GetVersionByNumber(gomock.Any(), testTenant, tmProductID, latest.Version, true).
			Return(latest, nil)
	}
}

func (e *tmEnv) expectPublishMetrics(result string) {
	e.metrics.EXPECT().TSLPublishDuration(gomock.Any(), gomock.Any())
	if result != "" {
		e.metrics.EXPECT().TSLPublished(result)
	}
}

// expectWrite 期望一次成功发布的写入（版本号 version），返回写入的版本与台账的观察结果。
func (e *tmEnv) expectWrite(t *testing.T, p *biz.Product, d *biz.ThingModelDraft, version int64) *biz.ThingModelVersion {
	t.Helper()
	charged := int64(len(d.Doc.Content) + testSchemaBytes)
	var inserted biz.ThingModelVersion
	updated := *p
	updated.ThingModelVersion, updated.Revision = version, p.Revision+1
	gomock.InOrder(
		e.repo.EXPECT().InsertVersion(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, v *biz.ThingModelVersion) (*biz.ThingModelVersion, error) {
				inserted = *v
				out := *v
				out.CreatedAt, out.CreatedBy = testNow, "user:u1"
				return &out, nil
			}),
		e.repo.EXPECT().SaveLedger(gomock.Any(), testTenant, tmProductID, gomock.Any()).DoAndReturn(
			func(_ context.Context, _, _ uuid.UUID, l *tsl.Ledger) error {
				assert.Equal(t, version, l.Version())
				return nil
			}),
		e.repo.EXPECT().UpdateDraft(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, next *biz.ThingModelDraft) (*biz.ThingModelDraft, error) {
				assert.Equal(t, version, next.BaseVersion, "草稿 base_version 为新版本号")
				assert.Equal(t, d.Revision, next.Revision)
				assert.Equal(t, d.Doc, next.Doc)
				return next, nil
			}),
		e.repo.EXPECT().SetThingModelVersion(gomock.Any(), testTenant, tmProductID, version).Return(&updated, nil),
		e.events.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, evs ...biz.Event) error {
				require.Len(t, evs, 2)
				tp, ok := evs[0].Payload.(biz.TslPublished)
				require.True(t, ok)
				assert.Equal(t, version, evs[0].AggregateVersion)
				assert.Equal(t, version, tp.Version)
				assert.Equal(t, d.Doc.SHA256, tp.ContentSHA256)
				assert.Equal(t, version, tp.Ledger.Version())
				pc, ok := evs[1].Payload.(biz.ProductChanged)
				require.True(t, ok)
				assert.Equal(t, biz.ChangeThingModelPublished, pc.Change)
				assert.Equal(t, updated.Revision, pc.Revision)
				assert.Equal(t, updated.Revision, evs[1].AggregateVersion)
				assert.Equal(t, version, pc.ThingModelVersion)
				return nil
			}),
		e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, entries ...biz.AuditEntry) error {
				require.Len(t, entries, 1)
				a := entries[0]
				assert.Equal(t, "thing_model_version", a.Entity)
				assert.Equal(t, "published", a.Action)
				assert.Equal(t, biz.ThingModelVersionResourceName(tmProductID, versionID), a.ResourceName)
				assert.Nil(t, a.Old)
				assert.Equal(t, version, a.New.(biz.ThingModelAudit).Version)
				return nil
			}),
		e.usage.EXPECT().AdjustTSLBytes(gomock.Any(), testTenant, charged, e.quota.TSLBytesPerTenant).Return(nil),
	)
	return &inserted
}

func TestThingModelPublish(t *testing.T) {
	t.Parallel()
	a := modelOf(doubleProp("temperature"))
	ab := modelOf(doubleProp("temperature"), doubleProp("humidity"))

	t.Run("首次发布写入版本、台账、草稿与产品并计费", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		d := draftOf(docOf(t, a), 0)
		e.allowPublish()
		e.expectBasis(productAt(0), biz.LockUpdate, d, &tsl.Ledger{}, nil)
		inserted := e.expectWrite(t, productAt(0), d, 1)
		e.expectPublishMetrics(biz.PublishResultPublished)
		e.metrics.EXPECT().TSLRowBudget(float64(tsl.TimestampBytes+8) / tsl.RowBudgetBytes)
		v, err := e.uc.Publish(e.ctx, biz.PublishThingModelInput{
			DraftTarget: biz.DraftTarget{TenantID: testTenant, ProductID: tmProductID, ExpectedRevision: 5},
			Description: "首发",
		})
		require.NoError(t, err)
		assert.Equal(t, int64(1), v.Version)
		assert.Equal(t, "首发", inserted.Description)
		assert.Equal(t, int64(len(d.Doc.Content)+testSchemaBytes), inserted.ChargedBytes, "文档 + 存储 schema")
		assert.Equal(t, tsl.TimestampBytes+8, inserted.RowBytes)
		assert.Equal(t, 1+1+tsl.TagColumns, inserted.ColumnCount)
		assert.Equal(t, d.Doc, inserted.Doc, "版本内容取草稿存储的字节")
		assert.Equal(t, a, v.Model)
	})

	t.Run("回溯后再发布：删除的要素为收紧项，确认后生成新版本", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		d := draftOf(docOf(t, a), 1) // 回溯到 v1（只有 temperature）
		latest := versionOf(2, docOf(t, ab))
		e.allowPublish()
		e.expectBasis(productAt(2), biz.LockUpdate, d, ledgerOf(t, a, ab), latest)
		e.expectWrite(t, productAt(2), d, 3)
		e.expectPublishMetrics(biz.PublishResultPublished)
		e.metrics.EXPECT().TSLRowBudget(gomock.Any())
		v, err := e.uc.Publish(e.ctx, biz.PublishThingModelInput{
			DraftTarget:         biz.DraftTarget{TenantID: testTenant, ProductID: tmProductID},
			AcknowledgeWarnings: true,
		})
		require.NoError(t, err)
		assert.Equal(t, int64(3), v.Version)
	})
}

func TestThingModelPublishRejected(t *testing.T) {
	t.Parallel()
	a := modelOf(doubleProp("temperature"))
	ab := modelOf(doubleProp("temperature"), doubleProp("humidity"))
	typeChanged := modelOf(tsl.Property{
		Identifier: "temperature", Name: "t", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{Type: tsl.TypeInt},
	})
	// 只有一个 text(5000) 字段的 struct：Validate 通过，写入 prop_ext 后最坏编码长度超限（Plan 报告）
	bigStruct := modelOf(tsl.Property{
		Identifier: "blob", Name: "b", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{
			Type: tsl.TypeStruct, Struct: &tsl.StructSpecs{Fields: []tsl.Field{{
				Identifier: "text", Name: "t", DataType: tsl.DataType{Type: tsl.TypeText, Text: &tsl.TextSpecs{MaxLength: 5000}},
			}}},
		},
	})
	// TD-50 原例：50 个 text(1000) 与 20 个 double，行长 50268 ≥ 40960
	overBudget := &tsl.Model{}
	for i := range 50 {
		overBudget.Properties = append(overBudget.Properties, tsl.Property{
			Identifier: fmt.Sprintf("t%d", i), Name: "t", AccessMode: tsl.ReadOnly,
			DataType: tsl.DataType{Type: tsl.TypeText, Text: &tsl.TextSpecs{MaxLength: 1000}},
		})
	}
	for i := range 20 {
		overBudget.Properties = append(overBudget.Properties, doubleProp(fmt.Sprintf("d%d", i)))
	}

	tests := []struct {
		name     string
		product  *biz.Product
		draft    *tsl.Model
		history  []*tsl.Model // 已发布的版本（最后一个为最新版本）
		expected int64
		reason   string
		result   string
		meta     map[string]string
	}{
		{
			name: "etag 不匹配", product: productAt(0), draft: a, expected: 4,
			reason: errorx.ReasonConflict, result: biz.PublishResultConflict,
		},
		{
			name: "内容与最新版本相同", product: productAt(1), draft: a, history: []*tsl.Model{a},
			reason: "PRODUCT_TSL_UNCHANGED", result: biz.PublishResultUnchanged, meta: map[string]string{"version": "1"},
		},
		{
			name: "写入 prop_ext 的 struct 取值超限", product: productAt(0), draft: bigStruct,
			reason: "PRODUCT_TSL_INVALID", result: biz.PublishResultInvalid,
			meta: map[string]string{"rule": tsl.RuleValueSizeExceeded},
		},
		{
			name: "改类型不兼容", product: productAt(1), draft: typeChanged, history: []*tsl.Model{a},
			reason: "PRODUCT_TSL_INCOMPATIBLE", result: biz.PublishResultIncompatible,
			meta: map[string]string{"rule": tsl.RuleTypeChanged, "base_version": "1"},
		},
		{
			name: "超出行长预算", product: productAt(0), draft: overBudget,
			reason: "PRODUCT_TSL_BUDGET_EXCEEDED", result: biz.PublishResultBudgetExceeded,
			meta: map[string]string{"rule": tsl.RuleBudgetExceeded, "row_bytes": "50268", "budget_bytes": "40960"},
		},
		{
			name: "收紧项未确认", product: productAt(2), draft: a, history: []*tsl.Model{a, ab},
			reason: "PRODUCT_TSL_WARNINGS_NOT_ACKNOWLEDGED", result: biz.PublishResultWarningsNotAck,
			meta: map[string]string{"count": "1"},
		},
		{
			name: "版本数达到配额", product: productAt(3), draft: ab, history: []*tsl.Model{a, a, a},
			reason: errorx.ReasonQuotaExceeded, result: biz.PublishResultQuotaExceeded,
			meta: map[string]string{"quota": biz.QuotaThingModelVersionsPerProduct},
		},
		// 多个条件同时成立时按「内容未变 → 错误级问题 → 收紧项 → 版本数配额」的顺序取第一个
		{
			name: "内容未变且版本数达到配额", product: productAt(3), draft: a, history: []*tsl.Model{a, a, a},
			reason: "PRODUCT_TSL_UNCHANGED", result: biz.PublishResultUnchanged, meta: map[string]string{"version": "3"},
		},
		{
			name: "不兼容且版本数达到配额", product: productAt(3), draft: typeChanged, history: []*tsl.Model{a, a, a},
			reason: "PRODUCT_TSL_INCOMPATIBLE", result: biz.PublishResultIncompatible,
			meta: map[string]string{"rule": tsl.RuleTypeChanged, "base_version": "3"},
		},
		{
			name: "不兼容且收紧项未确认", product: productAt(2), draft: typeChanged, history: []*tsl.Model{a, ab},
			reason: "PRODUCT_TSL_INCOMPATIBLE", result: biz.PublishResultIncompatible,
			meta: map[string]string{"rule": tsl.RuleTypeChanged, "base_version": "2"},
		},
		{
			name: "收紧项未确认且版本数达到配额", product: productAt(3), draft: a, history: []*tsl.Model{a, ab, ab},
			reason: "PRODUCT_TSL_WARNINGS_NOT_ACKNOWLEDGED", result: biz.PublishResultWarningsNotAck,
			meta: map[string]string{"count": "1"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTMEnv(t)
			d := draftOf(docOf(t, tt.draft), 0)
			e.allowPublish()
			var latest *biz.ThingModelVersion
			if n := len(tt.history); n > 0 {
				latest = versionOf(int64(n), docOf(t, tt.history[n-1]))
			}
			if tt.expected != 0 {
				e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(tt.product, nil)
				e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(d, nil)
			} else {
				e.expectBasis(tt.product, biz.LockUpdate, d, ledgerOf(t, tt.history...), latest)
			}
			if tt.result == biz.PublishResultQuotaExceeded {
				e.metrics.EXPECT().QuotaRejected(biz.QuotaThingModelVersionsPerProduct)
			}
			e.expectPublishMetrics(tt.result)
			_, err := e.uc.Publish(e.ctx, biz.PublishThingModelInput{
				DraftTarget: biz.DraftTarget{TenantID: testTenant, ProductID: tmProductID, ExpectedRevision: tt.expected},
			})
			require.Error(t, err)
			assert.Equal(t, tt.reason, errorx.ReasonOf(err))
			md := errorx.From(err).Metadata()
			for k, v := range tt.meta {
				assert.Equal(t, v, md[k], k)
			}
		})
	}
}

func TestThingModelPublishFailures(t *testing.T) {
	t.Parallel()
	a := modelOf(doubleProp("temperature"))

	t.Run("限流在事务之前判定", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.compute.EXPECT().Allow(gomock.Any(), testTenant).Return(errLimited)
		_, err := e.uc.Publish(e.ctx, biz.PublishThingModelInput{DraftTarget: biz.DraftTarget{TenantID: testTenant}})
		assert.ErrorIs(t, err, errLimited)

		e.allowCompute()
		e.publish.EXPECT().Allow(gomock.Any(), testTenant).Return(errLimited)
		_, err = e.uc.Publish(e.ctx, biz.PublishThingModelInput{DraftTarget: biz.DraftTarget{TenantID: testTenant}})
		assert.ErrorIs(t, err, errLimited)
	})

	t.Run("租户物模型存储超额", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		d := draftOf(docOf(t, a), 0)
		e.allowPublish()
		e.expectBasis(productAt(0), biz.LockUpdate, d, &tsl.Ledger{}, nil)
		e.repo.EXPECT().InsertVersion(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, v *biz.ThingModelVersion) (*biz.ThingModelVersion, error) { return v, nil })
		e.repo.EXPECT().SaveLedger(gomock.Any(), testTenant, tmProductID, gomock.Any()).Return(nil)
		e.repo.EXPECT().UpdateDraft(gomock.Any(), gomock.Any()).Return(d, nil)
		e.repo.EXPECT().SetThingModelVersion(gomock.Any(), testTenant, tmProductID, int64(1)).Return(productAt(1), nil)
		e.events.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil)
		e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil)
		e.usage.EXPECT().AdjustTSLBytes(gomock.Any(), testTenant, gomock.Any(), gomock.Any()).
			Return(biz.QuotaExceeded(biz.QuotaTSLBytesPerTenant))
		e.expectPublishMetrics(biz.PublishResultQuotaExceeded)
		_, err := e.uc.Publish(e.ctx, biz.PublishThingModelInput{DraftTarget: biz.DraftTarget{
			TenantID: testTenant, ProductID: tmProductID,
		}})
		assert.Equal(t, biz.QuotaTSLBytesPerTenant, errorx.From(err).Metadata()["quota"])
	})

	t.Run("台账版本与产品不一致为数据损坏", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.allowPublish()
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(productAt(1), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(draftOf(docOf(t, a), 0), nil)
		e.repo.EXPECT().GetLedger(gomock.Any(), testTenant, tmProductID).Return(&tsl.Ledger{}, nil)
		e.expectPublishMetrics("")
		_, err := e.uc.Publish(e.ctx, biz.PublishThingModelInput{DraftTarget: biz.DraftTarget{
			TenantID: testTenant, ProductID: tmProductID,
		}})
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	})

	t.Run("最新版本缺失为数据损坏", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.allowPublish()
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(productAt(1), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(draftOf(docOf(t, a), 0), nil)
		e.repo.EXPECT().GetLedger(gomock.Any(), testTenant, tmProductID).Return(ledgerOf(t, a), nil)
		e.repo.EXPECT().GetVersionByNumber(gomock.Any(), testTenant, tmProductID, int64(1), true).
			Return(nil, biz.ErrThingModelVersionNotFound)
		e.expectPublishMetrics("")
		_, err := e.uc.Publish(e.ctx, biz.PublishThingModelInput{DraftTarget: biz.DraftTarget{
			TenantID: testTenant, ProductID: tmProductID,
		}})
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	})

	t.Run("写入失败原样返回", func(t *testing.T) {
		t.Parallel()
		for _, step := range []string{"insert", "ledger", "draft", "product", "events", "audit"} {
			t.Run(step, func(t *testing.T) {
				t.Parallel()
				e := newTMEnv(t)
				d := draftOf(docOf(t, a), 0)
				e.allowPublish()
				e.expectBasis(productAt(0), biz.LockUpdate, d, &tsl.Ledger{}, nil)
				e.expectWriteUntil(d, step)
				e.expectPublishMetrics("")
				_, err := e.uc.Publish(e.ctx, biz.PublishThingModelInput{DraftTarget: biz.DraftTarget{
					TenantID: testTenant, ProductID: tmProductID,
				}})
				assert.ErrorIs(t, err, errBoom)
			})
		}
	})
}

// expectWriteUntil 期望发布写入在 step 失败（errBoom），之前的步骤成功。
func (e *tmEnv) expectWriteUntil(d *biz.ThingModelDraft, step string) {
	fail := func(s string) error {
		if s == step {
			return errBoom
		}
		return nil
	}
	e.repo.EXPECT().InsertVersion(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, v *biz.ThingModelVersion) (*biz.ThingModelVersion, error) {
			return v, fail("insert")
		})
	if step == "insert" {
		return
	}
	e.repo.EXPECT().SaveLedger(gomock.Any(), testTenant, tmProductID, gomock.Any()).Return(fail("ledger"))
	if step == "ledger" {
		return
	}
	e.repo.EXPECT().UpdateDraft(gomock.Any(), gomock.Any()).Return(d, fail("draft"))
	if step == "draft" {
		return
	}
	e.repo.EXPECT().SetThingModelVersion(gomock.Any(), testTenant, tmProductID, int64(1)).
		Return(productAt(1), fail("product"))
	if step == "product" {
		return
	}
	e.events.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(fail("events"))
	if step == "events" {
		return
	}
	e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(fail("audit"))
}

func TestThingModelUpdateDraft(t *testing.T) {
	t.Parallel()
	a := modelOf(doubleProp("temperature"))
	ab := modelOf(doubleProp("temperature"), doubleProp("humidity"))

	t.Run("覆盖草稿、审计并按字节差计费", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		cur := draftOf(docOf(t, a), 0)
		e.allowCompute()
		gomock.InOrder(
			e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(productAt(0), nil),
			e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(cur, nil),
			e.repo.EXPECT().UpdateDraft(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, next *biz.ThingModelDraft) (*biz.ThingModelDraft, error) {
					assert.Equal(t, docOf(t, ab), next.Doc)
					assert.Equal(t, int64(5), next.Revision, "以读取时的 revision 为条件")
					out := *next
					out.Revision++
					return &out, nil
				}),
			e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, entries ...biz.AuditEntry) error {
					a := entries[0]
					assert.Equal(t, "thing_model_draft", a.Entity)
					assert.Equal(t, "updated", a.Action)
					assert.Equal(t, biz.ThingModelDraftResourceName(tmProductID), a.ResourceName)
					assert.Equal(t, cur.Doc.SHA256, a.Old.(biz.ThingModelAudit).SHA256)
					assert.Len(t, a.New.(biz.ThingModelAudit).Model.Properties, 2)
					return nil
				}),
			e.usage.EXPECT().AdjustTSLBytes(gomock.Any(), testTenant,
				int64(len(docOf(t, ab).Content)-len(cur.Doc.Content)), e.quota.TSLBytesPerTenant).Return(nil),
		)
		got, err := e.uc.UpdateDraft(e.ctx, biz.DraftTarget{
			TenantID: testTenant, ProductID: tmProductID, ExpectedRevision: 5,
		}, ab)
		require.NoError(t, err)
		assert.Equal(t, int64(6), got.Revision)
		assert.True(t, got.Changed, "从未发布时草稿视为有改动")
		assert.Same(t, ab, got.Model)
	})

	t.Run("内容恢复为最新版本时 changed 为 false", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.allowCompute()
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(productAt(1), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(draftOf(docOf(t, ab), 1), nil)
		e.repo.EXPECT().GetVersionByNumber(gomock.Any(), testTenant, tmProductID, int64(1), false).
			Return(versionOf(1, biz.ThingModelDoc{SHA256: docOf(t, a).SHA256}), nil)
		e.repo.EXPECT().UpdateDraft(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, next *biz.ThingModelDraft) (*biz.ThingModelDraft, error) { return next, nil })
		e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil)
		e.usage.EXPECT().AdjustTSLBytes(gomock.Any(), testTenant, gomock.Any(), gomock.Any()).Return(nil)
		got, err := e.uc.UpdateDraft(e.ctx, biz.DraftTarget{TenantID: testTenant, ProductID: tmProductID}, a)
		require.NoError(t, err)
		assert.False(t, got.Changed)
	})

	t.Run("内容不变时不写库", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.allowCompute()
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(productAt(0), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(draftOf(docOf(t, a), 0), nil)
		got, err := e.uc.UpdateDraft(e.ctx, biz.DraftTarget{TenantID: testTenant, ProductID: tmProductID}, a)
		require.NoError(t, err)
		assert.Equal(t, int64(5), got.Revision)
	})

	t.Run("没有要更新的字段时返回当前草稿，不写库", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.allowCompute()
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(productAt(0), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(draftOf(docOf(t, ab), 0), nil)
		got, err := e.uc.UpdateDraft(e.ctx, biz.DraftTarget{
			TenantID: testTenant, ProductID: tmProductID, ExpectedRevision: 5,
		}, nil)
		require.NoError(t, err)
		assert.Equal(t, int64(5), got.Revision)
		assert.Equal(t, docOf(t, ab), got.Doc)
		assert.Equal(t, ab, got.Model)
		assert.True(t, got.Changed)
	})

	tests := []struct {
		name   string
		setup  func(e *tmEnv)
		model  *tsl.Model
		rev    int64
		reason string
	}{
		{
			name: "限流", model: a, reason: errorx.ReasonRateLimited,
			setup: func(e *tmEnv) { e.compute.EXPECT().Allow(gomock.Any(), testTenant).Return(errLimited) },
		},
		{
			name: "结构不合法", reason: "PRODUCT_TSL_INVALID",
			model: modelOf(doubleProp("_bad")), setup: func(e *tmEnv) { e.allowCompute() },
		},
		{
			name: "产品不存在", model: a, reason: "PRODUCT_NOT_FOUND",
			setup: func(e *tmEnv) {
				e.allowCompute()
				e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).
					Return(nil, biz.ErrProductNotFound)
			},
		},
		{
			name: "etag 不匹配", model: a, rev: 4, reason: errorx.ReasonConflict,
			setup: func(e *tmEnv) {
				e.allowCompute()
				e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(productAt(0), nil)
				e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(draftOf(biz.ThingModelDoc{}, 0), nil)
			},
		},
		{
			name: "没有要更新的字段时仍校验 etag", rev: 4, reason: errorx.ReasonConflict,
			setup: func(e *tmEnv) {
				e.allowCompute()
				e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(productAt(0), nil)
				e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(draftOf(biz.ThingModelDoc{}, 0), nil)
			},
		},
		{
			name: "没有要更新的字段且存储的草稿无法解析", reason: errorx.ReasonInternal,
			setup: func(e *tmEnv) {
				e.allowCompute()
				e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(productAt(0), nil)
				e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).
					Return(draftOf(biz.ThingModelDoc{Content: []byte("{")}, 0), nil)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTMEnv(t)
			tt.setup(e)
			_, err := e.uc.UpdateDraft(e.ctx, biz.DraftTarget{
				TenantID: testTenant, ProductID: tmProductID, ExpectedRevision: tt.rev,
			}, tt.model)
			assert.Equal(t, tt.reason, errorx.ReasonOf(err))
		})
	}

	t.Run("超出物模型存储配额", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.allowCompute()
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(productAt(0), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(draftOf(docOf(t, a), 0), nil)
		e.repo.EXPECT().UpdateDraft(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, next *biz.ThingModelDraft) (*biz.ThingModelDraft, error) { return next, nil })
		e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil)
		e.usage.EXPECT().AdjustTSLBytes(gomock.Any(), testTenant, gomock.Any(), gomock.Any()).
			Return(biz.QuotaExceeded(biz.QuotaTSLBytesPerTenant))
		_, err := e.uc.UpdateDraft(e.ctx, biz.DraftTarget{TenantID: testTenant, ProductID: tmProductID}, ab)
		assert.Equal(t, errorx.ReasonQuotaExceeded, errorx.ReasonOf(err))
	})

	t.Run("写库或审计失败", func(t *testing.T) {
		t.Parallel()
		for _, auditFails := range []bool{false, true} {
			e := newTMEnv(t)
			e.allowCompute()
			e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(productAt(0), nil)
			e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(draftOf(docOf(t, a), 0), nil)
			if auditFails {
				e.repo.EXPECT().UpdateDraft(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, next *biz.ThingModelDraft) (*biz.ThingModelDraft, error) { return next, nil })
				e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(errBoom)
			} else {
				e.repo.EXPECT().UpdateDraft(gomock.Any(), gomock.Any()).Return(nil, errBoom)
			}
			_, err := e.uc.UpdateDraft(e.ctx, biz.DraftTarget{TenantID: testTenant, ProductID: tmProductID}, ab)
			assert.ErrorIs(t, err, errBoom)
		}
	})
}

func TestThingModelImportDraft(t *testing.T) {
	t.Parallel()
	t.Run("严格解析拒绝未知字段", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.allowCompute()
		_, err := e.uc.ImportDraft(e.ctx, biz.DraftTarget{TenantID: testTenant, ProductID: tmProductID},
			[]byte(`{"schema":"starling.tsl/v1","extra":1}`))
		assert.Equal(t, "PRODUCT_TSL_INVALID", errorx.ReasonOf(err))
		assert.Equal(t, tsl.RuleUnknownField, errorx.From(err).Metadata()["rule"])
	})

	t.Run("存储规范字节并审计为 imported", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.allowCompute()
		want := docOf(t, modelOf(doubleProp("temperature")))
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(productAt(0), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(draftOf(docOf(t, &tsl.Model{}), 0), nil)
		e.repo.EXPECT().UpdateDraft(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, next *biz.ThingModelDraft) (*biz.ThingModelDraft, error) {
				assert.Equal(t, want, next.Doc, "Parse 后重新 Marshal 的规范字节")
				return next, nil
			})
		e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, entries ...biz.AuditEntry) error {
				assert.Equal(t, "imported", entries[0].Action)
				return nil
			})
		e.usage.EXPECT().AdjustTSLBytes(gomock.Any(), testTenant, gomock.Any(), gomock.Any()).Return(nil)
		_, err := e.uc.ImportDraft(e.ctx, biz.DraftTarget{TenantID: testTenant, ProductID: tmProductID}, []byte(`{
  "schema": "starling.tsl/v1",
  "properties": [{"identifier": "temperature", "name": "temperature", "accessMode": "r",
                  "dataType": {"type": "double"}}]
}`))
		require.NoError(t, err)
	})

	t.Run("限流", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.compute.EXPECT().Allow(gomock.Any(), testTenant).Return(errLimited)
		_, err := e.uc.ImportDraft(e.ctx, biz.DraftTarget{TenantID: testTenant}, []byte(`{}`))
		assert.ErrorIs(t, err, errLimited)
	})
}

func TestThingModelRevertDraft(t *testing.T) {
	t.Parallel()
	a := modelOf(doubleProp("temperature"))
	ab := modelOf(doubleProp("temperature"), doubleProp("humidity"))

	t.Run("以版本内容覆盖草稿，base_version 为该版本号", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		v1 := versionOf(1, docOf(t, a))
		e.allowCompute()
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(productAt(2), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(draftOf(docOf(t, ab), 2), nil)
		e.repo.EXPECT().GetVersion(gomock.Any(), testTenant, tmProductID, v1.ID).Return(v1, nil)
		e.repo.EXPECT().GetVersionByNumber(gomock.Any(), testTenant, tmProductID, int64(2), false).
			Return(versionOf(2, biz.ThingModelDoc{SHA256: docOf(t, ab).SHA256}), nil)
		e.repo.EXPECT().UpdateDraft(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, next *biz.ThingModelDraft) (*biz.ThingModelDraft, error) {
				assert.Equal(t, v1.Doc, next.Doc)
				assert.Equal(t, int64(1), next.BaseVersion)
				return next, nil
			})
		e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, entries ...biz.AuditEntry) error {
				assert.Equal(t, "reverted", entries[0].Action)
				assert.Equal(t, int64(1), entries[0].New.(biz.ThingModelAudit).Version)
				return nil
			})
		e.usage.EXPECT().AdjustTSLBytes(gomock.Any(), testTenant, gomock.Any(), gomock.Any()).Return(nil)
		got, err := e.uc.RevertDraft(e.ctx, biz.DraftTarget{TenantID: testTenant, ProductID: tmProductID}, v1.ID)
		require.NoError(t, err)
		assert.True(t, got.Changed)
		assert.Equal(t, int64(1), got.BaseVersion)
	})

	t.Run("版本不存在", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.allowCompute()
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(productAt(1), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(draftOf(docOf(t, a), 1), nil)
		e.repo.EXPECT().GetVersion(gomock.Any(), testTenant, tmProductID, versionID).
			Return(nil, biz.ErrThingModelVersionNotFound)
		_, err := e.uc.RevertDraft(e.ctx, biz.DraftTarget{TenantID: testTenant, ProductID: tmProductID}, versionID)
		assert.ErrorIs(t, err, biz.ErrThingModelVersionNotFound)
	})

	t.Run("存储的版本含不认识的内容", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.allowCompute()
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockUpdate).Return(productAt(1), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(draftOf(docOf(t, a), 1), nil)
		e.repo.EXPECT().GetVersion(gomock.Any(), testTenant, tmProductID, versionID).
			Return(versionOf(1, biz.ThingModelDoc{Content: []byte(`{"schema":"starling.tsl/v2"}`)}), nil)
		_, err := e.uc.RevertDraft(e.ctx, biz.DraftTarget{TenantID: testTenant, ProductID: tmProductID}, versionID)
		assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	})

	t.Run("限流", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.compute.EXPECT().Allow(gomock.Any(), testTenant).Return(errLimited)
		_, err := e.uc.RevertDraft(e.ctx, biz.DraftTarget{TenantID: testTenant}, versionID)
		assert.ErrorIs(t, err, errLimited)
	})
}

func TestThingModelGetDraft(t *testing.T) {
	t.Parallel()
	a := modelOf(doubleProp("temperature"))

	tests := []struct {
		name    string
		product *biz.Product
		latest  *biz.ThingModelVersion
		doc     biz.ThingModelDoc
		changed bool
		code    errorx.Code
	}{
		{name: "从未发布", product: productAt(0), doc: docOf(t, a), changed: true},
		{
			name: "与最新版本相同", product: productAt(1), doc: docOf(t, a),
			latest: versionOf(1, biz.ThingModelDoc{SHA256: docOf(t, a).SHA256}),
		},
		{
			name: "存储文档损坏", product: productAt(0), code: errorx.CodeInternal,
			doc: biz.ThingModelDoc{Content: []byte(`{"schema":"starling.tsl/v1","properties":1}`)},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTMEnv(t)
			e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockNone).Return(tt.product, nil)
			e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(draftOf(tt.doc, 0), nil)
			if tt.latest != nil {
				e.repo.EXPECT().GetVersionByNumber(gomock.Any(), testTenant, tmProductID, tt.latest.Version, false).
					Return(tt.latest, nil)
			}
			got, err := e.uc.GetDraft(e.ctx, testTenant, tmProductID)
			if tt.code != errorx.CodeOK {
				assert.Equal(t, tt.code, errorx.CodeOf(err))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.changed, got.Changed)
			assert.Equal(t, a, got.Model)
		})
	}

	t.Run("产品不存在", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockNone).
			Return(nil, biz.ErrProductNotFound)
		_, err := e.uc.GetDraft(e.ctx, testTenant, tmProductID)
		assert.ErrorIs(t, err, biz.ErrProductNotFound)
	})
}

func TestThingModelCheck(t *testing.T) {
	t.Parallel()

	t.Run("试算返回问题与余量，不写库", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		a := modelOf(doubleProp("temperature"))
		e.allowCompute()
		e.expectBasis(productAt(0), biz.LockNone, draftOf(docOf(t, a), 0), &tsl.Ledger{}, nil)
		got, err := e.uc.Check(e.ctx, testTenant, tmProductID)
		require.NoError(t, err)
		assert.True(t, got.Publishable)
		assert.Empty(t, got.Issues)
		assert.Equal(t, int64(0), got.BaseVersion)
		assert.Equal(t, tsl.TimestampBytes+8, got.RowBytes)
		assert.Equal(t, 1+1+tsl.TagColumns, got.ColumnCount)
		assert.Equal(t, 1, got.AddedColumns)
		assert.Equal(t, 0, got.ExtPropertyCount)
		assert.Positive(t, got.LedgerBytes)
	})

	t.Run("问题按路径排序并截断到 200 条", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		many := &tsl.Model{}
		for i := range 300 {
			many.Properties = append(many.Properties, doubleProp(fmt.Sprintf("p%03d", 299-i)))
		}
		e.allowCompute()
		e.expectBasis(productAt(1), biz.LockNone, draftOf(docOf(t, &tsl.Model{}), 1), ledgerOf(t, many),
			versionOf(1, docOf(t, many)))
		got, err := e.uc.Check(e.ctx, testTenant, tmProductID)
		require.NoError(t, err)
		assert.True(t, got.Truncated)
		require.Len(t, got.Issues, tsl.MaxIssues)
		for i := 1; i < len(got.Issues); i++ {
			assert.LessOrEqual(t, got.Issues[i-1].Path, got.Issues[i].Path)
		}
		assert.Equal(t, tsl.RuleElementRemoved, got.Issues[0].Rule)
		assert.True(t, got.Publishable, "收紧项不阻止发布（需确认）")
		assert.Equal(t, int64(1), got.BaseVersion)
	})

	t.Run("内容与最新版本相同时不可发布", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		a := modelOf(doubleProp("temperature"))
		e.allowCompute()
		e.expectBasis(productAt(1), biz.LockNone, draftOf(docOf(t, a), 1), ledgerOf(t, a), versionOf(1, docOf(t, a)))
		got, err := e.uc.Check(e.ctx, testTenant, tmProductID)
		require.NoError(t, err)
		assert.False(t, got.Publishable)
	})

	t.Run("限流", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.compute.EXPECT().Allow(gomock.Any(), testTenant).Return(errLimited)
		_, err := e.uc.Check(e.ctx, testTenant, tmProductID)
		assert.ErrorIs(t, err, errLimited)
	})

	t.Run("读取失败", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.allowCompute()
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockNone).Return(productAt(0), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), testTenant, tmProductID).Return(draftOf(biz.ThingModelDoc{}, 0), nil)
		e.repo.EXPECT().GetLedger(gomock.Any(), testTenant, tmProductID).Return(nil, biz.ErrUnavailable)
		_, err := e.uc.Check(e.ctx, testTenant, tmProductID)
		assert.ErrorIs(t, err, biz.ErrUnavailable)
	})
}

func TestThingModelVersions(t *testing.T) {
	t.Parallel()
	a := modelOf(doubleProp("temperature"))

	t.Run("读取与导出", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		v := versionOf(1, docOf(t, a))
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockNone).Return(productAt(1), nil).Times(2)
		e.repo.EXPECT().GetVersion(gomock.Any(), testTenant, tmProductID, v.ID).Return(v, nil).Times(2)
		got, err := e.uc.GetVersion(e.ctx, testTenant, tmProductID, v.ID)
		require.NoError(t, err)
		assert.Equal(t, a, got.Model)
		exp, err := e.uc.ExportVersion(e.ctx, testTenant, tmProductID, v.ID)
		require.NoError(t, err)
		assert.Equal(t, v.Doc, exp.Doc)
	})

	t.Run("产品不存在", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockNone).
			Return(nil, biz.ErrProductNotFound).Times(3)
		_, err := e.uc.GetVersion(e.ctx, testTenant, tmProductID, versionID)
		assert.ErrorIs(t, err, biz.ErrProductNotFound)
		_, err = e.uc.ExportVersion(e.ctx, testTenant, tmProductID, versionID)
		assert.ErrorIs(t, err, biz.ErrProductNotFound)
		_, err = e.uc.ListVersions(e.ctx, testTenant, tmProductID, listing.Query{})
		assert.ErrorIs(t, err, biz.ErrProductNotFound)
	})

	t.Run("读取的版本含不认识的内容", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockNone).Return(productAt(1), nil)
		e.repo.EXPECT().GetVersion(gomock.Any(), testTenant, tmProductID, versionID).
			Return(versionOf(1, biz.ThingModelDoc{Content: []byte(`{"schema":"starling.tsl/v9"}`)}), nil)
		_, err := e.uc.GetVersion(e.ctx, testTenant, tmProductID, versionID)
		assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	})

	t.Run("列表", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		q := listing.Query{Page: listing.Page{Limit: 3}}
		want := []*biz.ThingModelVersion{versionOf(2, biz.ThingModelDoc{}), versionOf(1, biz.ThingModelDoc{})}
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, tmProductID, biz.LockNone).Return(productAt(2), nil)
		e.repo.EXPECT().ListVersions(gomock.Any(), testTenant, tmProductID, q).Return(want, nil)
		got, err := e.uc.ListVersions(e.ctx, testTenant, tmProductID, q)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	})
}

func TestThingModelResourceNames(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "products/"+tmProductID.String()+"/thingModelDraft", biz.ThingModelDraftResourceName(tmProductID))
	assert.Equal(t, "products/"+tmProductID.String()+"/thingModelVersions/"+versionID.String(),
		biz.ThingModelVersionResourceName(tmProductID, versionID))
}
