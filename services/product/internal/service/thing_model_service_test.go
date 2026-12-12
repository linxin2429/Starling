package service

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/biz/mock"
)

var (
	tmNow       = time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	tmVersionID = uuid.MustParse("0193a1b2-0000-7000-9000-000000000001")
	draftName   = "products/" + testProductID.String() + "/thingModelDraft"
	versionName = "products/" + testProductID.String() + "/thingModelVersions/" + tmVersionID.String()
)

// allowAll 是始终放行的限流器。
type allowAll struct{}

func (allowAll) Allow(context.Context, uuid.UUID) error { return nil }

// tmSvcEnv 是 ThingModelService 的测试环境：真实用例 + mock 仓储。
type tmSvcEnv struct {
	products *mock.MockProductRepo
	repo     *mock.MockThingModelRepo
	usage    *mock.MockUsageRepo
	svc      *ThingModelService
	ctx      context.Context
}

func newTMSvcEnv(t *testing.T) *tmSvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &tmSvcEnv{
		products: mock.NewMockProductRepo(ctrl), repo: mock.NewMockThingModelRepo(ctrl),
		usage: mock.NewMockUsageRepo(ctrl), ctx: tenantCtx(svcTenant),
	}
	events, auditor, metrics := mock.NewMockEventPublisher(ctrl), mock.NewMockAuditor(ctrl),
		mock.NewMockThingModelMetrics(ctrl)
	events.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	metrics.EXPECT().TSLPublished(gomock.Any()).AnyTimes()
	metrics.EXPECT().TSLPublishDuration(gomock.Any(), gomock.Any()).AnyTimes()
	metrics.EXPECT().TSLRowBudget(gomock.Any()).AnyTimes()
	uc := biz.NewThingModelUsecase(biz.ThingModelDeps{
		Tx: directTx{}, Events: events, Auditor: auditor, Clock: clock.NewFake(tmNow), IDs: &fixedIDs{},
		Products: e.products, ThingModels: e.repo, Usage: e.usage, Schemas: StorageSchemaSizer{},
		Compute: allowAll{}, Publish: allowAll{}, Metrics: metrics,
		Quota: biz.Quota{TSLBytesPerTenant: 1 << 30, ThingModelVersionsPerProduct: 10},
	})
	e.svc = NewThingModelService(uc, testPager(t))
	return e
}

func tmProduct(version int64) *biz.Product {
	p := testProduct()
	p.TenantID, p.ThingModelVersion = svcTenant, version
	return p
}

func tmModel() *tsl.Model {
	return &tsl.Model{Properties: []tsl.Property{{
		Identifier: "temperature", Name: "温度", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{Type: tsl.TypeDouble},
	}}}
}

func tmDoc(t *testing.T, m *tsl.Model) biz.ThingModelDoc {
	t.Helper()
	b, err := m.Marshal()
	require.NoError(t, err)
	return biz.ThingModelDoc{Content: b, SHA256: tsl.Digest(b)}
}

func tmDraft(doc biz.ThingModelDoc) *biz.ThingModelDraft {
	return &biz.ThingModelDraft{
		TenantID: svcTenant, ProductID: testProductID, Doc: doc, Revision: 4, UpdatedAt: tmNow,
	}
}

func tmVersion(doc biz.ThingModelDoc) *biz.ThingModelVersion {
	return &biz.ThingModelVersion{
		ID: tmVersionID, TenantID: svcTenant, ProductID: testProductID, Version: 1, Doc: doc, Description: "首发",
		RowBytes: 16, ColumnCount: 5, CreatedAt: tmNow, CreatedBy: "user:u1",
	}
}

func TestThingModelServiceDraft(t *testing.T) {
	t.Parallel()
	e := newTMSvcEnv(t)
	doc := tmDoc(t, tmModel())
	e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, testProductID, biz.LockNone).Return(tmProduct(0), nil)
	e.repo.EXPECT().GetDraft(gomock.Any(), svcTenant, testProductID).Return(tmDraft(doc), nil)
	got, err := e.svc.GetThingModelDraft(e.ctx, &productv1.GetThingModelDraftRequest{Name: draftName})
	require.NoError(t, err)
	assert.Equal(t, draftName, got.GetName())
	assert.Equal(t, `"4"`, got.GetEtag())
	assert.True(t, got.GetChanged())
	assert.Equal(t, "temperature", got.GetThingModel().GetProperties()[0].GetIdentifier())
	assert.Equal(t, tmNow, got.GetUpdateTime().AsTime())

	_, err = e.svc.GetThingModelDraft(e.ctx, &productv1.GetThingModelDraftRequest{Name: "products/" + testProductID.String()})
	assert.ErrorIs(t, err, biz.ErrProductNotFound, "资源名不是草稿")
}

func TestThingModelServiceUpdateDraft(t *testing.T) {
	t.Parallel()
	pbModel := ThingModelFromTSL(tmModel())
	tests := []struct {
		name   string
		req    *productv1.UpdateThingModelDraftRequest
		reason string
	}{
		{
			name: "不支持的掩码", reason: errorx.ReasonInvalidArgument,
			req: &productv1.UpdateThingModelDraftRequest{
				ThingModelDraft: &productv1.ThingModelDraft{Name: draftName, ThingModel: pbModel},
				UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"thing_model.properties"}},
			},
		},
		{
			name: "etag 无法解析", reason: errorx.ReasonConflict,
			req: &productv1.UpdateThingModelDraftRequest{
				ThingModelDraft: &productv1.ThingModelDraft{Name: draftName, ThingModel: pbModel, Etag: "x"},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTMSvcEnv(t)
			_, err := e.svc.UpdateThingModelDraft(e.ctx, tt.req)
			assert.Equal(t, tt.reason, errorx.ReasonOf(err))
		})
	}

	for _, mask := range [][]string{nil, {"thing_model"}, {"*"}} {
		t.Run(fmt.Sprintf("掩码 %v 整体替换", mask), func(t *testing.T) {
			t.Parallel()
			e := newTMSvcEnv(t)
			e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, testProductID, biz.LockUpdate).Return(tmProduct(0), nil)
			e.repo.EXPECT().GetDraft(gomock.Any(), svcTenant, testProductID).Return(tmDraft(tmDoc(t, &tsl.Model{})), nil)
			e.repo.EXPECT().UpdateDraft(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, d *biz.ThingModelDraft) (*biz.ThingModelDraft, error) {
					assert.Equal(t, tmDoc(t, tmModel()), d.Doc)
					out := *d
					out.Revision++
					return &out, nil
				})
			e.usage.EXPECT().AdjustTSLBytes(gomock.Any(), svcTenant, gomock.Any(), gomock.Any()).Return(nil)
			req := &productv1.UpdateThingModelDraftRequest{
				ThingModelDraft: &productv1.ThingModelDraft{Name: draftName, ThingModel: pbModel, Etag: `"4"`},
			}
			if mask != nil {
				req.UpdateMask = &fieldmaskpb.FieldMask{Paths: mask}
			}
			got, err := e.svc.UpdateThingModelDraft(e.ctx, req)
			require.NoError(t, err)
			assert.Equal(t, `"5"`, got.GetEtag())
			assert.True(t, proto.Equal(pbModel, got.GetThingModel()))
		})
	}

	for _, mask := range [][]string{{"thing_model"}, {"*"}} {
		t.Run(fmt.Sprintf("掩码 %v 且未提供物模型时清空为空模型", mask), func(t *testing.T) {
			t.Parallel()
			e := newTMSvcEnv(t)
			e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, testProductID, biz.LockUpdate).Return(tmProduct(0), nil)
			e.repo.EXPECT().GetDraft(gomock.Any(), svcTenant, testProductID).Return(tmDraft(tmDoc(t, tmModel())), nil)
			e.repo.EXPECT().UpdateDraft(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, d *biz.ThingModelDraft) (*biz.ThingModelDraft, error) {
					assert.Equal(t, tmDoc(t, &tsl.Model{}), d.Doc)
					out := *d
					out.Revision++
					return &out, nil
				})
			e.usage.EXPECT().AdjustTSLBytes(gomock.Any(), svcTenant, gomock.Any(), gomock.Any()).Return(nil)
			got, err := e.svc.UpdateThingModelDraft(e.ctx, &productv1.UpdateThingModelDraftRequest{
				ThingModelDraft: &productv1.ThingModelDraft{Name: draftName, Etag: `"4"`},
				UpdateMask:      &fieldmaskpb.FieldMask{Paths: mask},
			})
			require.NoError(t, err)
			assert.Equal(t, `"5"`, got.GetEtag())
			assert.Empty(t, got.GetThingModel().GetProperties())
		})
	}

	t.Run("省略掩码且未提供物模型时返回当前草稿", func(t *testing.T) {
		t.Parallel()
		e := newTMSvcEnv(t)
		e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, testProductID, biz.LockUpdate).Return(tmProduct(0), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), svcTenant, testProductID).Return(tmDraft(tmDoc(t, tmModel())), nil)
		got, err := e.svc.UpdateThingModelDraft(e.ctx, &productv1.UpdateThingModelDraftRequest{
			ThingModelDraft: &productv1.ThingModelDraft{Name: draftName, Etag: `"4"`},
		})
		require.NoError(t, err, "不写库、不审计、不调整用量")
		assert.Equal(t, `"4"`, got.GetEtag())
		assert.True(t, proto.Equal(pbModel, got.GetThingModel()))
	})

	t.Run("省略掩码且未提供物模型时仍校验 etag", func(t *testing.T) {
		t.Parallel()
		e := newTMSvcEnv(t)
		e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, testProductID, biz.LockUpdate).Return(tmProduct(0), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), svcTenant, testProductID).Return(tmDraft(tmDoc(t, tmModel())), nil)
		_, err := e.svc.UpdateThingModelDraft(e.ctx, &productv1.UpdateThingModelDraftRequest{
			ThingModelDraft: &productv1.ThingModelDraft{Name: draftName, Etag: `"3"`},
		})
		assert.Equal(t, errorx.ReasonConflict, errorx.ReasonOf(err))
	})
}

func TestThingModelServiceImportAndRevert(t *testing.T) {
	t.Parallel()
	t.Run("导入", func(t *testing.T) {
		t.Parallel()
		e := newTMSvcEnv(t)
		doc := tmDoc(t, tmModel())
		e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, testProductID, biz.LockUpdate).Return(tmProduct(0), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), svcTenant, testProductID).Return(tmDraft(doc), nil)
		got, err := e.svc.ImportThingModelDraft(e.ctx, &productv1.ImportThingModelDraftRequest{
			Name: draftName, Content: string(doc.Content),
		})
		require.NoError(t, err, "内容不变时不写库")
		assert.Equal(t, `"4"`, got.GetEtag())
	})

	t.Run("回溯到其他产品的版本", func(t *testing.T) {
		t.Parallel()
		e := newTMSvcEnv(t)
		other := "products/" + uuid.NewString() + "/thingModelVersions/" + tmVersionID.String()
		_, err := e.svc.RevertThingModelDraft(e.ctx, &productv1.RevertThingModelDraftRequest{
			Name: draftName, ThingModelVersion: other,
		})
		assert.ErrorIs(t, err, biz.ErrThingModelVersionNotFound)
		_, err = e.svc.RevertThingModelDraft(e.ctx, &productv1.RevertThingModelDraftRequest{
			Name: draftName, ThingModelVersion: "products/" + testProductID.String() + "/thingModelVersions/1",
		})
		assert.ErrorIs(t, err, biz.ErrThingModelVersionNotFound, "版本段不是 UUID")
	})

	t.Run("回溯", func(t *testing.T) {
		t.Parallel()
		e := newTMSvcEnv(t)
		doc := tmDoc(t, tmModel())
		e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, testProductID, biz.LockUpdate).Return(tmProduct(1), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), svcTenant, testProductID).Return(tmDraft(tmDoc(t, &tsl.Model{})), nil)
		e.repo.EXPECT().GetVersion(gomock.Any(), svcTenant, testProductID, tmVersionID).Return(tmVersion(doc), nil)
		e.repo.EXPECT().GetVersionByNumber(gomock.Any(), svcTenant, testProductID, int64(1), false).
			Return(tmVersion(biz.ThingModelDoc{SHA256: doc.SHA256}), nil)
		e.repo.EXPECT().UpdateDraft(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, d *biz.ThingModelDraft) (*biz.ThingModelDraft, error) { return d, nil })
		e.usage.EXPECT().AdjustTSLBytes(gomock.Any(), svcTenant, gomock.Any(), gomock.Any()).Return(nil)
		got, err := e.svc.RevertThingModelDraft(e.ctx, &productv1.RevertThingModelDraftRequest{
			Name: draftName, ThingModelVersion: versionName,
		})
		require.NoError(t, err)
		assert.Equal(t, int64(1), got.GetBaseVersion())
		assert.False(t, got.GetChanged())
	})
}

func TestThingModelServiceCheckAndPublish(t *testing.T) {
	t.Parallel()
	t.Run("试算", func(t *testing.T) {
		t.Parallel()
		e := newTMSvcEnv(t)
		e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, testProductID, biz.LockNone).Return(tmProduct(0), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), svcTenant, testProductID).Return(tmDraft(tmDoc(t, tmModel())), nil)
		e.repo.EXPECT().GetLedger(gomock.Any(), svcTenant, testProductID).Return(&tsl.Ledger{}, nil)
		got, err := e.svc.CheckThingModelDraft(e.ctx, &productv1.CheckThingModelDraftRequest{Name: draftName})
		require.NoError(t, err)
		assert.True(t, got.GetPublishable())
		assert.Equal(t, int32(16), got.GetRowBytes())
		assert.Equal(t, int32(tsl.RowBudgetBytes), got.GetRowBudgetBytes())
		assert.Equal(t, int32(5), got.GetColumnCount())
		assert.Equal(t, int32(tsl.MaxColumns), got.GetMaxColumns())
		assert.Equal(t, int32(1), got.GetAddedColumns())
		assert.Equal(t, int32(tsl.MaxExtProperties), got.GetMaxExtProperties())
		assert.Equal(t, int32(tsl.MaxLedgerBytes), got.GetMaxLedgerBytes())
		assert.Positive(t, got.GetLedgerBytes())
	})

	t.Run("发布", func(t *testing.T) {
		t.Parallel()
		e := newTMSvcEnv(t)
		doc := tmDoc(t, tmModel())
		updated := tmProduct(1)
		e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, testProductID, biz.LockUpdate).Return(tmProduct(0), nil)
		e.repo.EXPECT().GetDraft(gomock.Any(), svcTenant, testProductID).Return(tmDraft(doc), nil)
		e.repo.EXPECT().GetLedger(gomock.Any(), svcTenant, testProductID).Return(&tsl.Ledger{}, nil)
		e.repo.EXPECT().InsertVersion(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, v *biz.ThingModelVersion) (*biz.ThingModelVersion, error) {
				assert.Equal(t, "首发", v.Description)
				out := *v
				out.CreatedAt, out.CreatedBy = tmNow, "user:u1"
				return &out, nil
			})
		e.repo.EXPECT().SaveLedger(gomock.Any(), svcTenant, testProductID, gomock.Any()).Return(nil)
		e.repo.EXPECT().UpdateDraft(gomock.Any(), gomock.Any()).Return(tmDraft(doc), nil)
		e.repo.EXPECT().SetThingModelVersion(gomock.Any(), svcTenant, testProductID, int64(1)).Return(updated, nil)
		e.usage.EXPECT().AdjustTSLBytes(gomock.Any(), svcTenant, gomock.Any(), gomock.Any()).Return(nil)
		got, err := e.svc.PublishThingModelDraft(e.ctx, &productv1.PublishThingModelDraftRequest{
			Name: draftName, Etag: `"4"`, Description: "首发",
		})
		require.NoError(t, err)
		assert.Equal(t, int64(1), got.GetVersion())
		assert.Equal(t, doc.SHA256, got.GetContentSha256())
		assert.Equal(t, "user:u1", got.GetCreator())
		assert.Equal(t, int32(16), got.GetRowBytes())
		assert.Equal(t, "temperature", got.GetThingModel().GetProperties()[0].GetIdentifier())
	})
}

func TestThingModelServiceVersions(t *testing.T) {
	t.Parallel()
	doc := tmDoc(t, tmModel())

	t.Run("读取与导出", func(t *testing.T) {
		t.Parallel()
		e := newTMSvcEnv(t)
		e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, testProductID, biz.LockNone).Return(tmProduct(1), nil).Times(2)
		e.repo.EXPECT().GetVersion(gomock.Any(), svcTenant, testProductID, tmVersionID).Return(tmVersion(doc), nil).Times(2)
		got, err := e.svc.GetThingModelVersion(e.ctx, &productv1.GetThingModelVersionRequest{Name: versionName})
		require.NoError(t, err)
		assert.Equal(t, versionName, got.GetName())
		assert.Equal(t, "首发", got.GetDescription())
		assert.Equal(t, int32(5), got.GetColumnCount())
		assert.NotNil(t, got.GetThingModel())
		exp, err := e.svc.ExportThingModelVersion(e.ctx, &productv1.ExportThingModelVersionRequest{Name: versionName})
		require.NoError(t, err)
		assert.Equal(t, string(doc.Content), exp.GetContent(), "原样返回存储字节")
		assert.Equal(t, doc.SHA256, exp.GetContentSha256())
		assert.Equal(t, int64(1), exp.GetVersion())
	})

	t.Run("资源名不合法", func(t *testing.T) {
		t.Parallel()
		e := newTMSvcEnv(t)
		_, err := e.svc.GetThingModelVersion(e.ctx, &productv1.GetThingModelVersionRequest{Name: draftName})
		assert.ErrorIs(t, err, biz.ErrThingModelVersionNotFound)
		_, err = e.svc.ExportThingModelVersion(context.Background(),
			&productv1.ExportThingModelVersionRequest{Name: versionName})
		assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	})

	t.Run("列表按版本降序分页，过滤只支持 = >= <=", func(t *testing.T) {
		t.Parallel()
		e := newTMSvcEnv(t)
		rows := []*biz.ThingModelVersion{tmVersion(biz.ThingModelDoc{SHA256: doc.SHA256}), tmVersion(biz.ThingModelDoc{})}
		e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, testProductID, biz.LockNone).Return(tmProduct(2), nil)
		e.repo.EXPECT().ListVersions(gomock.Any(), svcTenant, testProductID, gomock.Any()).DoAndReturn(
			func(_ context.Context, _, _ uuid.UUID, q listing.Query) ([]*biz.ThingModelVersion, error) {
				assert.Equal(t, []listing.FilterCondition{{Field: "version", Op: listing.OpGe, Value: "1"}}, q.Filter)
				assert.Equal(t, listing.Page{Limit: 2}, q.Page)
				return rows, nil
			})
		got, err := e.svc.ListThingModelVersions(e.ctx, &productv1.ListThingModelVersionsRequest{
			Parent: "products/" + testProductID.String(), PageSize: 1, Filter: "version >= 1",
		})
		require.NoError(t, err)
		require.Len(t, got.GetThingModelVersions(), 1)
		assert.Nil(t, got.GetThingModelVersions()[0].GetThingModel(), "列表不含物模型内容")
		assert.NotEmpty(t, got.GetNextPageToken())

		for _, f := range []string{"version > 1", "version != 1", "name = x", "version = ("} {
			_, err := e.svc.ListThingModelVersions(e.ctx, &productv1.ListThingModelVersionsRequest{
				Parent: "products/" + testProductID.String(), Filter: f,
			})
			assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err), f)
		}
		_, err = e.svc.ListThingModelVersions(e.ctx, &productv1.ListThingModelVersionsRequest{
			Parent: "products/" + testProductID.String(), PageToken: "bad",
		})
		assert.Error(t, err)
	})
}

func TestThingModelAuditCodec(t *testing.T) {
	t.Parallel()
	c := aip.NewCodec("审计值")
	RegisterThingModelAudit(c)
	m, err := c.Encode(biz.ThingModelAudit{Model: tmModel(), SHA256: "abc", Version: 2})
	require.NoError(t, err)
	assert.True(t, proto.Equal(&productv1.ThingModelAuditSummary{ContentSha256: "abc", Version: 2, PropertyCount: 1}, m))
}

func TestCheckToProto(t *testing.T) {
	t.Parallel()
	got := checkToProto(&biz.ThingModelCheck{
		BaseVersion: 2, Truncated: true, WidenedColumns: 3, ExtPropertyCount: 4, Publishable: false,
		Issues: []tsl.Issue{
			{Severity: tsl.SeverityError, Rule: tsl.RuleTypeChanged, Path: "properties.a", Message: "m1"},
			{Severity: tsl.SeverityWarning, Rule: tsl.RuleRangeNarrowed, Path: "properties.b", Message: "m2"},
		},
	})
	assert.Equal(t, int64(2), got.GetBaseVersion())
	assert.True(t, got.GetTruncated())
	assert.Equal(t, int32(3), got.GetWidenedColumns())
	assert.Equal(t, int32(4), got.GetExtPropertyCount())
	require.Len(t, got.GetIssues(), 2)
	assert.Equal(t, productv1.CheckThingModelDraftResponse_SEVERITY_ERROR, got.GetIssues()[0].GetSeverity())
	assert.Equal(t, productv1.CheckThingModelDraftResponse_SEVERITY_WARNING, got.GetIssues()[1].GetSeverity())
	assert.Equal(t, "properties.b", got.GetIssues()[1].GetPath())
}
