package service

import (
	"context"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// ThingModelService 实现 iot.product.v1.ThingModelService：只做 proto 与领域对象的转换（proto ↔ tsl.Model 使用 T2 的
// 转换器）、掩码与分页过滤解析，物模型规则、限流与发布判定在 biz。他租户的产品统一返回 PRODUCT_NOT_FOUND。
type ThingModelService struct {
	productv1.UnimplementedThingModelServiceServer

	uc    *biz.ThingModelUsecase
	pager *pagination.Pager
}

// NewThingModelService 创建物模型服务。
func NewThingModelService(uc *biz.ThingModelUsecase, pager *pagination.Pager) *ThingModelService {
	return &ThingModelService{uc: uc, pager: pager}
}

// 物模型资源名的段。
const (
	draftSuffix       = "/thingModelDraft"
	versionCollection = "thingModelVersions"
)

// versionFilterFields 是 ListThingModelVersions 可过滤的字段（version 只支持 =、>=、<=）。
var versionFilterFields = map[string]listing.FilterField{"version": {Ordered: true}}

// RegisterThingModelAudit 注册物模型审计值（biz.ThingModelAudit → ThingModelAuditSummary，D16）的编码。
func RegisterThingModelAudit(c *aip.Codec) {
	aip.Register(c, func(v biz.ThingModelAudit) (proto.Message, error) {
		return ThingModelAuditSummary(v.Model, v.SHA256, v.Version), nil
	})
}

// draftTarget 返回草稿资源名 products/{product}/thingModelDraft 对应的调用方租户与产品 ID。
func draftTarget(ctx context.Context, name string) (uuid.UUID, uuid.UUID, error) {
	product, ok := strings.CutSuffix(name, draftSuffix)
	if !ok {
		return uuid.Nil, uuid.Nil, biz.ErrProductNotFound
	}
	return target(ctx, product)
}

// versionTarget 解析版本资源名 products/{product}/thingModelVersions/{thing_model_version}，返回产品与版本记录 ID；
// 格式不符时返回 PRODUCT_TSL_VERSION_NOT_FOUND。
func versionTarget(name string) (uuid.UUID, uuid.UUID, error) {
	notFound := biz.ErrThingModelVersionNotFound
	pid, vid, err := aip.ParseChildName(name, productCollection, versionCollection, notFound)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	id, err := aip.ParseID(vid, notFound)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	return pid, id, nil
}

// GetThingModelDraft 实现 ThingModelService。
func (s *ThingModelService) GetThingModelDraft(ctx context.Context, req *productv1.GetThingModelDraftRequest,
) (*productv1.ThingModelDraft, error) {
	tenantID, productID, err := draftTarget(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	d, err := s.uc.GetDraft(ctx, tenantID, productID)
	if err != nil {
		return nil, err
	}
	return draftToProto(d), nil
}

// UpdateThingModelDraft 实现 ThingModelService：update_mask 只接受 thing_model 或 *。
func (s *ThingModelService) UpdateThingModelDraft(ctx context.Context, req *productv1.UpdateThingModelDraftRequest,
) (*productv1.ThingModelDraft, error) {
	pb := req.GetThingModelDraft()
	t, err := s.draftWriteTarget(ctx, pb.GetName(), pb.GetEtag())
	if err != nil {
		return nil, err
	}
	paths := req.GetUpdateMask().GetPaths()
	for _, p := range paths {
		if p != "thing_model" && p != "*" {
			return nil, biz.InvalidField("update_mask", "只接受 thing_model 或 *，不支持 "+p)
		}
	}
	// 省略掩码时只更新有值的字段（API-31）：未提供物模型即没有要更新的字段，返回当前草稿；
	// 显式掩码 thing_model / * 且未提供物模型时清空为空模型。
	var m *tsl.Model
	if len(paths) > 0 || pb.GetThingModel() != nil {
		m = ThingModelToTSL(pb.GetThingModel())
	}
	d, err := s.uc.UpdateDraft(ctx, t, m)
	if err != nil {
		return nil, err
	}
	return draftToProto(d), nil
}

// draftWriteTarget 返回修改草稿的目标（租户、产品与期望的草稿 revision）。
func (s *ThingModelService) draftWriteTarget(ctx context.Context, name, etag string) (biz.DraftTarget, error) {
	tenantID, productID, err := draftTarget(ctx, name)
	if err != nil {
		return biz.DraftTarget{}, err
	}
	rev, err := aip.ExpectedRevision(ctx, etag)
	if err != nil {
		return biz.DraftTarget{}, err
	}
	return biz.DraftTarget{TenantID: tenantID, ProductID: productID, ExpectedRevision: rev}, nil
}

// CheckThingModelDraft 实现 ThingModelService。
func (s *ThingModelService) CheckThingModelDraft(ctx context.Context, req *productv1.CheckThingModelDraftRequest,
) (*productv1.CheckThingModelDraftResponse, error) {
	tenantID, productID, err := draftTarget(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	c, err := s.uc.Check(ctx, tenantID, productID)
	if err != nil {
		return nil, err
	}
	return checkToProto(c), nil
}

// PublishThingModelDraft 实现 ThingModelService（request_id 只接受、不去重）。
func (s *ThingModelService) PublishThingModelDraft(ctx context.Context, req *productv1.PublishThingModelDraftRequest,
) (*productv1.ThingModelVersion, error) {
	t, err := s.draftWriteTarget(ctx, req.GetName(), req.GetEtag())
	if err != nil {
		return nil, err
	}
	v, err := s.uc.Publish(ctx, biz.PublishThingModelInput{
		DraftTarget: t, Description: req.GetDescription(), AcknowledgeWarnings: req.GetAcknowledgeWarnings(),
	})
	if err != nil {
		return nil, err
	}
	return versionToProto(v), nil
}

// RevertThingModelDraft 实现 ThingModelService：版本必须属于草稿所在的产品，否则返回 PRODUCT_TSL_VERSION_NOT_FOUND。
func (s *ThingModelService) RevertThingModelDraft(ctx context.Context, req *productv1.RevertThingModelDraftRequest,
) (*productv1.ThingModelDraft, error) {
	t, err := s.draftWriteTarget(ctx, req.GetName(), req.GetEtag())
	if err != nil {
		return nil, err
	}
	pid, vid, err := versionTarget(req.GetThingModelVersion())
	if err != nil {
		return nil, err
	}
	if pid != t.ProductID {
		return nil, biz.ErrThingModelVersionNotFound.WithMetadata("product_id", t.ProductID.String(),
			"version", vid.String())
	}
	d, err := s.uc.RevertDraft(ctx, t, vid)
	if err != nil {
		return nil, err
	}
	return draftToProto(d), nil
}

// ImportThingModelDraft 实现 ThingModelService。
func (s *ThingModelService) ImportThingModelDraft(ctx context.Context, req *productv1.ImportThingModelDraftRequest,
) (*productv1.ThingModelDraft, error) {
	t, err := s.draftWriteTarget(ctx, req.GetName(), req.GetEtag())
	if err != nil {
		return nil, err
	}
	d, err := s.uc.ImportDraft(ctx, t, []byte(req.GetContent()))
	if err != nil {
		return nil, err
	}
	return draftToProto(d), nil
}

// GetThingModelVersion 实现 ThingModelService。
func (s *ThingModelService) GetThingModelVersion(ctx context.Context, req *productv1.GetThingModelVersionRequest,
) (*productv1.ThingModelVersion, error) {
	tenantID, productID, versionID, err := s.versionRef(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	v, err := s.uc.GetVersion(ctx, tenantID, productID, versionID)
	if err != nil {
		return nil, err
	}
	return versionToProto(v), nil
}

// versionRef 返回调用方租户与版本资源名中的产品、版本记录 ID。
func (s *ThingModelService) versionRef(ctx context.Context, name string) (uuid.UUID, uuid.UUID, uuid.UUID, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return uuid.Nil, uuid.Nil, uuid.Nil, err
	}
	pid, vid, err := versionTarget(name)
	if err != nil {
		return uuid.Nil, uuid.Nil, uuid.Nil, err
	}
	return caller.TenantID, pid, vid, nil
}

// versionFilter 限制物模型与脚本版本列表的过滤运算符。
func versionFilter(raw string) ([]listing.FilterCondition, error) {
	filter, err := listing.ParseFilter(raw, versionFilterFields)
	if err != nil {
		return nil, err
	}
	for _, c := range filter {
		if c.Op != listing.OpEq && c.Op != listing.OpGe && c.Op != listing.OpLe {
			return nil, biz.InvalidField("filter", "version 只支持 =、>=、<=")
		}
	}
	return filter, nil
}

// ListThingModelVersions 实现 ThingModelService：按版本号降序，不支持自定义排序与 skip，结果不含物模型内容。
func (s *ThingModelService) ListThingModelVersions(ctx context.Context, req *productv1.ListThingModelVersionsRequest,
) (*productv1.ListThingModelVersionsResponse, error) {
	tenantID, productID, err := target(ctx, req.GetParent())
	if err != nil {
		return nil, err
	}
	filter, err := versionFilter(req.GetFilter())
	if err != nil {
		return nil, err
	}
	page, err := s.pager.Resolve(pagination.Request{PageSize: req.GetPageSize(), PageToken: req.GetPageToken()},
		versionCollection, tenantID.String(), req.GetParent(), req.GetFilter())
	if err != nil {
		return nil, err
	}
	list, err := s.uc.ListVersions(ctx, tenantID, productID, listing.Query{Filter: filter, Page: page.Listing()})
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.pager, page, list)
	if err != nil {
		return nil, err
	}
	resp := &productv1.ListThingModelVersionsResponse{
		ThingModelVersions: make([]*productv1.ThingModelVersion, 0, len(rows)), NextPageToken: next,
	}
	for _, v := range rows {
		resp.ThingModelVersions = append(resp.ThingModelVersions, versionToProto(v))
	}
	return resp, nil
}

// ExportThingModelVersion 实现 ThingModelService：原样返回发布时存储的规范字节。
func (s *ThingModelService) ExportThingModelVersion(ctx context.Context,
	req *productv1.ExportThingModelVersionRequest,
) (*productv1.ExportThingModelVersionResponse, error) {
	tenantID, productID, versionID, err := s.versionRef(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	v, err := s.uc.ExportVersion(ctx, tenantID, productID, versionID)
	if err != nil {
		return nil, err
	}
	return &productv1.ExportThingModelVersionResponse{
		Content: string(v.Doc.Content), ContentSha256: v.Doc.SHA256, Version: v.Version,
	}, nil
}

func draftToProto(d *biz.ThingModelDraft) *productv1.ThingModelDraft {
	return &productv1.ThingModelDraft{
		Name: biz.ThingModelDraftResourceName(d.ProductID), ThingModel: ThingModelFromTSL(d.Model),
		BaseVersion: d.BaseVersion, Changed: d.Changed, UpdateTime: timestamppb.New(d.UpdatedAt),
		Etag: aip.Etag(d.Revision),
	}
}

func versionToProto(v *biz.ThingModelVersion) *productv1.ThingModelVersion {
	out := &productv1.ThingModelVersion{
		Name: biz.ThingModelVersionResourceName(v.ProductID, v.ID), Version: v.Version, Description: v.Description,
		ContentSha256: v.Doc.SHA256, RowBytes: clampInt32(v.RowBytes), ColumnCount: clampInt32(v.ColumnCount),
		Creator: v.CreatedBy, CreateTime: timestamppb.New(v.CreatedAt),
	}
	if v.Model != nil {
		out.ThingModel = ThingModelFromTSL(v.Model)
	}
	return out
}

func checkToProto(c *biz.ThingModelCheck) *productv1.CheckThingModelDraftResponse {
	out := &productv1.CheckThingModelDraftResponse{
		Issues: make([]*productv1.CheckThingModelDraftResponse_Issue, 0, len(c.Issues)), Truncated: c.Truncated,
		BaseVersion: c.BaseVersion, RowBytes: clampInt32(c.RowBytes), RowBudgetBytes: tsl.RowBudgetBytes,
		ColumnCount: clampInt32(c.ColumnCount), MaxColumns: tsl.MaxColumns,
		AddedColumns: clampInt32(c.AddedColumns), WidenedColumns: clampInt32(c.WidenedColumns),
		Publishable: c.Publishable, ExtPropertyCount: clampInt32(c.ExtPropertyCount),
		MaxExtProperties: tsl.MaxExtProperties, LedgerBytes: clampInt32(c.LedgerBytes),
		MaxLedgerBytes: tsl.MaxLedgerBytes,
	}
	for _, is := range c.Issues {
		out.Issues = append(out.Issues, &productv1.CheckThingModelDraftResponse_Issue{
			Severity: productv1.CheckThingModelDraftResponse_Severity(clampInt32(int(is.Severity))),
			Rule:     is.Rule, Path: is.Path, Message: is.Message,
		})
	}
	return out
}
