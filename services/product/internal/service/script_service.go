package service

import (
	"context"
	"strings"

	"github.com/google/uuid"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

const scriptVersionCollection = "scriptVersions"

// ScriptService 实现 iot.product.v1.ScriptService，所有资源以调用方租户与产品 ID 限定。
type ScriptService struct {
	productv1.UnimplementedScriptServiceServer
	uc    *biz.ScriptUsecase
	pager *pagination.Pager
}

// NewScriptService 创建解析脚本服务。
func NewScriptService(uc *biz.ScriptUsecase, pager *pagination.Pager) *ScriptService {
	return &ScriptService{uc: uc, pager: pager}
}

func scriptTarget(ctx context.Context, name, etag string) (biz.DraftTarget, error) {
	parent, ok := strings.CutSuffix(name, "/scriptDraft")
	if !ok {
		return biz.DraftTarget{}, biz.ErrProductNotFound
	}
	tenantID, productID, err := target(ctx, parent)
	if err != nil {
		return biz.DraftTarget{}, err
	}
	rev, err := aip.ExpectedRevision(ctx, etag)
	if err != nil {
		return biz.DraftTarget{}, err
	}
	return biz.DraftTarget{TenantID: tenantID, ProductID: productID, ExpectedRevision: rev}, nil
}

func scriptVersionTarget(name string) (uuid.UUID, uuid.UUID, error) {
	notFound := biz.ErrProductScriptNotFound
	pid, vid, err := aip.ParseChildName(name, productCollection, scriptVersionCollection, notFound)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	id, err := aip.ParseID(vid, notFound)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	return pid, id, nil
}

// GetScriptDraft 返回草稿，尚未保存时返回初始 etag 且不设置 update_time。
func (s *ScriptService) GetScriptDraft(ctx context.Context, req *productv1.GetScriptDraftRequest,
) (*productv1.ScriptDraft, error) {
	t, err := scriptTarget(ctx, req.GetName(), "")
	if err != nil {
		return nil, err
	}
	d, err := s.uc.GetDraft(ctx, t.TenantID, t.ProductID)
	if err != nil {
		return nil, err
	}
	return scriptDraftToProto(d), nil
}

// UpdateScriptDraft 只更新 source。省略掩码时，空串按未提供处理。
func (s *ScriptService) UpdateScriptDraft(ctx context.Context, req *productv1.UpdateScriptDraftRequest,
) (*productv1.ScriptDraft, error) {
	pb := req.GetScriptDraft()
	t, err := scriptTarget(ctx, pb.GetName(), pb.GetEtag())
	if err != nil {
		return nil, err
	}
	fields, err := aip.ResolveMask(req.GetUpdateMask(), pb, "source")
	if err != nil {
		return nil, err
	}
	var source *string
	if len(fields) > 0 {
		source = new(pb.GetSource())
	}
	d, err := s.uc.UpdateDraft(ctx, t, source)
	if err != nil {
		return nil, err
	}
	return scriptDraftToProto(d), nil
}

// RunScriptDraft 调试已保存的草稿，脚本本身的错误由 outcome 表达。
func (s *ScriptService) RunScriptDraft(ctx context.Context, req *productv1.RunScriptDraftRequest,
) (*productv1.RunScriptDraftResponse, error) {
	t, err := scriptTarget(ctx, req.GetName(), req.GetEtag())
	if err != nil {
		return nil, err
	}
	out, err := s.uc.RunDraft(ctx, t, biz.ScriptInput{
		Function: biz.ScriptFunction(req.GetScriptFunction()), Topic: req.GetTopic(), Data: req.GetData(),
	})
	if err != nil {
		return nil, err
	}
	return scriptResultToProto(out), nil
}

// PublishScriptDraft 发布版本并返回摘要。
func (s *ScriptService) PublishScriptDraft(ctx context.Context, req *productv1.PublishScriptDraftRequest,
) (*productv1.ScriptVersion, error) {
	t, err := scriptTarget(ctx, req.GetName(), req.GetEtag())
	if err != nil {
		return nil, err
	}
	v, err := s.uc.Publish(ctx, t, req.GetDescription())
	if err != nil {
		return nil, err
	}
	return scriptVersionToProto(v, false), nil
}

// RevertScriptDraft 将同一产品的已发布版本复制到草稿。
func (s *ScriptService) RevertScriptDraft(ctx context.Context, req *productv1.RevertScriptDraftRequest,
) (*productv1.ScriptDraft, error) {
	t, err := scriptTarget(ctx, req.GetName(), req.GetEtag())
	if err != nil {
		return nil, err
	}
	pid, vid, err := scriptVersionTarget(req.GetScriptVersion())
	if err != nil {
		return nil, err
	}
	if pid != t.ProductID {
		return nil, biz.ErrProductScriptNotFound.WithMetadata("product_id", t.ProductID.String(),
			"version", vid.String())
	}
	d, err := s.uc.RevertDraft(ctx, t, vid)
	if err != nil {
		return nil, err
	}
	return scriptDraftToProto(d), nil
}

// GetScriptVersion 返回已校验摘要的单个脚本版本与源码。
func (s *ScriptService) GetScriptVersion(ctx context.Context, req *productv1.GetScriptVersionRequest,
) (*productv1.ScriptVersion, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	pid, vid, err := scriptVersionTarget(req.GetName())
	if err != nil {
		return nil, err
	}
	v, err := s.uc.GetVersion(ctx, caller.TenantID, pid, vid)
	if err != nil {
		return nil, err
	}
	return scriptVersionToProto(v, true), nil
}

// ListScriptVersions 按版本号降序分页返回脚本版本摘要。
func (s *ScriptService) ListScriptVersions(ctx context.Context, req *productv1.ListScriptVersionsRequest,
) (*productv1.ListScriptVersionsResponse, error) {
	tenantID, productID, err := target(ctx, req.GetParent())
	if err != nil {
		return nil, err
	}
	filter, err := versionFilter(req.GetFilter())
	if err != nil {
		return nil, err
	}
	page, err := s.pager.Resolve(pagination.Request{PageSize: req.GetPageSize(), PageToken: req.GetPageToken()},
		scriptVersionCollection, tenantID.String(), req.GetParent(), req.GetFilter())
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
	resp := &productv1.ListScriptVersionsResponse{
		ScriptVersions: make([]*productv1.ScriptVersion, len(rows)),
		NextPageToken:  next,
	}
	for i, v := range rows {
		resp.ScriptVersions[i] = scriptVersionToProto(v, false)
	}
	return resp, nil
}
