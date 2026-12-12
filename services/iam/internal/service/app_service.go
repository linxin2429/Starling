package service

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/emptypb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// AppService 实现 iot.iam.v1.AppService：只做 proto 与领域对象的转换、字段掩码与分页过滤解析，业务规则在 biz。
type AppService struct {
	iamv1.UnimplementedAppServiceServer

	apps  *biz.AppUsecase
	pager *pagination.Pager
}

// NewAppService 创建应用服务。
func NewAppService(apps *biz.AppUsecase, pager *pagination.Pager) *AppService {
	return &AppService{apps: apps, pager: pager}
}

// GetApp 实现 AppService。
func (s *AppService) GetApp(ctx context.Context, req *iamv1.GetAppRequest) (*iamv1.App, error) {
	id, err := appParseName(req.GetName())
	if err != nil {
		return nil, err
	}
	v, err := s.apps.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return appToProto(v), nil
}

// ListApps 实现 AppService。
func (s *AppService) ListApps(ctx context.Context, req *iamv1.ListAppsRequest) (*iamv1.ListAppsResponse, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	filter, err := listing.ParseFilter(req.GetFilter(), appFilterFields)
	if err != nil {
		return nil, err
	}
	order, err := listing.ParseOrderBy(req.GetOrderBy(), appOrderFields...)
	if err != nil {
		return nil, err
	}
	page, err := s.pager.Resolve(pagination.Request{
		PageSize: req.GetPageSize(), PageToken: req.GetPageToken(), Skip: req.GetSkip(),
	}, "apps", caller.TenantID.String(), req.GetFilter(), req.GetOrderBy())
	if err != nil {
		return nil, err
	}
	list, err := s.apps.List(ctx, listing.Query{Filter: filter, OrderBy: order, Page: page.Listing()})
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.pager, page, list.Apps)
	if err != nil {
		return nil, err
	}
	resp := &iamv1.ListAppsResponse{
		Apps: make([]*iamv1.App, 0, len(rows)), NextPageToken: next, TotalSize: roleTotalSize(list.Total),
	}
	for _, v := range rows {
		resp.Apps = append(resp.Apps, appToProto(v))
	}
	return resp, nil
}

// CreateApp 实现 AppService。request_id 只接受不去重（设计 Q6）。
func (s *AppService) CreateApp(ctx context.Context, req *iamv1.CreateAppRequest) (*iamv1.App, error) {
	if req.GetApp() == nil {
		return nil, biz.InvalidField("app", "必填")
	}
	in, err := appCreateFromProto(req.GetApp())
	if err != nil {
		return nil, err
	}
	v, err := s.apps.Create(ctx, in)
	if err != nil {
		return nil, err
	}
	return appToProto(v), nil
}

// UpdateApp 实现 AppService：update_mask 只允许顶层的 display_name、description、roles、scopes、ip_allowlist、
// rate_limit、owner；etag 取 app.etag 或 metadata if-match。
func (s *AppService) UpdateApp(ctx context.Context, req *iamv1.UpdateAppRequest) (*iamv1.App, error) {
	a := req.GetApp()
	if a == nil {
		return nil, biz.InvalidField("app", "必填")
	}
	id, err := appParseName(a.GetName())
	if err != nil {
		return nil, err
	}
	mask, err := aip.ResolveMask(req.GetUpdateMask(), a, appUpdatableFields...)
	if err != nil {
		return nil, err
	}
	in, err := appUpdateFromProto(a, mask)
	if err != nil {
		return nil, err
	}
	if in.ExpectedRevision, err = aip.ExpectedRevision(ctx, a.GetEtag()); err != nil {
		return nil, err
	}
	in.ID = id
	v, err := s.apps.Update(ctx, in)
	if err != nil {
		return nil, err
	}
	return appToProto(v), nil
}

// DeleteApp 实现 AppService。
func (s *AppService) DeleteApp(ctx context.Context, req *iamv1.DeleteAppRequest) (*emptypb.Empty, error) {
	id, err := appParseName(req.GetName())
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, req.GetEtag())
	if err != nil {
		return nil, err
	}
	if err := s.apps.Delete(ctx, id, rev, req.GetForce()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// DisableApp 实现 AppService。request_id 只接受不去重（重复禁用本身幂等）。
func (s *AppService) DisableApp(ctx context.Context, req *iamv1.DisableAppRequest) (*iamv1.App, error) {
	return s.setState(ctx, req.GetName(), req.GetEtag(), s.apps.Disable)
}

// EnableApp 实现 AppService。request_id 只接受不去重（重复启用本身幂等）。
func (s *AppService) EnableApp(ctx context.Context, req *iamv1.EnableAppRequest) (*iamv1.App, error) {
	return s.setState(ctx, req.GetName(), req.GetEtag(), s.apps.Enable)
}

// GetAccessKey 实现 AppService（不含 SK）。
func (s *AppService) GetAccessKey(ctx context.Context, req *iamv1.GetAccessKeyRequest) (*iamv1.AccessKey, error) {
	appID, id, err := appParseAccessKeyName(req.GetName())
	if err != nil {
		return nil, err
	}
	v, err := s.apps.GetAccessKey(ctx, appID, id)
	if err != nil {
		return nil, err
	}
	return accessKeyToProto(v), nil
}

// ListAccessKeys 实现 AppService：按创建时间倒序，含已过期的密钥（不含 SK）；分页令牌绑定租户与应用。
func (s *AppService) ListAccessKeys(ctx context.Context, req *iamv1.ListAccessKeysRequest,
) (*iamv1.ListAccessKeysResponse, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	appID, err := appParseName(req.GetParent())
	if err != nil {
		return nil, err
	}
	page, err := s.pager.Resolve(pagination.Request{PageSize: req.GetPageSize(), PageToken: req.GetPageToken()},
		"accessKeys", caller.TenantID.String(), appID.String())
	if err != nil {
		return nil, err
	}
	keys, err := s.apps.ListAccessKeys(ctx, appID, page.Listing())
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.pager, page, keys)
	if err != nil {
		return nil, err
	}
	resp := &iamv1.ListAccessKeysResponse{AccessKeys: make([]*iamv1.AccessKey, 0, len(rows)), NextPageToken: next}
	for _, v := range rows {
		resp.AccessKeys = append(resp.AccessKeys, accessKeyToProto(v))
	}
	return resp, nil
}

// CreateAccessKey 实现 AppService：响应含一次性 SK。request_id 只接受不去重（设计 Q6）。
func (s *AppService) CreateAccessKey(ctx context.Context, req *iamv1.CreateAccessKeyRequest,
) (*iamv1.AccessKey, error) {
	appID, err := appParseName(req.GetParent())
	if err != nil {
		return nil, err
	}
	if req.GetAccessKey() == nil {
		return nil, biz.InvalidField("access_key", "必填")
	}
	v, err := s.apps.CreateAccessKey(ctx, accessKeyCreateFromProto(appID, req.GetAccessKey()))
	if err != nil {
		return nil, err
	}
	return accessKeyToProto(v), nil
}

// DeleteAccessKey 实现 AppService。
func (s *AppService) DeleteAccessKey(ctx context.Context, req *iamv1.DeleteAccessKeyRequest) (*emptypb.Empty, error) {
	appID, id, err := appParseAccessKeyName(req.GetName())
	if err != nil {
		return nil, err
	}
	if err := s.apps.DeleteAccessKey(ctx, appID, id); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// RotateAccessKey 实现 AppService：grace_period 未设置时取默认 24 小时；新密钥含一次性 SK。request_id 只接受不去重
// （设计 Q6）。
func (s *AppService) RotateAccessKey(ctx context.Context, req *iamv1.RotateAccessKeyRequest,
) (*iamv1.RotateAccessKeyResponse, error) {
	appID, id, err := appParseAccessKeyName(req.GetName())
	if err != nil {
		return nil, err
	}
	var grace *time.Duration
	if req.GetGracePeriod() != nil {
		g := req.GetGracePeriod().AsDuration()
		grace = &g
	}
	r, err := s.apps.RotateAccessKey(ctx, appID, id, grace)
	if err != nil {
		return nil, err
	}
	return &iamv1.RotateAccessKeyResponse{
		NewAccessKey: accessKeyToProto(r.New), OldAccessKey: accessKeyToProto(r.Old),
	}, nil
}

// setState 是 DisableApp / EnableApp 的公共部分：解析资源名与 etag 后调用 fn。
func (s *AppService) setState(ctx context.Context, name, etag string,
	fn func(ctx context.Context, id uuid.UUID, expected int64) (*biz.AppView, error),
) (*iamv1.App, error) {
	id, err := appParseName(name)
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, etag)
	if err != nil {
		return nil, err
	}
	v, err := fn(ctx, id, rev)
	if err != nil {
		return nil, err
	}
	return appToProto(v), nil
}
