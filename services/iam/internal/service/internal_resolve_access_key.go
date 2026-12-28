package service

import (
	"context"

	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// SetAccessKeys 设置 ResolveAccessKey 的依赖（由 server 的应用装配钩子在注册 InternalService 之前调用）。
func (s *InternalService) SetAccessKeys(r *biz.AccessKeyResolver) { s.accessKeys = r }

// ResolveAccessKey 实现 InternalService：调用方白名单由 server 的鉴权包装器判定，biz 再复核一次（只放行 apigw）。
// 响应含 SK 明文，不得记录日志。
func (s *InternalService) ResolveAccessKey(ctx context.Context, req *iamv1.ResolveAccessKeyRequest,
) (*iamv1.ResolveAccessKeyResponse, error) {
	r, err := s.accessKeys.Resolve(ctx, req.GetAccessKeyId())
	if err != nil {
		return nil, err
	}
	return resolvedAccessKeyToProto(r), nil
}

// resolvedAccessKeyToProto 组装 ResolveAccessKey 的响应：rate_limit 为空时省略，expire_time 为空表示长期有效。
func resolvedAccessKeyToProto(r *biz.ResolvedAccessKey) *iamv1.ResolveAccessKeyResponse {
	a := r.App
	depts := make([]string, len(r.Scope.Orgs))
	for i, id := range r.Scope.Orgs {
		depts[i] = id.String()
	}
	allow := make([]string, len(a.IPAllowlist))
	for i, p := range a.IPAllowlist {
		allow[i] = p.String()
	}
	out := &iamv1.ResolveAccessKeyResponse{
		TenantId: r.TenantID.String(), AppId: a.ID.String(), AppDisplayName: a.DisplayName,
		AccessKeyRef: r.AccessKeyRef, AppRevision: a.Revision,
		SecretAccessKey: string(r.Secret), RoleCodes: r.RoleCodes, Scopes: r.Scopes,
		DataScope: roleScopes[r.Scope.Scope], DepartmentIds: depts, IpAllowlist: allow,
	}
	if a.RateLimit != nil {
		out.RateLimit = &iamv1.App_RateLimit{RequestsPerSecond: a.RateLimit.RPS, Burst: a.RateLimit.Burst}
	}
	if r.ExpireAt != nil {
		out.ExpireTime = timestamppb.New(*r.ExpireAt)
	}
	return out
}
