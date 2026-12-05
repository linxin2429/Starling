package server

import (
	"context"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// registerRevocation 是吊销、uv、纪元、租户封禁与代租户的装配钩子（T2 替换，设计第 5.1、5.4、5.6、5.7 节）。
// T1 的桩 fail closed：状态表尚未实现，已认证的用户请求一律 503；代租户尚未实现，带 X-Tenant-Id 的一律 403；
// 代租户审计中间件不挂载（桩不会产生代租户主体）。
func registerRevocation(w *wireCtx) ([]app.Component, error) {
	w.stages.userGuard = unavailableGuard{}
	return nil, nil
}

// unavailableGuard 是 biz.UserGuard 的 fail closed 桩。
type unavailableGuard struct{}

// Check 实现 biz.UserGuard：带 X-Tenant-Id 返回 TENANT_MISMATCH，其余返回 ErrStateUnavailable。
func (unavailableGuard) Check(_ context.Context, _ biz.UserToken, req biz.UserRequest) (*principal.Principal, error) {
	if req.TargetTenant != "" {
		return nil, biz.ErrTenantMismatch
	}
	return nil, biz.ErrStateUnavailable
}
