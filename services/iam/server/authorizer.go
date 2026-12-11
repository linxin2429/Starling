package server

import (
	"fmt"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
)

// newCallerAuthorizer 创建 iam 的 grpcx.Authorizer（设计第 9.2 节）：USER / APP 主体委托给本地 authz.Authorizer
// （RoleProvider 直接调 biz，API-122）；SERVICE 主体按 internal.callers（服务名 → 允许的权限码）判定，
// 不采用 authz 的「无 Scopes 即放行」。放行与拒绝都计入 iot_iam_internal_calls_total，未登记的调用方归为 unknown；
// 「调用方 × 内部方法」的拒绝序列预先输出为 0。
func newCallerAuthorizer(users *authz.Authorizer, callers map[string][]string, m *data.Metrics,
) (*authz.CallerAuthorizer, error) {
	az, err := authz.NewCallerAuthorizer(users, callers, internalMethods(), m.InternalCall)
	if err != nil {
		return nil, fmt.Errorf("iam: internal.callers: %w", err)
	}
	for caller, method := range az.Series() {
		m.InitInternalCallDenial(caller, method)
	}
	return az, nil
}

// internalMethods 返回 InternalService 全部方法的完整 gRPC 方法名。iam 中只有 InternalService 允许 SERVICE 主体
// （其他服务的方法在 principal_types 校验处即拒绝），所以服务主体经过本鉴权器的方法就是这些。
func internalMethods() []string {
	desc := iamv1.InternalService_ServiceDesc
	methods := make([]string, 0, len(desc.Methods))
	for _, md := range desc.Methods {
		methods = append(methods, "/"+desc.ServiceName+"/"+md.MethodName)
	}
	return methods
}
