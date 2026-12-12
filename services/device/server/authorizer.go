package server

import (
	"fmt"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/services/device/internal/data"
)

// newCallerAuthorizer 创建 device 的 grpcx.Authorizer（设计 D18）：USER / APP 主体委托给 users
// （authz.New(iamclient, WithStrictServiceScopes())）；SERVICE 主体按 internal.callers（服务名 → 内部权限码）逐方法放行，
// 放行与拒绝都计入 iot_device_internal_calls_total，未登记的调用方归为 unknown；「调用方 × 内部方法」的拒绝序列预先输出为 0。
func newCallerAuthorizer(users *authz.Authorizer, callers map[string][]string, m *data.Metrics,
) (*authz.CallerAuthorizer, error) {
	az, err := authz.NewCallerAuthorizer(users, callers, internalMethods(), m.InternalCall)
	if err != nil {
		return nil, fmt.Errorf("device: internal.callers: %w", err)
	}
	for caller, method := range az.Series() {
		m.InitInternalCallDenial(caller, method)
	}
	return az, nil
}

// internalMethods 返回 InternalService 全部方法的完整 gRPC 方法名（取自 InternalService_ServiceDesc）。device 中只有
// InternalService 允许 SERVICE 主体（其他服务的方法在 principal_types 校验处即拒绝），所以服务主体经过鉴权器的方法就是这些。
func internalMethods() []string {
	desc := devicev1.InternalService_ServiceDesc
	methods := make([]string, 0, len(desc.Methods))
	for _, md := range desc.Methods {
		methods = append(methods, "/"+desc.ServiceName+"/"+md.MethodName)
	}
	return methods
}
