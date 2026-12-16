package server

import (
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/services/apigw/internal/service"
)

// backends 返回后端登记表（设计第 8.2 节、D1）：后端名、受众、各服务的描述符全名与生成的 grpc-gateway 注册函数。
// 新服务接入只追加一项，并在配置 backends.<名> 中给出地址，同时在该服务的 principal_token.keys 登记 apigw 公钥。
// 各服务的 InternalService 没有 google.api.http，不在此登记。返回值而不是包级变量（GO-71）。
func backends() []service.BackendSpec {
	return []service.BackendSpec{{
		Name:     "iam",
		Audience: authn.AudienceInternalIAM,
		Services: []service.ServiceSpec{
			{FullName: "iot.iam.v1.AuthService", Register: iamv1.RegisterAuthServiceHandler},
			{FullName: "iot.iam.v1.AccountService", Register: iamv1.RegisterAccountServiceHandler},
			{FullName: "iot.iam.v1.TenantService", Register: iamv1.RegisterTenantServiceHandler},
			{FullName: "iot.iam.v1.SecurityPolicyService", Register: iamv1.RegisterSecurityPolicyServiceHandler},
			{FullName: "iot.iam.v1.UserService", Register: iamv1.RegisterUserServiceHandler},
			{FullName: "iot.iam.v1.SessionService", Register: iamv1.RegisterSessionServiceHandler},
			{FullName: "iot.iam.v1.DepartmentService", Register: iamv1.RegisterDepartmentServiceHandler},
			{FullName: "iot.iam.v1.RoleService", Register: iamv1.RegisterRoleServiceHandler},
			{FullName: "iot.iam.v1.MenuService", Register: iamv1.RegisterMenuServiceHandler},
			{FullName: "iot.iam.v1.AppService", Register: iamv1.RegisterAppServiceHandler},
			{FullName: "iot.iam.v1.AuditService", Register: iamv1.RegisterAuditServiceHandler},
		},
	}, {
		// product 设计第 9.1 节：四个对外服务（受众 iot-internal）
		Name:     "product",
		Audience: audienceInternal,
		Services: []service.ServiceSpec{
			{FullName: "iot.product.v1.CategoryService", Register: productv1.RegisterCategoryServiceHandler},
			{FullName: "iot.product.v1.ProductService", Register: productv1.RegisterProductServiceHandler},
			{FullName: "iot.product.v1.ThingModelService", Register: productv1.RegisterThingModelServiceHandler},
			{FullName: "iot.product.v1.TopicClassService", Register: productv1.RegisterTopicClassServiceHandler},
		},
	}, {
		// device 设计第 9.1 节：四个对外服务（受众 iot-internal）
		Name:     "device",
		Audience: audienceInternal,
		Services: []service.ServiceSpec{
			{FullName: "iot.device.v1.DeviceService", Register: devicev1.RegisterDeviceServiceHandler},
			{FullName: "iot.device.v1.DeviceGroupService", Register: devicev1.RegisterDeviceGroupServiceHandler},
			{
				FullName: "iot.device.v1.DeviceImportTaskService",
				Register: devicev1.RegisterDeviceImportTaskServiceHandler,
			},
			{
				FullName: "iot.device.v1.DeviceExportTaskService",
				Register: devicev1.RegisterDeviceExportTaskServiceHandler,
			},
		},
	}, {
		// 只登记证书管理服务。绑定核验与 CRL 仅供 connector 经 gRPC 调用。
		Name:     "pki",
		Audience: audienceInternal,
		Services: []service.ServiceSpec{
			{
				FullName: "iot.pki.v1.DeviceCertificateService",
				Register: pkiv1.RegisterDeviceCertificateServiceHandler,
			},
		},
	}}
}
