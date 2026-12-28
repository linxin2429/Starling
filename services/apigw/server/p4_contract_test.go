package server

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	otav1 "github.com/linxin2429/Starling/api/gen/go/iot/ota/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"

	"github.com/linxin2429/Starling/services/apigw/internal/service"
)

// TestP4RouteContracts 在业务接入前核对所有北向契约能共用一张路由表。
// 各服务上线时将对应登记移至 backends，避免提前启动未部署的后端。
func TestP4RouteContracts(t *testing.T) {
	t.Parallel()
	pending := map[string][]service.ServiceSpec{
		"command": {
			service.NewServiceSpec("iot.command.v1.JobService", commandv1.RegisterJobServiceHandler),
		},
		"data": {
			service.NewServiceSpec("iot.data.v1.DashboardService", datav1.RegisterDashboardServiceHandler),
			service.NewServiceSpec("iot.data.v1.MessageReplayTaskService", datav1.RegisterMessageReplayTaskServiceHandler),
			service.NewServiceSpec("iot.data.v1.StatisticsService", datav1.RegisterStatisticsServiceHandler),
			service.NewServiceSpec("iot.data.v1.UsageService", datav1.RegisterUsageServiceHandler),
		},
		"device": {
			service.NewServiceSpec("iot.device.v1.DeviceFileService", devicev1.RegisterDeviceFileServiceHandler),
			service.NewServiceSpec("iot.device.v1.DeviceShadowService", devicev1.RegisterDeviceShadowServiceHandler),
			service.NewServiceSpec("iot.device.v1.ProductConfigService", devicev1.RegisterProductConfigServiceHandler),
		},
		"iam": {
			service.NewServiceSpec("iot.iam.v1.AuditLogExportTaskService", iamv1.RegisterAuditLogExportTaskServiceHandler),
			service.NewServiceSpec("iot.iam.v1.IdentityProviderService", iamv1.RegisterIdentityProviderServiceHandler),
			service.NewServiceSpec("iot.iam.v1.LoginLogExportTaskService", iamv1.RegisterLoginLogExportTaskServiceHandler),
			service.NewServiceSpec("iot.iam.v1.PlatformService", iamv1.RegisterPlatformServiceHandler),
			service.NewServiceSpec("iot.iam.v1.ResourceGrantService", iamv1.RegisterResourceGrantServiceHandler),
			service.NewServiceSpec("iot.iam.v1.UserImportTaskService", iamv1.RegisterUserImportTaskServiceHandler),
		},
		"ota": {
			service.NewServiceSpec("iot.ota.v1.OtaDeviceModuleService", otav1.RegisterOtaDeviceModuleServiceHandler),
			service.NewServiceSpec("iot.ota.v1.OtaPackageService", otav1.RegisterOtaPackageServiceHandler),
			service.NewServiceSpec("iot.ota.v1.OtaSigningKeyService", otav1.RegisterOtaSigningKeyServiceHandler),
		},
		"pki": {
			service.NewServiceSpec("iot.pki.v1.TenantCaService", pkiv1.RegisterTenantCaServiceHandler),
		},
	}
	specs := append(backends(), service.BackendSpec{Name: "ota", Audience: audienceInternal})
	for i := range specs {
		b := &specs[i]
		b.Services = append(b.Services, pending[b.Name]...)
		delete(pending, b.Name)
	}
	require.Empty(t, pending)
	routes, err := service.BuildRoutes(specs)
	require.NoError(t, err)
	require.Equal(t, 501, routes.Len())
	for _, r := range routes.Routes() {
		require.NotContains(t, r.RPC, ".InternalService/")
		if !r.Anonymous && r.Method != http.MethodGet {
			require.True(t, r.Audit, r.RPC)
		}
	}
}
