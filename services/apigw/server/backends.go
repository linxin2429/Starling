package server

import (
	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	connectorv1 "github.com/linxin2429/Starling/api/gen/go/iot/connector/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	processorv1 "github.com/linxin2429/Starling/api/gen/go/iot/processor/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/services/apigw/internal/service"
)

// backends 返回后端登记表（设计第 8.2 节、D1）：后端名、受众、各服务的描述符全名与生成的 grpc-gateway 注册函数。
// 新服务接入只追加一项，并在配置 backends.<名> 中给出地址，同时在该服务的 principal_token.keys 登记 apigw 公钥。
// 各服务的 InternalService 没有 google.api.http，不在此登记。返回值而不是包级变量（GO-71）。
func backends() []service.BackendSpec {
	return []service.BackendSpec{iamBackend(), {
		// product 设计第 9.1 节：五个对外服务（受众 iot-internal）
		Name:     "product",
		Audience: audienceInternal,
		Services: []service.ServiceSpec{
			{FullName: "iot.product.v1.CategoryService", Register: productv1.RegisterCategoryServiceHandler},
			{FullName: "iot.product.v1.ProductService", Register: productv1.RegisterProductServiceHandler},
			{FullName: "iot.product.v1.ThingModelService", Register: productv1.RegisterThingModelServiceHandler},
			{FullName: "iot.product.v1.TopicClassService", Register: productv1.RegisterTopicClassServiceHandler},
			{FullName: "iot.product.v1.ScriptService", Register: productv1.RegisterScriptServiceHandler},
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
	}, {
		Name:     "connector",
		Audience: audienceInternal,
		Services: []service.ServiceSpec{
			{
				FullName: "iot.connector.v1.DeviceSessionService",
				Register: connectorv1.RegisterDeviceSessionServiceHandler,
			},
		},
	}, {
		Name:     "processor",
		Audience: audienceInternal,
		Services: []service.ServiceSpec{
			{
				FullName: "iot.processor.v1.ProcessorScriptCircuitService",
				Register: processorv1.RegisterProcessorScriptCircuitServiceHandler,
			},
		},
	}, {
		Name:     "data",
		Audience: audienceInternal,
		Services: []service.ServiceSpec{
			{FullName: "iot.data.v1.PropertyService", Register: datav1.RegisterPropertyServiceHandler},
			{FullName: "iot.data.v1.DeviceLogService", Register: datav1.RegisterDeviceLogServiceHandler},
			{FullName: "iot.data.v1.MessageTraceService", Register: datav1.RegisterMessageTraceServiceHandler},
			{FullName: "iot.data.v1.DlqMessageService", Register: datav1.RegisterDlqMessageServiceHandler},
			{FullName: "iot.data.v1.DlqReplayTaskService", Register: datav1.RegisterDlqReplayTaskServiceHandler},
			service.NewServiceSpec("iot.data.v1.AnalysisService", datav1.RegisterAnalysisServiceHandler),
			service.NewServiceSpec("iot.data.v1.RollupPolicyService", datav1.RegisterRollupPolicyServiceHandler),
			service.NewServiceSpec("iot.data.v1.DataExportTaskService", datav1.RegisterDataExportTaskServiceHandler),
		},
	}, {
		Name:     "command",
		Audience: audienceInternal,
		Services: []service.ServiceSpec{
			{FullName: "iot.command.v1.CommandService", Register: commandv1.RegisterCommandServiceHandler},
			{FullName: "iot.command.v1.BroadcastService", Register: commandv1.RegisterBroadcastServiceHandler},
			{
				FullName: "iot.command.v1.CommandScriptCircuitService",
				Register: commandv1.RegisterCommandScriptCircuitServiceHandler,
			},
		},
	}, ruleBackend(), alarmBackend(), notifyBackend()}
}

// iamBackend 单独使用 iam 受众，其余服务统一使用 iot-internal。
func iamBackend() service.BackendSpec {
	return service.BackendSpec{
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
	}
}

func ruleBackend() service.BackendSpec {
	return service.BackendSpec{
		Name:     "rule",
		Audience: audienceInternal,
		Services: []service.ServiceSpec{
			service.NewServiceSpec("iot.rule.v1.RuleService", rulev1.RegisterRuleServiceHandler),
			service.NewServiceSpec("iot.rule.v1.SinkService", rulev1.RegisterSinkServiceHandler),
			service.NewServiceSpec("iot.rule.v1.SubscriptionService", rulev1.RegisterSubscriptionServiceHandler),
		},
	}
}

func alarmBackend() service.BackendSpec {
	return service.BackendSpec{
		Name:     "alarm",
		Audience: audienceInternal,
		Services: []service.ServiceSpec{
			service.NewServiceSpec("iot.alarm.v1.AlarmTemplateService", alarmv1.RegisterAlarmTemplateServiceHandler),
			service.NewServiceSpec("iot.alarm.v1.AlarmPolicyService", alarmv1.RegisterAlarmPolicyServiceHandler),
			service.NewServiceSpec("iot.alarm.v1.AlarmSilenceService", alarmv1.RegisterAlarmSilenceServiceHandler),
			service.NewServiceSpec("iot.alarm.v1.OnCallGroupService", alarmv1.RegisterOnCallGroupServiceHandler),
			service.NewServiceSpec("iot.alarm.v1.AlarmService", alarmv1.RegisterAlarmServiceHandler),
			service.NewServiceSpec(
				"iot.alarm.v1.AlarmExportTaskService", alarmv1.RegisterAlarmExportTaskServiceHandler,
			),
		},
	}
}

func notifyBackend() service.BackendSpec {
	return service.BackendSpec{
		Name:     "notify",
		Audience: audienceInternal,
		Services: []service.ServiceSpec{
			service.NewServiceSpec("iot.notify.v1.ChannelService", notifyv1.RegisterChannelServiceHandler),
			service.NewServiceSpec("iot.notify.v1.ContactService", notifyv1.RegisterContactServiceHandler),
			service.NewServiceSpec("iot.notify.v1.TemplateService", notifyv1.RegisterTemplateServiceHandler),
			service.NewServiceSpec("iot.notify.v1.RouteService", notifyv1.RegisterRouteServiceHandler),
			service.NewServiceSpec("iot.notify.v1.AnnouncementService", notifyv1.RegisterAnnouncementServiceHandler),
			service.NewServiceSpec("iot.notify.v1.NotificationService", notifyv1.RegisterNotificationServiceHandler),
			service.NewServiceSpec("iot.notify.v1.PreferenceService", notifyv1.RegisterPreferenceServiceHandler),
			service.NewServiceSpec("iot.notify.v1.InboxService", notifyv1.RegisterInboxServiceHandler),
			service.NewServiceSpec(
				"iot.notify.v1.MyAnnouncementService", notifyv1.RegisterMyAnnouncementServiceHandler,
			),
		},
	}
}
