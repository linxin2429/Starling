package api_test

import (
	"slices"
	"testing"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
)

// TestQuotaInternalMethods 核对批量限额、用量和设备统计的服务身份边界。OTA 的对应方法在 OTA 契约单独核对。
func TestQuotaInternalMethods(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		file       protoreflect.FileDescriptor
		method     protoreflect.Name
		permission string
	}{
		{iamv1.File_iot_iam_v1_internal_service_proto, "BatchGetTenantQuotas", "iam:tenantQuota:read"},
		{devicev1.File_iot_device_v1_internal_service_proto, "SummarizeDevices", "device:deviceSummary:read"},
		{iamv1.File_iot_iam_v1_internal_service_proto, "BatchGetTenantUsage", "iam:tenantUsage:read"},
		{devicev1.File_iot_device_v1_internal_service_proto, "BatchGetTenantUsage", "device:tenantUsage:read"},
		{productv1.File_iot_product_v1_internal_service_proto, "BatchGetTenantUsage", "product:tenantUsage:read"},
		{rulev1.File_iot_rule_v1_internal_service_proto, "BatchGetTenantUsage", "rule:tenantUsage:read"},
		{commandv1.File_iot_command_v1_internal_service_proto, "BatchGetTenantUsage", "command:tenantUsage:read"},
		{pkiv1.File_iot_pki_v1_internal_service_proto, "BatchGetTenantUsage", "pki:tenantUsage:read"},
	} {
		t.Run(test.permission, func(t *testing.T) {
			method := test.file.Services().ByName("InternalService").Methods().ByName(test.method)
			if method == nil {
				t.Fatalf("%s 缺少 %s", test.file.Package(), test.method)
			}
			rule, ok := proto.GetExtension(method.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
			if !ok || !rule.GetInternal() || rule.GetAllowAnonymous() || rule.GetPermission() != test.permission ||
				!slices.Equal(rule.GetPrincipalTypes(), []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE}) ||
				proto.HasExtension(method.Options(), annotations.E_Http) {
				t.Errorf("%s 内部权限或 HTTP 边界不符", method.FullName())
			}
			if test.method == "BatchGetTenantUsage" &&
				(method.Input().FullName() != "iot.common.v1.BatchGetTenantUsageRequest" ||
					method.Output().FullName() != "iot.common.v1.BatchGetTenantUsageResponse") {
				t.Errorf("%s 必须复用公共用量消息", method.FullName())
			}
		})
	}
}

// TestQuotaPublicMethods 固定权限码、审计、HTTP 路径和主体类型，避免将平台级用量开放给应用。
func TestQuotaPublicMethods(t *testing.T) {
	t.Parallel()
	usage := datav1.File_iot_data_v1_usage_service_proto.Services().ByName("UsageService")
	stats := datav1.File_iot_data_v1_statistics_service_proto.Services().ByName("StatisticsService")
	dash := datav1.File_iot_data_v1_dashboard_service_proto.Services().ByName("DashboardService")
	type endpoint struct {
		service    protoreflect.ServiceDescriptor
		method     protoreflect.Name
		permission string
		verb       string
		path       string
		body       string
	}
	tests := []endpoint{
		{usage, "GetQuotaUsage", "data:usage:read", "GET", "/api/v1/quotaUsage", ""},
		{usage, "QueryUsage", "data:usage:read", "GET", "/api/v1/usageRecords:query", ""},
		{usage, "ListTenantUsage", "data:tenantUsage:read", "GET", "/api/v1/tenantUsages", ""},
		{stats, "GetOverview", "data:statistics:read", "GET", "/api/v1/statistics:overview", ""},
		{stats, "ListProductStatistics", "data:statistics:read", "GET", "/api/v1/productStatistics", ""},
		{stats, "ListTopDevices", "data:statistics:read", "GET", "/api/v1/deviceStatistics:top", ""},
		{dash, "CreateDashboard", "data:dashboard:create", "POST", "/api/v1/dashboards", "dashboard"},
		{dash, "GetDashboard", "data:dashboard:read", "GET", "/api/v1/{name=dashboards/*}", ""},
		{dash, "ListDashboards", "data:dashboard:read", "GET", "/api/v1/dashboards", ""},
		{dash, "UpdateDashboard", "data:dashboard:update", "PATCH", "/api/v1/{dashboard.name=dashboards/*}", "dashboard"},
		{dash, "DeleteDashboard", "data:dashboard:delete", "DELETE", "/api/v1/{name=dashboards/*}", ""},
	}
	if n := usage.Methods().Len() + stats.Methods().Len() + dash.Methods().Len(); n != len(tests) {
		t.Fatalf("登记 %d 个方法，描述符中有 %d 个", len(tests), n)
	}
	for _, test := range tests {
		t.Run(string(test.method), func(t *testing.T) {
			m := test.service.Methods().ByName(test.method)
			if m == nil {
				t.Fatalf("%s 缺少 %s", test.service.Name(), test.method)
			}
			principals := []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_USER}
			if test.method != "ListTenantUsage" {
				principals = append(principals, commonv1.PrincipalType_PRINCIPAL_TYPE_APP)
			}
			auth, ok := proto.GetExtension(m.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
			if !ok || auth.GetInternal() || auth.GetAllowAnonymous() || auth.GetPermission() != test.permission ||
				auth.GetAudit() != (test.verb != "GET") || !slices.Equal(auth.GetPrincipalTypes(), principals) {
				t.Errorf("%s 权限或审计策略不符", m.FullName())
			}
			r, ok := proto.GetExtension(m.Options(), annotations.E_Http).(*annotations.HttpRule)
			if !ok || r.GetBody() != test.body || len(r.GetAdditionalBindings()) != 0 {
				t.Fatalf("%s 缺少唯一的 HTTP 映射或请求体不符", m.FullName())
			}
			paths := map[string]string{"GET": r.GetGet(), "POST": r.GetPost(), "PATCH": r.GetPatch(), "DELETE": r.GetDelete()}
			if paths[test.verb] != test.path {
				t.Errorf("期望 %s %s，实际为 %v", test.verb, test.path, r)
			}
		})
	}
}

// TestQuotaFieldCompatibility 保留 P3 存储档位的编号，并检查套餐默认、租户覆盖、实际生效三类限额互不混用。
func TestQuotaFieldCompatibility(t *testing.T) {
	t.Parallel()
	for _, field := range []struct {
		message  proto.Message
		name     protoreflect.Name
		number   protoreflect.FieldNumber
		behavior annotations.FieldBehavior
	}{
		{&iamv1.Tenant{}, "storage_tier", 6, annotations.FieldBehavior_OPTIONAL},
		{&iamv1.Tenant{}, "quota_overrides", 15, annotations.FieldBehavior_OPTIONAL},
		{&iamv1.Tenant{}, "quotas", 16, annotations.FieldBehavior_OUTPUT_ONLY},
		{&iamv1.Plan{}, "quotas", 6, annotations.FieldBehavior_OUTPUT_ONLY},
	} {
		desc := field.message.ProtoReflect().Descriptor()
		t.Run(string(desc.Name())+"_"+string(field.name), func(t *testing.T) {
			fd := desc.Fields().ByName(field.name)
			if fd == nil || fd.Number() != field.number {
				t.Fatalf("%s.%s 应为字段 %d", desc.Name(), field.name, field.number)
			}
			behaviors, ok := proto.GetExtension(fd.Options(), annotations.E_FieldBehavior).([]annotations.FieldBehavior)
			if !ok || !slices.Equal(behaviors, []annotations.FieldBehavior{field.behavior}) {
				t.Errorf("%s 字段行为不符，实际为 %v", fd.FullName(), behaviors)
			}
			if field.name != "storage_tier" && (!fd.IsMap() || fd.MapKey().Kind() != protoreflect.StringKind || fd.MapValue().Kind() != protoreflect.Int64Kind) {
				t.Errorf("%s 应为 map<string, int64>", fd.FullName())
			}
		})
	}
}

// TestQuotaUsagePresence 确保 REST 与 gRPC 往返不会混淆零用量和无采样。
func TestQuotaUsagePresence(t *testing.T) {
	t.Parallel()
	const sample = `{"items":[
		{"quota":"uplink_messages_per_day","limit":"1000000000","resetTime":"2026-12-29T00:00:00Z"},
		{"quota":"online_connections_per_tenant","limit":"100000","used":"0","ratio":0,"asOf":"2026-12-28T06:05:00Z"}
	]}`
	var rest, rpc datav1.QuotaUsage
	if err := protojson.Unmarshal([]byte(sample), &rest); err != nil {
		t.Fatal(err)
	}
	if err := proto.Unmarshal(wireBytes(t, &rest), &rpc); err != nil {
		t.Fatal(err)
	}
	if n := len(rpc.GetItems()); n != 2 {
		t.Fatalf("预期两项用量，实际为 %d 项", n)
	}
	missing, zero := rpc.GetItems()[0], rpc.GetItems()[1]
	if missing.Used != nil || missing.Ratio != nil || missing.GetAsOf() != nil || missing.GetResetTime() == nil {
		t.Errorf("无样本时只应保留限额和重置时间，实际为 %v", missing)
	}
	if zero.Used == nil || zero.GetUsed() != 0 || zero.Ratio == nil || zero.GetRatio() != 0 || zero.GetAsOf() == nil || zero.GetResetTime() != nil {
		t.Errorf("已观测的零用量必须保留，实际为 %v", zero)
	}
}
