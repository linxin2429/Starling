package api_test

import (
	"slices"
	"testing"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/genproto/googleapis/rpc/code"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
)

// purgeEventSamples 固定清理范围、重发次数和聚合身份。事件 ID 与清理编号各自独立。
func purgeEventSamples() map[string]eventSample {
	const purgeID = "019f0000-0000-7000-8000-000000000101"
	sample := func(typ string, scope commonv1.PurgeScope, attempt int32) eventSample {
		return serviceSample(typ, "purge", purgeID, 0,
			&commonv1.PurgeRequestedPayload{PurgeId: purgeID, Scope: scope, Attempt: attempt})
	}
	return map[string]eventSample{
		"iot.device.device.purge_requested.v1":   sample("device.device.purge_requested", commonv1.PurgeScope_PURGE_SCOPE_DEVICE_BATCH, 1),
		"iot.product.product.purge_requested.v1": sample("product.product.purge_requested", commonv1.PurgeScope_PURGE_SCOPE_PRODUCT, 2),
		"iot.iam.tenant.purge_requested.v1":      sample("iam.tenant.purge_requested", commonv1.PurgeScope_PURGE_SCOPE_TENANT, 3),
	}
}

// TestPurgeInformationBoundary 防止事件泄露目标标识，或调用方在回执中自行指定参与方。
func TestPurgeInformationBoundary(t *testing.T) {
	t.Parallel()
	payload := (&commonv1.PurgeRequestedPayload{}).ProtoReflect().Descriptor().Fields()
	if payload.Len() != 3 {
		t.Fatalf("清理提醒只能有三项，实际 %d 项", payload.Len())
	}
	for _, name := range []protoreflect.Name{"purge_id", "scope", "attempt"} {
		if payload.ByName(name) == nil {
			t.Errorf("缺少清理提醒字段 %s", name)
		}
	}
	for _, msg := range []proto.Message{&commonv1.ResolvePurgeRequest{}, &commonv1.ReportPurgeRequest{}} {
		if msg.ProtoReflect().Descriptor().Fields().ByName("participant") != nil {
			t.Errorf("%T 不得接受参与方字段", msg)
		}
	}
}

// TestPurgeEvidenceWire 保留旧回执的未证明语义，即使删除计数下限为零。
func TestPurgeEvidenceWire(t *testing.T) {
	t.Parallel()
	var report commonv1.ReportPurgeRequest
	// 旧消息仅设置轮次 2 和完成状态。新消息追加字段 8。
	wire := []byte{0x18, 2, 0x20, 4, 0x40, 1}
	if err := proto.Unmarshal(wire[:4], &report); err != nil {
		t.Fatal(err)
	}
	if report.GetState() != commonv1.ReportPurgeRequest_STATE_COMPLETED || report.GetZeroDeletionVerified() {
		t.Fatal("旧完成回执不能视为零删除证明")
	}
	if err := proto.Unmarshal(wire, &report); err != nil {
		t.Fatal(err)
	}
	if !report.GetZeroDeletionVerified() {
		t.Fatal("未读取字段 8 的显式证明")
	}
}

// TestPurgeInternalMethods 确保三个编排方共用同一对消息，仅服务主体可访问，均无北向映射。
func TestPurgeInternalMethods(t *testing.T) {
	t.Parallel()
	for service, file := range map[string]protoreflect.FileDescriptor{
		"iam":     iamv1.File_iot_iam_v1_internal_service_proto,
		"product": productv1.File_iot_product_v1_internal_service_proto,
		"device":  devicev1.File_iot_device_v1_internal_service_proto,
	} {
		methods := file.Services().ByName("InternalService").Methods()
		check := func(name, perm, prefix string, audit bool) {
			t.Helper()
			m := methods.ByName(protoreflect.Name(name))
			if m == nil {
				t.Fatalf("%s 缺少 %s", service, name)
			}
			if string(m.Input().FullName()) != prefix+name+"Request" || string(m.Output().FullName()) != prefix+name+"Response" {
				t.Errorf("%s 请求或响应类型不符合契约", m.FullName())
			}
			want := &commonv1.AuthRule{
				Permission: service + ":" + perm, Audit: audit, Internal: true,
				PrincipalTypes: []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE},
			}
			got, ok := proto.GetExtension(m.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
			if !ok || !proto.Equal(got, want) || proto.HasExtension(m.Options(), annotations.E_Http) {
				t.Errorf("%s 的内部权限或 HTTP 边界不符合契约", m.FullName())
			}
		}
		check("ResolvePurge", "purge:resolve", "iot.common.v1.", false)
		check("ReportPurge", "purge:report", "iot.common.v1.", true)
		if service == "device" {
			check("ListTenantDeviceIds", "deviceTarget:list", "iot.device.v1.", false)
		}
	}
}

// TestTenantPurgeMethods 核对注销、撤回和查证明的路径、权限及审计要求。
func TestTenantPurgeMethods(t *testing.T) {
	t.Parallel()
	methods := iamv1.File_iot_iam_v1_tenant_service_proto.Services().ByName("TenantService").Methods()
	for _, tc := range []struct {
		method     protoreflect.Name
		permission string
		output     protoreflect.FullName
		http       *annotations.HttpRule
	}{
		{"DeleteTenant", "iam:tenant:delete", "iot.iam.v1.Tenant", &annotations.HttpRule{
			Pattern: &annotations.HttpRule_Delete{Delete: "/api/v1/{name=tenants/*}"},
		}},
		{"UndeleteTenant", "iam:tenant:undelete", "iot.iam.v1.Tenant", &annotations.HttpRule{
			Pattern: &annotations.HttpRule_Post{Post: "/api/v1/{name=tenants/*}:undelete"}, Body: "*",
		}},
		{"GetTenantPurge", "iam:tenantPurge:read", "iot.iam.v1.TenantPurge", &annotations.HttpRule{
			Pattern: &annotations.HttpRule_Get{Get: "/api/v1/{name=tenants/*/purge}"},
		}},
	} {
		t.Run(string(tc.method), func(t *testing.T) {
			m := methods.ByName(tc.method)
			if m == nil || m.Output().FullName() != tc.output {
				t.Fatal("方法缺失或返回类型错误")
			}
			rule, ok := proto.GetExtension(m.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
			if !ok || rule.GetAllowAnonymous() || rule.GetInternal() || !rule.GetAudit() || rule.GetPermission() != tc.permission ||
				!slices.Equal(rule.GetPrincipalTypes(), []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_USER}) {
				t.Fatal("注销相关接口必须限制为指定权限的用户主体并审计")
			}
			http, ok := proto.GetExtension(m.Options(), annotations.E_Http).(*annotations.HttpRule)
			if !ok || !proto.Equal(http, tc.http) {
				t.Errorf("HTTP 映射为 %v，期望 %v", http, tc.http)
			}
		})
	}
}

// TestPurgeReasons 核对共享错误码和注销申请错误码的保留编号与类别。
func TestPurgeReasons(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		reason string
		number int32
		status code.Code
	}{
		{"PURGE_NOT_FOUND", 18, code.Code_NOT_FOUND},
		{"PURGE_ROUND_MISMATCH", 19, code.Code_ABORTED},
		{"TENANT_NOT_DISABLED", 100, code.Code_FAILED_PRECONDITION},
		{"TENANT_DELETING", 101, code.Code_FAILED_PRECONDITION},
		{"TENANT_NOT_DELETING", 102, code.Code_FAILED_PRECONDITION},
		{"TENANT_PURGE_STARTED", 103, code.Code_FAILED_PRECONDITION},
		{"TENANT_PURGE_DISABLED", 104, code.Code_FAILED_PRECONDITION},
		{"TENANT_PURGE_NOT_FOUND", 105, code.Code_NOT_FOUND},
	} {
		var r interface {
			Reason() string
			Code() int32
		}
		if tc.number < 100 {
			r = commonv1.CommonErrorReason(tc.number)
		} else {
			r = iamv1.IamErrorReason(tc.number)
		}
		if r.Reason() != tc.reason || r.Code() != int32(tc.status) {
			t.Errorf("编号 %d 得到 %s/%v，期望 %s/%v", tc.number, r.Reason(), r.Code(), tc.reason, tc.status)
		}
	}
}

// TestTenantPurgeFields 固定已发布字段后追加的注销状态和字段号，防止与同一批的限额字段冲突。
func TestTenantPurgeFields(t *testing.T) {
	t.Parallel()
	if iamv1.Tenant_STATE_DISABLED != 2 || iamv1.Tenant_STATE_DELETING != 3 ||
		iamv1.Tenant_STATE_PURGING != 4 || iamv1.Tenant_STATE_DELETED != 5 {
		t.Fatal("租户停用与注销的状态编号不符合共享契约")
	}
	for _, tc := range []struct {
		msg    proto.Message
		field  protoreflect.Name
		number protoreflect.FieldNumber
	}{
		{&iamv1.Tenant{}, "delete_time", 17},
		{&iamv1.Tenant{}, "purge_time", 18},
		{&iamv1.TenantState{}, "purge_phase", 6},
	} {
		f := tc.msg.ProtoReflect().Descriptor().Fields().ByName(tc.field)
		if f == nil || f.Number() != tc.number {
			t.Fatalf("%T.%s 应为字段 %d", tc.msg, tc.field, tc.number)
		}
		behavior, ok := proto.GetExtension(f.Options(), annotations.E_FieldBehavior).([]annotations.FieldBehavior)
		if !ok || !slices.Contains(behavior, annotations.FieldBehavior_OUTPUT_ONLY) {
			t.Errorf("%s 必须标为只读", f.FullName())
		}
	}
}
