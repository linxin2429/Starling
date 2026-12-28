package api_test

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	connectorv1 "github.com/linxin2429/Starling/api/gen/go/iot/connector/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	otav1 "github.com/linxin2429/Starling/api/gen/go/iot/ota/v1"
)

// TestP4CrossDomainResources 从资源属主的声明校验调用方的 AIP-122 引用，避免把资源名误传成裸 ID。
func TestP4CrossDomainResources(t *testing.T) {
	for _, tt := range []struct {
		msg      proto.Message
		field    protoreflect.Name
		number   protoreflect.FieldNumber
		resource proto.Message
	}{
		{&devicev1.Device{}, "gateway", 16, &devicev1.Device{}},
		{&connectorv1.DeviceSession{}, "gateway", 10, &devicev1.Device{}},
		{&datav1.MessageLog{}, "gateway", 19, &devicev1.Device{}},
		{&datav1.ConnectionLog{}, "gateway", 15, &devicev1.Device{}},
		{&iamv1.ResourceGrant{}, "resource_name", 4, &devicev1.DeviceGroup{}},
		{&commandv1.Job{}, "group", 11, &devicev1.DeviceGroup{}},
		{&commandv1.JobConfigPush{}, "config", 1, &devicev1.ProductConfig{}},
		{&commandv1.JobOtaUpgrade{}, "ota_package", 1, &otav1.OtaPackage{}},
		{&otav1.OtaModuleUpgrade{}, "job", 1, &commandv1.Job{}},
		{&datav1.JobLog{}, "job", 2, &commandv1.Job{}},
		{&datav1.JobLog{}, "execution", 3, &commandv1.JobExecution{}},
		{&datav1.OtaLog{}, "job", 9, &commandv1.Job{}},
		{&datav1.OtaLog{}, "execution", 10, &commandv1.JobExecution{}},
	} {
		msg := tt.msg.ProtoReflect().Descriptor()
		field := msg.Fields().ByName(tt.field)
		if field == nil || field.Number() != tt.number || field.Kind() != protoreflect.StringKind || field.IsList() {
			t.Errorf("%s.%s 应为编号 %d 的单个资源名", msg.FullName(), tt.field, tt.number)
			continue
		}
		resource := tt.resource.ProtoReflect().Descriptor()
		want, _ := proto.GetExtension(resource.Options(), annotations.E_Resource).(*annotations.ResourceDescriptor)
		got, _ := proto.GetExtension(field.Options(), annotations.E_ResourceReference).(*annotations.ResourceReference)
		if want.GetType() == "" || got.GetType() != want.GetType() {
			t.Errorf("%s 引用 %q，应与 %s 的资源类型 %q 相同", field.FullName(), got.GetType(), resource.FullName(), want.GetType())
		}
	}
}

// TestP4JobEnumCompatibility 任务放行、归档与查询各自定义枚举，跨服务转换须保留编号及含义。
func TestP4JobEnumCompatibility(t *testing.T) {
	// 排队中、执行中都不入归档。其余状态不能在任一读者中缺失或变号。
	terminal := maps.Clone(commandv1.JobExecution_State_name)
	delete(terminal, int32(commandv1.JobExecution_STATE_QUEUED))
	delete(terminal, int32(commandv1.JobExecution_STATE_IN_PROGRESS))
	for _, tt := range []struct {
		name           string
		source, target map[int32]string
	}{
		{"设备分组快照", devicev1.DeviceGroup_Type_name, commandv1.JobGroupSnapshot_Kind_name},
		{"任务升级用途", commandv1.JobOtaUpgrade_Purpose_name, otav1.PrepareUpgradesRequest_Purpose_name},
		{"固件下载协议", commandv1.JobOtaUpgrade_DownloadProtocol_name, otav1.DownloadProtocol_name},
		{"任务类型归档", commandv1.Job_Type_name, eventv1.JobExecutionRecord_Type_name},
		{"任务类型查询", eventv1.JobExecutionRecord_Type_name, datav1.JobLog_Type_name},
		{"任务终态归档", terminal, eventv1.JobExecutionRecord_State_name},
		{"任务终态查询", eventv1.JobExecutionRecord_State_name, datav1.JobLog_State_name},
		{"升级结果查询", eventv1.OtaModuleRecord_Result_name, datav1.OtaLog_State_name},
	} {
		// 类别前缀可能不同，例如 RESULT_SUCCEEDED 在日志中为 STATE_SUCCEEDED。
		if !maps.EqualFunc(tt.source, tt.target, func(src, dst string) bool {
			_, a, _ := strings.Cut(src, "_")
			_, b, _ := strings.Cut(dst, "_")
			return a == b
		}) {
			t.Errorf("%s 的枚举不一致，来源 %v，目标 %v", tt.name, tt.source, tt.target)
		}
	}
}

// TestP4ForwardedFields 逐项转交的输入必须在上下游通过相同的字段校验。
func TestP4ForwardedFields(t *testing.T) {
	for _, tt := range []struct {
		left, right proto.Message
		name        protoreflect.Name
	}{
		{&devicev1.TargetScope{}, &iamv1.ResolveResourceGrantsRequest{}, "subject"},
		{&devicev1.TargetScope{}, &iamv1.ResolveResourceGrantsRequest{}, "role_codes"},
		{&commonv1.BatchGetTenantUsageRequest{}, &iamv1.BatchGetTenantQuotasRequest{}, "tenant_ids"},
		{&commandv1.JobOtaUpgrade{}, &otav1.PrepareUpgradesRequest{}, "source_versions"},
		{&otav1.UpgradeItem{}, &commandv1.JobExecutionReport{}, "attempt"},
	} {
		a := tt.left.ProtoReflect().Descriptor().Fields().ByName(tt.name)
		b := tt.right.ProtoReflect().Descriptor().Fields().ByName(tt.name)
		if a == nil || b == nil || a.Kind() != b.Kind() || a.Cardinality() != b.Cardinality() {
			t.Errorf("%T 与 %T 的 %s 字段缺失或类型不一致", tt.left, tt.right, tt.name)
			continue
		}
		src, _ := proto.GetExtension(a.Options(), validate.E_Field).(*validate.FieldRules)
		dst, _ := proto.GetExtension(b.Options(), validate.E_Field).(*validate.FieldRules)
		if src == nil || !proto.Equal(src, dst) {
			t.Errorf("%s 与 %s 的校验规则不一致，来源 %v，目标 %v", a.FullName(), b.FullName(), src, dst)
		}
	}
}

// TestP4InternalMessageVisibility 反向检查公开方法的整棵消息树，嵌套、列表和映射均不能夹带内部授权或凭据。
// 清理进度只向北向共享 PurgeItem，核实、回执和事件通知本身不公开。
func TestP4InternalMessageVisibility(t *testing.T) {
	private := make(map[protoreflect.FullName]bool)
	for _, msg := range []proto.Message{
		&devicev1.TargetScope{}, &eventv1.DeviceRequest{},
		&commonv1.ResolvePurgeRequest{}, &commonv1.ResolvePurgeResponse{},
		&commonv1.ReportPurgeRequest{}, &commonv1.ReportPurgeResponse{}, &commonv1.PurgeRequestedPayload{},
	} {
		private[msg.ProtoReflect().Descriptor().FullName()] = true
	}
	seen := make(map[protoreflect.FullName]bool)
	var inspect func(protoreflect.MessageDescriptor, string)
	inspect = func(msg protoreflect.MessageDescriptor, path string) {
		file := msg.ParentFile()
		if private[msg.FullName()] || file.Services().ByName("InternalService") != nil ||
			file == devicev1.File_iot_device_v1_registration_proto || file == devicev1.File_iot_device_v1_device_operations_proto ||
			file == commonv1.File_iot_common_v1_usage_proto {
			t.Errorf("%s 可访问内部消息 %s", path, msg.FullName())
			return
		}
		if seen[msg.FullName()] {
			return
		}
		seen[msg.FullName()] = true
		for i := range msg.Fields().Len() {
			f := msg.Fields().Get(i)
			if child := f.Message(); child != nil {
				inspect(child, path+"."+string(f.Name()))
			}
		}
	}
	serviceOnly := []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE}
	protoregistry.GlobalFiles.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		if !strings.HasPrefix(string(file.Package()), "iot.") {
			return true
		}
		for i := range file.Services().Len() {
			methods := file.Services().Get(i).Methods()
			for j := range methods.Len() {
				m := methods.Get(j)
				auth, _ := proto.GetExtension(m.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
				if auth.GetInternal() && !auth.GetAllowAnonymous() && slices.Equal(auth.GetPrincipalTypes(), serviceOnly) &&
					!proto.HasExtension(m.Options(), annotations.E_Http) {
					continue
				}
				inspect(m.Input(), string(m.FullName())+" 请求")
				inspect(m.Output(), string(m.FullName())+" 响应")
			}
		}
		return true
	})
}
