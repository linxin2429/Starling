package api_test

import (
	"slices"
	"testing"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	processorv1 "github.com/linxin2429/Starling/api/gen/go/iot/processor/v1"
)

// TestP4DataPlaneMethods 约束对外日志、重算和内部渲染的授权、审计与路由。
func TestP4DataPlaneMethods(t *testing.T) {
	t.Parallel()
	logs := datav1.File_iot_data_v1_device_log_service_proto.Services().ByName("DeviceLogService")
	replay := datav1.File_iot_data_v1_message_replay_task_service_proto.Services().ByName("MessageReplayTaskService")
	render := processorv1.File_iot_processor_v1_internal_service_proto.Services().ByName("InternalService")
	user := []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_USER}
	read := []commonv1.PrincipalType{user[0], commonv1.PrincipalType_PRINCIPAL_TYPE_APP}
	svc := []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE}
	for _, tc := range []struct {
		service               protoreflect.ServiceDescriptor
		method                protoreflect.Name
		principals            []commonv1.PrincipalType
		permission, get, post string
	}{
		{logs, "ListDeviceLogs", read, "data:deviceLog:read", "/api/v1/{parent=devices/*}/deviceLogs", ""},
		{logs, "ListJobLogs", read, "data:jobLog:read", "/api/v1/{parent=devices/*}/jobLogs", ""},
		{logs, "ListOtaLogs", read, "data:otaLog:read", "/api/v1/{parent=devices/*}/otaLogs", ""},
		{replay, "CreateMessageReplayTask", user, "data:messageReplayTask:create", "", "/api/v1/messageReplayTasks"},
		{replay, "GetMessageReplayTask", user, "data:messageReplayTask:read", "/api/v1/{name=messageReplayTasks/*}", ""},
		{replay, "ListMessageReplayTasks", user, "data:messageReplayTask:read", "/api/v1/messageReplayTasks", ""},
		{replay, "CancelMessageReplayTask", user, "data:messageReplayTask:cancel", "", "/api/v1/{name=messageReplayTasks/*}:cancel"},
		{render, "RenderUplink", svc, "processor:uplink:render", "", ""},
	} {
		m := tc.service.Methods().ByName(tc.method)
		if m == nil {
			t.Fatalf("缺少方法 %s", tc.method)
		}
		auth, ok := proto.GetExtension(m.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
		internal, write := tc.service == render, tc.post != ""
		if !ok || auth.GetAllowAnonymous() || auth.GetPermission() != tc.permission ||
			auth.GetInternal() != internal || auth.GetAudit() != write ||
			!slices.Equal(auth.GetPrincipalTypes(), tc.principals) {
			t.Errorf("%s 授权或审计策略不符", m.FullName())
		}
		http, _ := proto.GetExtension(m.Options(), annotations.E_Http).(*annotations.HttpRule)
		if (http == nil) != internal || http.GetGet() != tc.get || http.GetPost() != tc.post || len(http.GetAdditionalBindings()) != 0 {
			t.Errorf("%s HTTP 边界不符", m.FullName())
		}
		if write && m.Input().Fields().ByName("request_id") == nil {
			t.Errorf("%s 缺少幂等标识", m.FullName())
		}
	}
}

func TestP4DataPlaneFields(t *testing.T) {
	t.Parallel()
	event := (&eventv1.DeviceEvent{}).ProtoReflect().Descriptor()
	for _, tc := range []struct {
		typ    eventv1.DeviceEventType
		value  eventv1.DeviceEventType
		field  protoreflect.Name
		number protoreflect.FieldNumber
	}{
		{eventv1.DeviceEventType_DEVICE_EVENT_TYPE_REQUEST, 8, "request", 27},
		{eventv1.DeviceEventType_DEVICE_EVENT_TYPE_LOG, 9, "log", 28},
		{eventv1.DeviceEventType_DEVICE_EVENT_TYPE_JOB_EXECUTION, 10, "job_execution", 29},
		{eventv1.DeviceEventType_DEVICE_EVENT_TYPE_OTA_MODULE, 11, "ota_module", 30},
	} {
		f := event.Fields().ByName(tc.field)
		if tc.typ != tc.value || f == nil || f.Number() != tc.number || f.ContainingOneof() != event.Oneofs().ByName("payload") {
			t.Errorf("%s 事件枚举或 payload 编号有误", tc.field)
		}
	}
	plan := (&eventv1.ProcessingPlan{}).ProtoReflect().Descriptor()
	subjects := plan.Fields().ByNumber(34)
	index := plan.Messages().ByName("Output").Fields().ByNumber(5)
	if subjects == nil || subjects.Name() != "subjects" || !subjects.IsList() || subjects.Message() != plan.Messages().ByName("Subject") ||
		index == nil || index.Name() != "subject_index" || index.Kind() != protoreflect.Int32Kind {
		t.Error("格式 2 设备身份与输出索引有误")
	}
	for _, tc := range []struct {
		message proto.Message
		name    protoreflect.Name
	}{
		{&eventv1.DeviceRequest{}, "params"},
		{&processorv1.RenderUplinkRequest_Item{}, "payload"},
	} {
		field := tc.message.ProtoReflect().Descriptor().Fields().ByName(tc.name)
		if field == nil || proto.GetExtension(field.Options(), commonv1.E_Sensitivity) != commonv1.Sensitivity_SENSITIVITY_SECRET {
			t.Errorf("%T.%s 原文必须带 SECRET 标注", tc.message, tc.name)
		}
	}
}

// TestP4DeviceEventCompatibility 以只认识 P3 枚举与载荷的动态读者验证未知字段往返。
func TestP4DeviceEventCompatibility(t *testing.T) {
	t.Parallel()
	file := protodesc.ToFileDescriptorProto(eventv1.File_iot_event_v1_device_event_proto)
	file.SourceCodeInfo = nil
	for _, message := range file.GetMessageType() {
		if message.GetName() == "DeviceEvent" {
			message.Field = slices.DeleteFunc(message.Field, func(f *descriptorpb.FieldDescriptorProto) bool {
				return f.GetNumber() > 26
			})
		}
	}
	for _, enum := range file.GetEnumType() {
		if enum.GetName() == "DeviceEventType" {
			enum.Value = slices.DeleteFunc(enum.Value, func(v *descriptorpb.EnumValueDescriptorProto) bool {
				return v.GetNumber() > 7
			})
		}
	}
	legacy, err := protodesc.NewFile(file, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatal(err)
	}
	d := legacy.Messages().ByName("DeviceEvent")
	checked := 0
	for typ, sample := range p4DataPlaneSamples() {
		msg, err := sample.build()
		if err != nil {
			t.Fatal(err)
		}
		event, ok := msg.(*eventv1.DeviceEvent)
		if !ok {
			continue
		}
		old := dynamicpb.NewMessage(d)
		if err := proto.Unmarshal(wireBytes(t, event), old); err != nil {
			t.Fatal(err)
		}
		if old.WhichOneof(d.Oneofs().ByName("payload")) != nil || len(old.GetUnknown()) == 0 ||
			old.Get(d.Fields().ByName("mid")).String() != event.GetMid() {
			t.Errorf("P3 读者误解了 %s 的旧字段或新载荷", typ)
		}
		if err := sample.decode(wireBytes(t, old)); err != nil {
			t.Errorf("%s 经 P3 读者转发后丢失字段 %v", typ, err)
		}
		checked++
	}
	if checked != 4 {
		t.Errorf("应覆盖 4 种设备事件，实际 %d", checked)
	}
}
