package api_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	connectorv1 "github.com/linxin2429/Starling/api/gen/go/iot/connector/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
)

// TestGatewayMethods 固定网关拓扑的北向权限、审计与服务调用边界。
func TestGatewayMethods(t *testing.T) {
	public := devicev1.File_iot_device_v1_device_service_proto.Services().ByName("DeviceService").Methods()
	internal := devicev1.File_iot_device_v1_internal_service_proto.Services().ByName("InternalService").Methods()
	for _, tc := range []struct {
		method           protoreflect.Name
		permission, path string
		write            bool
	}{
		{"ListSubDevices", "device:topology:read", "/api/v1/{parent=devices/*}/subDevices", false},
		{"AttachSubDevices", "device:topology:update", "/api/v1/{name=devices/*}:attachSubDevices", true},
		{"DetachSubDevices", "device:topology:update", "/api/v1/{name=devices/*}:detachSubDevices", true},
		{"BatchResolveSubDevices", "device:subDevice:resolve", "", false},
		{"CheckAttachedProducts", "device:subDevice:check", "", false},
		{"BatchGetDeviceGateways", "device:deviceGateway:read", "", false},
	} {
		m := public.ByName(tc.method)
		principals := []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_USER, commonv1.PrincipalType_PRINCIPAL_TYPE_APP}
		if tc.path == "" {
			m = internal.ByName(tc.method)
			principals = []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE}
		}
		if m == nil {
			t.Fatalf("缺少 %s", tc.method)
		}
		auth, ok := proto.GetExtension(m.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
		if !ok || auth.GetPermission() != tc.permission || auth.GetAudit() != tc.write || auth.GetAllowAnonymous() ||
			auth.GetInternal() != (tc.path == "") || !slices.Equal(auth.GetPrincipalTypes(), principals) {
			t.Errorf("%s 授权不符", m.FullName())
		}
		binding, ok := proto.GetExtension(m.Options(), annotations.E_Http).(*annotations.HttpRule)
		if !ok || (tc.path == "") != (binding == nil) {
			t.Errorf("%s HTTP 暴露范围不符", m.FullName())
		}
		if tc.write {
			if binding.GetPost() != tc.path || binding.GetBody() != "*" || m.Input().Fields().ByName("request_id") == nil {
				t.Errorf("%s 缺少 POST 绑定或幂等请求 ID", m.FullName())
			}
		} else if binding.GetGet() != tc.path {
			t.Errorf("%s HTTP 绑定不符", m.FullName())
		}
	}
}

// TestGatewayFieldNumbers 锁定各个读者解析的新增字段与错误码。
func TestGatewayFieldNumbers(t *testing.T) {
	for _, tc := range []struct {
		msg    proto.Message
		field  protoreflect.Name
		number protoreflect.FieldNumber
		kind   protoreflect.Kind
	}{
		{&devicev1.Device{}, "firmware_version", 15, protoreflect.StringKind},
		{&devicev1.Device{}, "gateway", 16, protoreflect.StringKind},
		{&devicev1.Device{}, "attach_time", 17, protoreflect.MessageKind},
		{&devicev1.DeviceAuthContext{}, "gateway_id", 8, protoreflect.StringKind},
		{&datav1.MessageLog{}, "gateway", 19, protoreflect.StringKind},
		{&datav1.ConnectionLog{}, "gateway", 15, protoreflect.StringKind},
		{&connectorv1.DeviceSession{}, "gateway", 10, protoreflect.StringKind},
		{&eventv1.ConnectionTrace{}, "gateway_id", 18, protoreflect.StringKind},
		{&alarmv1.AlarmInhibition{}, "by_gateway", 4, protoreflect.BoolKind},
	} {
		d := tc.msg.ProtoReflect().Descriptor()
		got := d.Fields().ByName(tc.field)
		if got == nil || got.Number() != tc.number || got.Kind() != tc.kind {
			t.Errorf("%s.%s 字段号或类型不符", d.FullName(), tc.field)
		}
	}
	if devicev1.DeviceErrorReason_DEVICE_ERROR_REASON_DEVICE_NOT_GATEWAY != 33 ||
		devicev1.DeviceErrorReason_DEVICE_ERROR_REASON_DEVICE_NOT_SUB_DEVICE != 34 ||
		devicev1.DeviceErrorReason_DEVICE_ERROR_REASON_DEVICE_ALREADY_ATTACHED != 35 ||
		devicev1.DeviceChangedPayload_CHANGE_TOPOLOGY != 6 ||
		devicev1.DeviceAccessRevokedPayload_REASON_TOPO_REMOVED != 4 {
		t.Fatal("归属枚举或错误编号变化")
	}
}

// TestGatewayTraceCompatibility 在已提交的直连样例上追加网关 ID，验证旧读者忽略和转发未知字段的行为。
func TestGatewayTraceCompatibility(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(sampleDir, "iot.device.connection.traced.v1.binpb"))
	if err != nil {
		t.Fatal(err)
	}
	direct := new(eventv1.ConnectionTrace)
	if err := proto.Unmarshal(raw, direct); err != nil || direct.GetGatewayId() != "" {
		t.Fatalf("无法作为直连追踪读取旧样例: %v", err)
	}
	sub := proto.CloneOf(direct)
	sub.GatewayId = sampleDeviceID
	d := direct.ProtoReflect().Descriptor()
	file := protodesc.ToFileDescriptorProto(d.ParentFile())
	file.SourceCodeInfo = nil
	for _, m := range file.GetMessageType() {
		if m.GetName() == "ConnectionTrace" {
			m.Field = m.Field[:17]
		}
	}
	p3, err := protodesc.NewFile(file, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatal(err)
	}
	for _, discard := range []bool{true, false} {
		old := dynamicpb.NewMessage(p3.Messages().ByName(d.Name()))
		dec := proto.UnmarshalOptions{DiscardUnknown: discard}
		if err := dec.Unmarshal(wireBytes(t, sub), old); err != nil {
			t.Fatal(err)
		}
		want := sub
		if discard {
			want = direct
		}
		got := new(eventv1.ConnectionTrace)
		if err := proto.Unmarshal(wireBytes(t, old), got); err != nil || !proto.Equal(got, want) {
			t.Errorf("P3 读者转发异常，discard=%v: %v", discard, err)
		}
	}
}
