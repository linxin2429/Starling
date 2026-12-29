package api_test

import (
	"slices"
	"testing"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
)

// TestDeviceOperationsMethods 核对设备运维设计 §8 的路径、权限、调用主体、请求幂等标识与审计边界。
func TestDeviceOperationsMethods(t *testing.T) {
	t.Parallel()
	shadow := devicev1.File_iot_device_v1_device_shadow_service_proto.Services().Get(0)
	config := devicev1.File_iot_device_v1_product_config_service_proto.Services().Get(0)
	file := devicev1.File_iot_device_v1_device_file_service_proto.Services().Get(0)
	internal := devicev1.File_iot_device_v1_internal_service_proto.Services().Get(0)
	principals := []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_USER, commonv1.PrincipalType_PRINCIPAL_TYPE_APP}
	service := []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE}
	const (
		shadowName   = "/api/v1/{name=devices/*/shadow}"
		configName   = "/api/v1/{name=products/*/configs/*}"
		configParent = "/api/v1/{parent=products/*}/configs"
		fileName     = "/api/v1/{name=devices/*/files/*}"
		fileParent   = "/api/v1/{parent=devices/*}/files"
	)
	for _, tt := range []struct {
		svc                    protoreflect.ServiceDescriptor
		name                   protoreflect.Name
		verb, path, permission string
	}{
		{shadow, "GetDeviceShadow", "GET", shadowName, "device:deviceShadow:read"},
		{shadow, "MergeDeviceShadowDesired", "POST", shadowName + ":mergeDesired", "device:deviceShadow:update"},
		{config, "ListProductConfigs", "GET", configParent, "device:productConfig:read"},
		{config, "GetProductConfig", "GET", configName, "device:productConfig:read"},
		{config, "CreateProductConfig", "POST", configParent, "device:productConfig:create"},
		{config, "PublishProductConfig", "POST", configName + ":publish", "device:productConfig:publish"},
		{config, "DeleteProductConfig", "DELETE", configName, "device:productConfig:delete"},
		{config, "GenerateProductConfigDownloadUrl", "POST", configName + ":generateDownloadUrl", "device:productConfig:read"},
		{file, "ListDeviceFiles", "GET", fileParent, "device:deviceFile:read"},
		{file, "GetDeviceFile", "GET", fileName, "device:deviceFile:read"},
		{file, "GenerateDeviceFileDownloadUrl", "POST", fileName + ":generateDownloadUrl", "device:deviceFile:download"},
		{file, "DeleteDeviceFile", "DELETE", fileName, "device:deviceFile:delete"},
		{internal, "WriteRuleShadow", "", "", "device:ruleShadow:write"},
		{internal, "GetRuleShadowWrite", "", "", "device:ruleShadow:read"},
		{internal, "WriteJobShadow", "", "", "device:jobShadow:write"},
		{internal, "BuildConfigPush", "", "", "device:configPush:build"},
	} {
		t.Run(string(tt.name), func(t *testing.T) {
			t.Parallel()
			m := tt.svc.Methods().ByName(tt.name)
			if m == nil {
				t.Fatalf("未声明 %s.%s", tt.svc.Name(), tt.name)
			}
			wantPrincipals := principals
			if tt.verb == "" {
				wantPrincipals = service
			}
			rule, ok := proto.GetExtension(m.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
			if !ok || rule.GetAllowAnonymous() || rule.GetPermission() != tt.permission || rule.GetInternal() != (tt.verb == "") ||
				rule.GetAudit() != (tt.verb == "POST" || tt.verb == "DELETE") || !slices.Equal(rule.GetPrincipalTypes(), wantPrincipals) {
				t.Errorf("%s 授权或审计不符：%v", m.FullName(), rule)
			}
			if tt.verb == "" {
				if proto.HasExtension(m.Options(), annotations.E_Http) {
					t.Error("内部方法不能声明 HTTP 路径")
				}
				return
			}
			http, ok := proto.GetExtension(m.Options(), annotations.E_Http).(*annotations.HttpRule)
			if !ok || map[string]string{"GET": http.GetGet(), "POST": http.GetPost(), "DELETE": http.GetDelete()}[tt.verb] != tt.path ||
				(http.GetBody() == "*") != (tt.verb == "POST") {
				t.Errorf("%s HTTP 映射不符：%v", m.FullName(), http)
			}
			if (m.Input().Fields().ByName("request_id") != nil) != (tt.verb == "POST") {
				t.Errorf("%s 的幂等请求 ID 声明不符", m.FullName())
			}
		})
	}
}

// TestDeviceOperationsFields 固定 P4 增量字段号和不可回放的下载凭据。
func TestDeviceOperationsFields(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		msg    proto.Message
		name   protoreflect.Name
		number protoreflect.FieldNumber
	}{
		{&devicev1.Device{}, "reported_tags", 18},
		{&devicev1.RuleScopeDevice{}, "reported_tags", 12},
		{&devicev1.ResolveDeviceTargetsRequest{}, "candidate_device_ids", 12},
		{&devicev1.ResolveDeviceTargetsResponse{}, "group", 4},
		{&rulev1.RuleActionNode{}, "write_shadow", 19},
	} {
		f := tt.msg.ProtoReflect().Descriptor().Fields().ByName(tt.name)
		if f == nil || f.Number() != tt.number {
			t.Errorf("%T.%s 应使用字段号 %d", tt.msg, tt.name, tt.number)
		}
	}
	for _, tt := range []struct {
		msg  proto.Message
		name protoreflect.Name
	}{
		{&devicev1.GenerateDeviceFileDownloadUrlResponse{}, "download_url"},
		{&devicev1.GenerateProductConfigDownloadUrlResponse{}, "download_url"},
		{&devicev1.CreateProductConfigRequest{}, "content"},
		{&devicev1.BuildConfigPushResponse{}, "params_json"},
		{&devicev1.WriteJobShadowRequest{}, "desired"},
		{&devicev1.WriteRuleShadowRequest{}, "desired"},
		{&devicev1.MergeDeviceShadowDesiredRequest{}, "desired"},
	} {
		f := tt.msg.ProtoReflect().Descriptor().Fields().ByName(tt.name)
		if f == nil || proto.GetExtension(f.Options(), commonv1.E_Sensitivity) != commonv1.Sensitivity_SENSITIVITY_SECRET {
			t.Errorf("%T.%s 必须标为机密", tt.msg, tt.name)
		}
	}
	for _, msg := range []proto.Message{
		&devicev1.DeviceFile{}, &devicev1.ProductConfig{}, &devicev1.DeviceFileAuditSummary{}, &devicev1.DeviceShadowAuditSummary{},
	} {
		fields := msg.ProtoReflect().Descriptor().Fields()
		for _, name := range []protoreflect.Name{"download_url", "content", "desired", "reported"} {
			if fields.ByName(name) != nil {
				t.Errorf("%T 不应携带 %s", msg, name)
			}
		}
	}
}
