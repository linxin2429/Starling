package api_test

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
)

const sampleTenantCAID = "019f0000-0000-7000-8000-00000000000e"

// TestRegistrationBoundary 检查动态注册、JITP 和轮换资格接口仅接受内部服务主体。
func TestRegistrationBoundary(t *testing.T) {
	t.Parallel()
	methods := devicev1.File_iot_device_v1_internal_service_proto.Services().ByName("InternalService").Methods()
	for _, tc := range []struct {
		method     protoreflect.Name
		permission string
		audit      bool
	}{
		{"AuthorizeDeviceRegistration", "device:registration:authorize", false},
		{"RegisterDevice", "device:registration:execute", true},
		{"ProvisionDevice", "device:provision:execute", true},
		{"BatchGetDeviceStatus", "device:deviceStatus:read", false},
	} {
		m := methods.ByName(tc.method)
		if m == nil || proto.HasExtension(m.Options(), annotations.E_Http) {
			t.Fatalf("内部方法 %s 缺失或暴露了 HTTP 路由", tc.method)
		}
		rule, ok := proto.GetExtension(m.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
		if !ok || !rule.GetInternal() || rule.GetAllowAnonymous() || rule.GetPermission() != tc.permission ||
			rule.GetAudit() != tc.audit || !slices.Equal(rule.GetPrincipalTypes(),
			[]commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE}) {
			t.Errorf("%s 的授权或审计策略不符", m.FullName())
		}
	}

	for _, tc := range []struct {
		msg   proto.Message
		field protoreflect.Name
	}{
		{&devicev1.AuthorizeDeviceRegistrationRequest{}, "signature"},
		{&devicev1.RegisterDeviceResponse{}, "device_secret"},
	} {
		f := tc.msg.ProtoReflect().Descriptor().Fields().ByName(tc.field)
		if f == nil || proto.GetExtension(f.Options(), commonv1.E_Sensitivity) != commonv1.Sensitivity_SENSITIVITY_SECRET {
			t.Errorf("%T.%s 必须标注为机密", tc.msg, tc.field)
		}
	}
}

// TestPKICredentialCompatibility 固定 P4 契约第 7.1 节的增量字段号及旧消息缺省值。
func TestPKICredentialCompatibility(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		msg   proto.Message
		field protoreflect.Name
		tag   protoreflect.FieldNumber
	}{
		{&pkiv1.ResolveCertificateBindingResponse{}, "first_use_pending", 5},
		{&pkiv1.ResolveCertificateRevocationListRequest{}, "active_only", 2},
		{&pkiv1.CertificateRevokedPayload{}, "reason", 6},
		{&pkiv1.DeviceCertificate{}, "issuer_type", 17},
		{&pkiv1.DeviceCertificate{}, "replaces", 18},
		{&pkiv1.DeviceCertificate{}, "first_use_time", 19},
		{&pkiv1.DeviceCertificate{}, "retire_time", 20},
		{&pkiv1.DeviceCertificate{}, "revoke_reason", 21},
	} {
		f := tc.msg.ProtoReflect().Descriptor().Fields().ByName(tc.field)
		if f == nil || f.Number() != tc.tag {
			t.Errorf("%T.%s 须使用字段号 %d", tc.msg, tc.field, tc.tag)
		}
	}
	if new(pkiv1.ResolveCertificateRevocationListRequest).GetActiveOnly() ||
		new(pkiv1.ResolveCertificateBindingResponse).GetFirstUsePending() {
		t.Fatal("旧客户端缺省仍取完整 CRL，旧绑定不触发首次使用上报")
	}
	data, err := os.ReadFile(filepath.Join(sampleDir, "iot.pki.certificate.revoked.v1.binpb"))
	if err != nil {
		t.Fatal(err)
	}
	var event eventv1.DomainEvent
	if err := proto.Unmarshal(data, &event); err != nil {
		t.Fatal(err)
	}
	var revoked pkiv1.CertificateRevokedPayload
	if err := event.GetPayload().UnmarshalTo(&revoked); err != nil {
		t.Fatal(err)
	}
	if revoked.GetCertificateId() != event.GetAggregateId() || revoked.GetReason() != "" {
		t.Fatal("旧版吊销事件应保留证书身份且缺少吊销原因")
	}
}

// TestTenantCaRESTBindings 核对北向方法、路径、请求体绑定以及身份来自资源名的约束。
func TestTenantCaRESTBindings(t *testing.T) {
	t.Parallel()
	const (
		collection = "/api/v1/tenantCas"
		resource   = "/api/v1/{name=tenantCas/*}"
	)
	methods := pkiv1.File_iot_pki_v1_tenant_ca_service_proto.Services().ByName("TenantCaService").Methods()
	get := (*annotations.HttpRule).GetGet
	post := (*annotations.HttpRule).GetPost
	for _, tc := range []struct {
		name       protoreflect.Name
		route      func(*annotations.HttpRule) string
		path, body string
	}{
		{"CreateTenantCa", post, collection, "tenant_ca"},
		{"GetTenantCa", get, resource, ""},
		{"ListTenantCas", get, collection, ""},
		{"UpdateTenantCa", (*annotations.HttpRule).GetPatch, "/api/v1/{tenant_ca.name=tenantCas/*}", "tenant_ca"},
		{"DeleteTenantCa", (*annotations.HttpRule).GetDelete, resource, ""},
		{"VerifyTenantCa", post, resource + ":verify", "*"},
		{"EnableTenantCa", post, resource + ":enable", "*"},
		{"DisableTenantCa", post, resource + ":disable", "*"},
		{"ImportTenantCaCrl", post, resource + ":importCrl", "*"},
	} {
		m := methods.ByName(tc.name)
		if m == nil {
			t.Fatalf("缺少 %s 方法", tc.name)
		}
		rule, ok := proto.GetExtension(m.Options(), annotations.E_Http).(*annotations.HttpRule)
		if !ok || tc.route(rule) != tc.path || rule.GetBody() != tc.body || len(rule.GetAdditionalBindings()) != 0 {
			t.Errorf("%s 的 HTTP 映射不符", tc.name)
		}
	}
}
