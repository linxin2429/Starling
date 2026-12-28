package api_test

import (
	"slices"
	"testing"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
)

// TestPKIBoundaries 固定令牌类型、授权、审计和 HTTP 边界，避免新增方法无意暴露签名能力。
func TestPKIBoundaries(t *testing.T) {
	user := commonv1.PrincipalType_PRINCIPAL_TYPE_USER
	app := commonv1.PrincipalType_PRINCIPAL_TYPE_APP
	service := commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE
	type rule struct {
		permission string
		principals []commonv1.PrincipalType
		write      bool
	}
	policies := map[protoreflect.Name]rule{
		"BatchGetTenantUsage":              {"pki:tenantUsage:read", []commonv1.PrincipalType{service}, false},
		"GetDeviceCertificate":             {"pki:deviceCertificate:read", []commonv1.PrincipalType{user, app}, false},
		"ListDeviceCertificates":           {"pki:deviceCertificate:read", []commonv1.PrincipalType{user, app}, false},
		"IssueDeviceCertificate":           {"pki:deviceCertificate:issue", []commonv1.PrincipalType{user, app}, true},
		"GenerateDeviceCertificate":        {"pki:deviceCertificate:generate", []commonv1.PrincipalType{user}, true},
		"RevokeDeviceCertificate":          {"pki:deviceCertificate:revoke", []commonv1.PrincipalType{user, app}, true},
		"ResolveCertificateBinding":        {"pki:certificateBinding:resolve", []commonv1.PrincipalType{service}, false},
		"ResolveCertificateRevocationList": {"pki:certificateRevocationList:read", []commonv1.PrincipalType{service}, false},
		"ListTrustedTenantCas":             {"pki:trustedCa:read", []commonv1.PrincipalType{service}, false},
		"AuthorizeCertificateProvisioning": {"pki:certificate:provision", []commonv1.PrincipalType{service}, false},
		"BindDeviceCertificate":            {"pki:certificate:bind", []commonv1.PrincipalType{service}, true},
		"ReportCertificateFirstUse":        {"pki:certificate:reportUse", []commonv1.PrincipalType{service}, true},
		"BatchResolveCertificateBindings":  {"pki:certificate:resolve", []commonv1.PrincipalType{service}, false},
		"CreateTenantCa":                   {"pki:tenantCa:create", []commonv1.PrincipalType{user}, true},
		"GetTenantCa":                      {"pki:tenantCa:read", []commonv1.PrincipalType{user, app}, false},
		"ListTenantCas":                    {"pki:tenantCa:read", []commonv1.PrincipalType{user, app}, false},
		"UpdateTenantCa":                   {"pki:tenantCa:update", []commonv1.PrincipalType{user}, true},
		"DeleteTenantCa":                   {"pki:tenantCa:delete", []commonv1.PrincipalType{user}, true},
		"VerifyTenantCa":                   {"pki:tenantCa:verify", []commonv1.PrincipalType{user}, true},
		"EnableTenantCa":                   {"pki:tenantCa:update", []commonv1.PrincipalType{user}, true},
		"DisableTenantCa":                  {"pki:tenantCa:update", []commonv1.PrincipalType{user}, true},
		"ImportTenantCaCrl":                {"pki:tenantCa:importCrl", []commonv1.PrincipalType{user, app}, true},
	}
	for _, file := range []protoreflect.FileDescriptor{
		pkiv1.File_iot_pki_v1_device_certificate_service_proto,
		pkiv1.File_iot_pki_v1_internal_service_proto,
		pkiv1.File_iot_pki_v1_tenant_ca_service_proto,
	} {
		methods := file.Services().Get(0).Methods()
		for i := range methods.Len() {
			m := methods.Get(i)
			want, ok := policies[m.Name()]
			if !ok {
				t.Fatalf("未登记的 RPC %s", m.FullName())
			}
			delete(policies, m.Name())
			auth, ok := proto.GetExtension(m.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
			internal := want.principals[0] == service
			if !ok || auth.GetAllowAnonymous() || auth.GetPermission() != want.permission ||
				auth.GetInternal() != internal || auth.GetAudit() != want.write ||
				!slices.Equal(auth.GetPrincipalTypes(), want.principals) {
				t.Errorf("%s 授权策略不符", m.FullName())
			}
			if proto.HasExtension(m.Options(), annotations.E_Http) == internal {
				t.Errorf("%s HTTP 边界不符", m.FullName())
			}
			if want.write && m.Input().Fields().ByName("request_id") == nil {
				t.Errorf("%s 缺少 request_id", m.FullName())
			}
		}
	}
	if len(policies) != 0 {
		t.Errorf("RPC 缺失 %v", policies)
	}
}

// TestPKIPrivateKeySensitivity 确保密钥字段只出现在代生成响应中，网关据此拒绝回放。
func TestPKIPrivateKeySensitivity(t *testing.T) {
	for _, msg := range []proto.Message{
		&pkiv1.DeviceCertificate{}, &pkiv1.CertificateAuditSummary{}, &pkiv1.CertificateRevokedPayload{},
		&pkiv1.TenantCa{}, &pkiv1.TrustedTenantCa{}, &pkiv1.TenantCaChangedPayload{}, &pkiv1.TenantCaAuditSummary{},
	} {
		if msg.ProtoReflect().Descriptor().Fields().ByName("private_key_pem") != nil {
			t.Errorf("%T 不得持有私钥", msg)
		}
	}
	desc := (&pkiv1.GenerateDeviceCertificateResponse{}).ProtoReflect().Descriptor()
	f := desc.Fields().ByName("private_key_pem")
	if f == nil || proto.GetExtension(f.Options(), commonv1.E_Sensitivity) != commonv1.Sensitivity_SENSITIVITY_SECRET {
		t.Fatal("代生成设备私钥没有使用 SECRET 标注")
	}
}
