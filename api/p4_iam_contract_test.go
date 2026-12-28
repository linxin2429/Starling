package api_test

import (
	"slices"
	"strings"
	"testing"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	egressv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/egress/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
)

func p4IAMEventSamples() map[string]eventSample {
	samples := map[string]eventSample{
		"iot.iam.user.credential_changed.v1": serviceSample("iam.user.credential_changed", "user", sampleUserID, 0,
			&iamv1.UserCredentialChangedPayload{
				UserId: sampleUserID, Change: iamv1.UserCredentialChangedPayload_CHANGE_MFA_ENROLLED,
				OccurredAt: timestamppb.New(sampleTime),
			}),
	}
	for kind, collection := range map[string]string{
		"user_import":  "userImportTasks",
		"audit_export": "auditLogExportTasks",
		"login_export": "loginLogExportTasks",
	} {
		prefix := "iot.iam." + kind
		samples[prefix+".step_scheduled.v1"] = taskStepSample(kind)
		samples[prefix+".task_updated.v1"] = taskUpdateSample("iam", kind, collection)
	}
	return samples
}

// TestP4IAMAuthBoundaries 逐项核对匿名、本人、管理与内部四类授权，匿名服务仍有一个鉴权的 Logout。
func TestP4IAMAuthBoundaries(t *testing.T) {
	auth := iamv1.File_iot_iam_v1_auth_service_proto.Services().Get(0)
	anonymous := 0
	for i := range auth.Methods().Len() {
		m := auth.Methods().Get(i)
		if m.Name() == "Logout" {
			checkIAMMethod(t, m, "", false, false)
			continue
		}
		anonymous++
		checkIAMMethod(t, m, "", true, false)
	}
	if anonymous != 11 {
		t.Fatalf("匿名方法应有 11 项，得到 %d", anonymous)
	}
	account := iamv1.File_iot_iam_v1_account_service_proto.Services().Get(0)
	if account.Methods().Len() != 15 {
		t.Fatalf("本人自助方法应有 15 项，得到 %d", account.Methods().Len())
	}
	for i := range account.Methods().Len() {
		m := account.Methods().Get(i)
		checkIAMMethod(t, m, "", false, false)
		if m.Input().Fields().ByName("user_id") != nil {
			t.Errorf("%s 不得从请求读取用户 ID", m.FullName())
		}
	}

	users := iamv1.File_iot_iam_v1_user_service_proto.Services().Get(0)
	for method, permission := range map[protoreflect.Name]string{
		"ResetUserMfa": "iam:user:resetMfa", "BatchResetUserPasswords": "iam:user:resetPassword",
		"ListUserIdentities": "iam:user:read", "UnlinkUserIdentity": "iam:user:update",
		"AppointUserOfficer": "iam:officer:appoint", "DismissUserOfficer": "iam:officer:dismiss",
	} {
		checkIAMMethod(t, users.Methods().ByName(method), permission, false, false)
	}
	iam := iamv1.File_iot_iam_v1_internal_service_proto.Services().Get(0)
	checkIAMMethod(t, iam.Methods().ByName("ResolveResourceGrants"), "iam:resourceGrant:resolve", false, true)

	egress := egressv1.File_iot_iam_egress_v1_internal_service_proto.Services().Get(0)
	if egress.FullName() != "iot.iam.egress.v1.InternalService" || egress.Methods().Len() != 4 {
		t.Fatalf("IAM 出站 RPC 边界已改变")
	}
	for method, permission := range map[protoreflect.Name]string{
		"ExchangeOidcCode": "iam:oidcCode:exchange", "GetOidcMetadata": "iam:oidcMetadata:read",
		"VerifyLdapCredential": "iam:ldapCredential:verify", "BatchGetLdapUsers": "iam:ldapUser:read",
	} {
		m := egress.Methods().ByName(method)
		checkIAMMethod(t, m, permission, false, true)
		for _, field := range []protoreflect.Name{"tenant_id", "provider_id", "group_names"} {
			if m.Input().Fields().ByName(field) == nil {
				t.Errorf("%s 缺少 %s", m.FullName(), field)
			}
		}
	}
}

func checkIAMMethod(t *testing.T, m protoreflect.MethodDescriptor, permission string, anonymous, internal bool) {
	t.Helper()
	if m == nil {
		t.Fatal("缺少 IAM 方法")
	}
	principals := []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_USER}
	if internal {
		principals = []commonv1.PrincipalType{commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE}
	} else if anonymous {
		principals = nil
	}
	auth, ok := proto.GetExtension(m.Options(), commonv1.E_Auth).(*commonv1.AuthRule)
	if !ok || auth.GetPermission() != permission || auth.GetInternal() != internal ||
		auth.GetAllowAnonymous() != anonymous || !slices.Equal(auth.GetPrincipalTypes(), principals) {
		t.Errorf("%s 鉴权边界不符", m.FullName())
	}
	httpRule, _ := proto.GetExtension(m.Options(), annotations.E_Http).(*annotations.HttpRule)
	if (httpRule != nil) == internal {
		t.Errorf("%s HTTP 暴露范围不符", m.FullName())
	}
	if internal {
		return
	}
	// 已有三个匿名方法沿用登录日志。所有新增写操作都要求独立审计。
	legacy := slices.Contains([]protoreflect.Name{"GenerateCaptcha", "Login", "RefreshToken"}, m.Name())
	if auth.GetAudit() != (httpRule.GetGet() == "" && !legacy) {
		t.Errorf("%s 审计标记不符", m.FullName())
	}
}

// TestP4IAMResourceAPIs 验证新资源的每一个操作都只限 USER，生成下载链接也要审计。
func TestP4IAMResourceAPIs(t *testing.T) {
	for _, tc := range []struct {
		file     protoreflect.FileDescriptor
		resource string
		actions  map[protoreflect.Name]string
	}{
		{iamv1.File_iot_iam_v1_identity_provider_service_proto, "identityProvider", map[protoreflect.Name]string{
			"CreateIdentityProvider": "create", "GetIdentityProvider": "read", "ListIdentityProviders": "read",
			"UpdateIdentityProvider": "update", "EnableIdentityProvider": "update", "DisableIdentityProvider": "update",
			"TestIdentityProvider": "test", "DeleteIdentityProvider": "delete",
		}},
		{iamv1.File_iot_iam_v1_resource_grant_service_proto, "resourceGrant", map[protoreflect.Name]string{
			"CreateResourceGrant": "create", "GetResourceGrant": "read", "ListResourceGrants": "read",
			"DeleteResourceGrant": "delete",
		}},
		{iamv1.File_iot_iam_v1_platform_service_proto, "platformOverview", map[protoreflect.Name]string{
			"GetPlatformOverview": "read",
		}},
		{iamv1.File_iot_iam_v1_user_import_task_service_proto, "userImportTask", map[protoreflect.Name]string{
			"GenerateUserImportUploadUrl": "create", "CreateUserImportTask": "create", "ListUserImportTasks": "read",
			"GetUserImportTask": "read", "CancelUserImportTask": "cancel", "GenerateUserImportTaskDownloadUrl": "read",
		}},
		{iamv1.File_iot_iam_v1_audit_log_export_task_service_proto, "auditLogExportTask", map[protoreflect.Name]string{
			"CreateAuditLogExportTask": "create", "ListAuditLogExportTasks": "read", "GetAuditLogExportTask": "read",
			"CancelAuditLogExportTask": "cancel", "GenerateAuditLogExportTaskDownloadUrl": "read",
		}},
		{iamv1.File_iot_iam_v1_login_log_export_task_service_proto, "loginLogExportTask", map[protoreflect.Name]string{
			"CreateLoginLogExportTask": "create", "ListLoginLogExportTasks": "read", "GetLoginLogExportTask": "read",
			"CancelLoginLogExportTask": "cancel", "GenerateLoginLogExportTaskDownloadUrl": "read",
		}},
	} {
		methods := tc.file.Services().Get(0).Methods()
		if methods.Len() != len(tc.actions) {
			t.Errorf("%s 方法数应为 %d", tc.resource, len(tc.actions))
		}
		for name, action := range tc.actions {
			checkIAMMethod(t, methods.ByName(name), "iam:"+tc.resource+":"+action, false, false)
		}
	}
}

// TestP4IAMSecretFields 固定本人凭据、身份源凭据与临时下载凭据的敏感标记。
func TestP4IAMSecretFields(t *testing.T) {
	for _, tc := range []struct {
		message proto.Message
		secrets string
	}{
		{&iamv1.MfaChallenge{}, "challenge_token"},
		{&iamv1.ChangeExpiredPasswordRequest{}, "mfa_code captcha_answer"},
		{&iamv1.VerifyLoginMfaRequest{}, "challenge_token code recovery_code"},
		{&iamv1.StartLoginMfaEnrollmentRequest{}, "challenge_token"},
		{&iamv1.StartLoginMfaEnrollmentResponse{}, "secret otpauth_uri"},
		{&iamv1.CompleteLoginMfaEnrollmentRequest{}, "challenge_token code"},
		{&iamv1.CompleteLoginMfaEnrollmentResponse{}, "recovery_codes"},
		{&iamv1.StartAccountMfaEnrollmentRequest{}, "password"},
		{&iamv1.StartAccountMfaEnrollmentResponse{}, "secret otpauth_uri"},
		{&iamv1.CompleteAccountMfaEnrollmentRequest{}, "code"},
		{&iamv1.CompleteAccountMfaEnrollmentResponse{}, "recovery_codes"},
		{&iamv1.RegenerateAccountRecoveryCodesResponse{}, "recovery_codes"},
		{&iamv1.RegenerateAccountRecoveryCodesRequest{}, "password code"},
		{&iamv1.DisableAccountMfaRequest{}, "password code"},
		{&iamv1.StartOidcLoginResponse{}, "browser_binding authorization_url"},
		{&iamv1.CompleteOidcLoginRequest{}, "state code browser_binding"},
		{&iamv1.LoginWithLdapRequest{}, "password captcha_answer"},
		{&iamv1.StartAccountIdentityLinkRequest{}, "password mfa_code"},
		{&iamv1.StartAccountIdentityLinkResponse{}, "browser_binding authorization_url"},
		{&iamv1.CompleteAccountIdentityLinkRequest{}, "state code browser_binding"},
		{&iamv1.LinkAccountLdapIdentityRequest{}, "password ldap_password mfa_code"},
		{&iamv1.UnlinkAccountIdentityRequest{}, "password mfa_code"},
		{&iamv1.OidcConfig{}, "client_secret"},
		{&iamv1.LdapConfig{}, "bind_password"},
		{&iamv1.TestIdentityProviderRequest{}, "password"},
		{&iamv1.AppointUserOfficerResponse{}, "temporary_password"},
		{&iamv1.BatchResetUserPasswordsResponse_Result{}, "temporary_password"},
		{&iamv1.GenerateUserImportUploadUrlResponse{}, "upload_url"},
		{&iamv1.GenerateUserImportTaskDownloadUrlResponse{}, "download_url"},
		{&iamv1.GenerateLoginLogExportTaskDownloadUrlResponse{}, "download_url"},
		{&iamv1.GenerateAuditLogExportTaskDownloadUrlResponse{}, "download_url"},
		{&egressv1.ExchangeOidcCodeRequest{}, "client_secret code code_verifier nonce"},
		{&egressv1.VerifyLdapCredentialRequest{}, "password"},
	} {
		d := tc.message.ProtoReflect().Descriptor()
		for name := range strings.FieldsSeq(tc.secrets) {
			f := d.Fields().ByName(protoreflect.Name(name))
			if f == nil || proto.GetExtension(f.Options(), commonv1.E_Sensitivity) != commonv1.Sensitivity_SENSITIVITY_SECRET {
				t.Errorf("%s.%s 未标记为 SECRET", d.FullName(), name)
			}
		}
	}
}

// TestP4IAMFields 校验跨版本约定的字段号与写入方向，防止凭据被当作可读属性。
func TestP4IAMFields(t *testing.T) {
	for _, tc := range []struct {
		message  proto.Message
		name     protoreflect.Name
		number   protoreflect.FieldNumber
		behavior annotations.FieldBehavior
	}{
		{&iamv1.LoginResponse{}, "mfa_challenge", 2, annotations.FieldBehavior_OUTPUT_ONLY},
		{&iamv1.ChangeExpiredPasswordResponse{}, "mfa_challenge", 2, annotations.FieldBehavior_OUTPUT_ONLY},
		{&iamv1.ChangeExpiredPasswordRequest{}, "mfa_code", 7, annotations.FieldBehavior_OPTIONAL},
		{&iamv1.Tenant{}, "initial_security_admin", 19, annotations.FieldBehavior_INPUT_ONLY},
		{&iamv1.Tenant{}, "initial_auditor", 20, annotations.FieldBehavior_INPUT_ONLY},
		{&iamv1.User{}, "mfa_enrolled", 20, annotations.FieldBehavior_OUTPUT_ONLY},
		{&iamv1.User{}, "local_password", 21, annotations.FieldBehavior_OUTPUT_ONLY},
		{&iamv1.LoginLog{}, "identity_provider", 12, annotations.FieldBehavior_OUTPUT_ONLY},
		{&iamv1.AuditLog{}, "repeat_count", 26, annotations.FieldBehavior_OUTPUT_ONLY},
		{&iamv1.SecurityPolicy{}, "mfa_policy", 9, annotations.FieldBehavior_OPTIONAL},
		{&iamv1.OidcConfig{}, "client_secret", 3, annotations.FieldBehavior_INPUT_ONLY},
		{&iamv1.LdapConfig{}, "bind_password", 4, annotations.FieldBehavior_INPUT_ONLY},
	} {
		d := tc.message.ProtoReflect().Descriptor()
		field := d.Fields().ByName(tc.name)
		if field == nil || field.Number() != tc.number {
			t.Fatalf("%s.%s 的字段号应为 %d", d.FullName(), tc.name, tc.number)
		}
		behaviors, _ := proto.GetExtension(field.Options(), annotations.E_FieldBehavior).([]annotations.FieldBehavior)
		if !slices.Contains(behaviors, tc.behavior) {
			t.Errorf("%s.%s 应为 %s", d.FullName(), tc.name, tc.behavior)
		}
	}
	if iamv1.LoginLog_EVENT_MFA_CHALLENGE != 5 || iamv1.PermissionChangedPayload_REASON_RESOURCE_GRANT_CHANGED != 7 {
		t.Error("新增登录事件或资源授权原因编号改变")
	}
	fields := (&iamv1.UserCredentialChangedPayload{}).ProtoReflect().Descriptor().Fields()
	if fields.Len() != 3 || fields.ByName("user_id") == nil || fields.ByName("change") == nil || fields.ByName("occurred_at") == nil {
		t.Error("凭据变化事件必须且仅可携带用户 ID、变化类型与时间")
	}
}

// TestP4IAMWireCompatibility 旧读者可以丢弃未知字段，也可以原样转发。旧客户端收到挑战时不得误读为令牌。
func TestP4IAMWireCompatibility(t *testing.T) {
	challenge := &iamv1.MfaChallenge{
		ChallengeToken: "mc1." + strings.Repeat("a", 32) + "." + strings.Repeat("b", 43),
		Methods:        []iamv1.MfaChallenge_Method{iamv1.MfaChallenge_METHOD_TOTP},
		ExpireTime:     timestamppb.New(sampleTime),
	}
	for _, tc := range []struct {
		message proto.Message
		added   int32
		name    protoreflect.Name
	}{
		{&iamv1.LoginResponse{MfaChallenge: challenge}, 2, "mfa_challenge"},
		{&iamv1.ChangeExpiredPasswordResponse{MfaChallenge: challenge}, 2, "mfa_challenge"},
		{&iamv1.PermissionChangedPayload{PermVersion: 2, OrgTreeVersion: 3, ResourceGrantVersion: 4}, 5, "resource_grant_version"},
		{&eventv1.AuditRecord{Id: sampleEventID, RepeatCount: 7}, 22, "repeat_count"},
	} {
		d := tc.message.ProtoReflect().Descriptor()
		t.Run(string(d.Name()), func(t *testing.T) {
			fd := protodesc.ToFileDescriptorProto(d.ParentFile())
			fd.SourceCodeInfo = nil
			for _, m := range fd.GetMessageType() {
				if m.GetName() == string(d.Name()) {
					m.Field = slices.DeleteFunc(m.Field, func(f *descriptorpb.FieldDescriptorProto) bool {
						return f.GetNumber() == tc.added
					})
				}
			}
			file, err := protodesc.NewFile(fd, protoregistry.GlobalFiles)
			if err != nil {
				t.Fatal(err)
			}
			old := dynamicpb.NewMessage(file.Messages().ByName(d.Name()))
			for _, discard := range []bool{true, false} {
				unmarshal := proto.UnmarshalOptions{DiscardUnknown: discard}
				if err := unmarshal.Unmarshal(wireBytes(t, tc.message), old); err != nil {
					t.Fatal(err)
				}
				got := tc.message.ProtoReflect().New().Interface()
				if err := proto.Unmarshal(wireBytes(t, old), got); err != nil {
					t.Fatal(err)
				}
				want := proto.Clone(tc.message)
				if discard {
					want.ProtoReflect().Clear(d.Fields().ByName(tc.name))
				}
				if !proto.Equal(got, want) {
					t.Errorf("discard_unknown=%t 旧读者往返结果不符", discard)
				}
			}
		})
	}
}
