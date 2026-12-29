package service

import (
	"fmt"
	"strings"
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	egressv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/egress/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
)

const (
	p4Tenant   = "01900000-0000-7000-8000-000000000001"
	p4Provider = "01900000-0000-7000-8000-000000000002"
	p4User     = "01900000-0000-7000-8000-000000000003"
)

type iamValidationCase struct {
	name    string
	message proto.Message
	valid   bool
}

// 反例只允许业务输入违反规则，CEL 编译失败、求值异常等验证器自身错误必须让测试失败。
func checkIAMValidation(t *testing.T, cases []iamValidationCase) {
	t.Helper()
	v, err := protovalidate.New()
	require.NoError(t, err)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := v.Validate(tc.message)
			if tc.valid {
				require.NoError(t, err)
				return
			}
			var validation *protovalidate.ValidationError
			require.ErrorAs(t, err, &validation)
		})
	}
}

func TestP4MFAValidation(t *testing.T) {
	t.Parallel()
	token := "mc1." + strings.Repeat("a", 32) + "." + strings.Repeat("_", 43)
	challenge := &iamv1.MfaChallenge{ChallengeToken: token, Methods: []iamv1.MfaChallenge_Method{
		iamv1.MfaChallenge_METHOD_TOTP, iamv1.MfaChallenge_METHOD_RECOVERY_CODE,
	}}
	codes := make([]string, 10)
	for i := range codes {
		codes[i] = strings.Repeat(string(rune('A'+i)), 16)
	}
	code := &iamv1.VerifyLoginMfaRequest_Code{Code: "012345"}
	recovery := &iamv1.VerifyLoginMfaRequest_RecoveryCode{RecoveryCode: codes[0]}
	badRecovery := &iamv1.VerifyLoginMfaRequest_RecoveryCode{RecoveryCode: strings.Repeat("0", 16)}
	checkIAMValidation(t, []iamValidationCase{
		{"原有登录", &iamv1.LoginResponse{Tokens: &iamv1.AuthTokens{}}, true},
		{"空响应", &iamv1.LoginResponse{}, false},
		{"仅挑战", &iamv1.LoginResponse{MfaChallenge: challenge}, true},
		{"改密后绑定", &iamv1.ChangeExpiredPasswordResponse{MfaChallenge: challenge}, true},
		{"改密同时发令牌和挑战", &iamv1.ChangeExpiredPasswordResponse{
			Tokens: &iamv1.AuthTokens{}, MfaChallenge: challenge,
		}, false},
		{"前导零验证码", &iamv1.VerifyLoginMfaRequest{ChallengeToken: token, Proof: code}, true},
		{"恢复码", &iamv1.VerifyLoginMfaRequest{ChallengeToken: token, Proof: recovery}, true},
		{"缺少验证方式", &iamv1.VerifyLoginMfaRequest{ChallengeToken: token}, false},
		{"恢复码非base32", &iamv1.VerifyLoginMfaRequest{ChallengeToken: token, Proof: badRecovery}, false},
		{"挑战格式无效", &iamv1.VerifyLoginMfaRequest{ChallengeToken: p4User, Proof: code}, false},
		{"少于六位", &iamv1.CompleteAccountMfaEnrollmentRequest{Code: "12345"}, false},
		{"本人资源", &iamv1.GetAccountMfaRequest{Name: "account/mfa"}, true},
		{"指定其他用户", &iamv1.GetAccountMfaRequest{Name: "users/" + p4User + "/mfa"}, false},
		{"10个恢复码", &iamv1.RegenerateAccountRecoveryCodesResponse{RecoveryCodes: codes}, true},
		{"恢复码不足", &iamv1.CompleteAccountMfaEnrollmentResponse{RecoveryCodes: codes[:9]}, false},
		{"重复恢复码", &iamv1.CompleteLoginMfaEnrollmentResponse{
			RecoveryCodes: append([]string{codes[1]}, codes[1:]...),
		}, false},
	})
}

func ldapTestConfig() *iamv1.LdapConfig {
	return &iamv1.LdapConfig{
		Url: "ldaps://directory.example.org", BindDn: "cn=sync,dc=example,dc=org", BindPassword: "test",
		BaseDn: "dc=example,dc=org", UserFilter: "(uid={username})",
		SubjectAttribute: iamv1.LdapConfig_SUBJECT_ATTRIBUTE_ENTRY_UUID,
	}
}

func TestP4IdentityProviderValidation(t *testing.T) {
	t.Parallel()
	oidc := &iamv1.OidcConfig{Issuer: "https://id.example.org", ClientId: "console", Scopes: []string{"openid"}}
	provision := proto.CloneOf(oidc)
	provision.RequiredClaim = &iamv1.OidcRequiredClaim{Name: "team", Values: []string{"ops"}}
	createOIDC := func(c *iamv1.OidcConfig, auto bool) *iamv1.CreateIdentityProviderRequest {
		return &iamv1.CreateIdentityProviderRequest{IdentityProvider: &iamv1.IdentityProvider{
			Type: iamv1.IdentityProvider_TYPE_OIDC, DisplayName: "单点登录", AutoProvision: auto,
			Configuration: &iamv1.IdentityProvider_Oidc{Oidc: c},
		}}
	}
	ldap := &iamv1.CreateIdentityProviderRequest{IdentityProvider: &iamv1.IdentityProvider{
		Type: iamv1.IdentityProvider_TYPE_LDAP, DisplayName: "目录",
		Configuration: &iamv1.IdentityProvider_Ldap{Ldap: ldapTestConfig()},
	}}
	noPassword := proto.CloneOf(ldap)
	noPassword.GetIdentityProvider().GetLdap().BindPassword = ""
	patched := &iamv1.UpdateIdentityProviderRequest{IdentityProvider: &iamv1.IdentityProvider{
		Name: "identityProviders/" + p4Provider, DisplayName: "新名称",
	}}
	wrongProtocol := proto.CloneOf(ldap)
	wrongProtocol.GetIdentityProvider().Type = iamv1.IdentityProvider_TYPE_OIDC
	checkIAMValidation(t, []iamValidationCase{
		{"创建请求不能为空", &iamv1.CreateIdentityProviderRequest{}, false},
		{"授权码流程", createOIDC(oidc, false), true},
		{"创建缺少scope", createOIDC(&iamv1.OidcConfig{Issuer: oidc.GetIssuer(), ClientId: "console"}, false), false},
		{"自动开通", createOIDC(provision, true), true},
		{"自动开通缺少条件", createOIDC(oidc, true), false},
		{"未请求openid", &iamv1.OidcConfig{Scopes: []string{"profile"}}, false},
		{"签发方非HTTPS", &iamv1.OidcConfig{Issuer: "http://id.example.org"}, false},
		{"超大CA", &iamv1.OidcConfig{CaPem: strings.Repeat("x", 16385)}, false},
		{"声明值为空", &iamv1.OidcRequiredClaim{Name: "team"}, false},
		{"目录绑定", ldap, true},
		{"未提供目录口令", noPassword, false},
		{"协议与配置不匹配", wrongProtocol, false},
		{"只更新显示名", patched, true},
		{"明文连接", &iamv1.LdapConfig{Url: "ldap://directory.example.org"}, false},
		{"启用StartTLS", &iamv1.LdapConfig{Url: "ldap://directory.example.org", StartTls: true}, true},
		{"未包含占位符", &iamv1.LdapConfig{UserFilter: "(uid=*)"}, false},
		{"重复占位符", &iamv1.LdapConfig{UserFilter: "(|(uid={username})(mail={username}))"}, false},
	})
}

func TestP4IdentityEgressValidation(t *testing.T) {
	t.Parallel()
	verify := &egressv1.VerifyLdapCredentialRequest{
		TenantId: p4Tenant, ProviderId: p4Provider, Ldap: ldapTestConfig(), Username: "alice", Password: "test",
	}
	missing := proto.CloneOf(verify)
	missing.Password = ""
	connect := proto.CloneOf(verify)
	connect.TestConnectionOnly = true
	connect.Username, connect.Password = "", ""
	ambiguous := proto.CloneOf(verify)
	ambiguous.TestConnectionOnly = true
	code := &egressv1.ExchangeOidcCodeRequest{
		TenantId: p4Tenant, ProviderId: p4Provider, Issuer: "https://id.example.org", ClientId: "console",
		Code: "code", Nonce: "nonce", CodeVerifier: strings.Repeat("a", 43), RedirectUri: "https://app.example.org/login",
		RequiredClaim: &iamv1.OidcRequiredClaim{Name: "team", Values: []string{"ops"}},
		GroupNames:    []string{"engineering"},
	}
	duplicate := proto.CloneOf(code)
	duplicate.GroupNames = append(duplicate.GetGroupNames(), "engineering")
	weak := proto.CloneOf(code)
	weak.CodeVerifier = "too_short"
	subjects := make([]string, 501)
	for i := range subjects {
		subjects[i] = fmt.Sprintf("01900000-0000-7000-8000-%012d", i)
	}
	batch := func(n int) proto.Message {
		return &egressv1.BatchGetLdapUsersRequest{
			TenantId: p4Tenant, ProviderId: p4Provider, Ldap: ldapTestConfig(), Subjects: subjects[:n],
		}
	}
	failure := &egressv1.IdentityFailure{Stage: "validation", Reason: "claim_mismatch"}
	users := []*egressv1.LdapUser{{Subject: p4User, State: egressv1.LdapUser_STATE_ACTIVE}}
	checkIAMValidation(t, []iamValidationCase{
		{"目录登录", verify, true},
		{"拒绝空用户口令", missing, false},
		{"只测试连接", connect, true},
		{"连接测试混入用户凭据", ambiguous, false},
		{"授权码交换", code, true},
		{"重复组名", duplicate, false},
		{"PKCE长度不足", weak, false},
		{"拒绝空批次", batch(0), false},
		{"核对500个目录账号", batch(500), true},
		{"核对超过500个目录账号", batch(501), false},
		{"拒绝自定义失败内容", &egressv1.IdentityFailure{Stage: "validation", Reason: "external text"}, false},
		{"全批次成功", &egressv1.BatchGetLdapUsersResponse{Users: users}, true},
		{"失败时不返回部分结果", &egressv1.BatchGetLdapUsersResponse{Users: users, Failure: failure}, false},
		{"空结果不视为成功", &egressv1.BatchGetLdapUsersResponse{}, false},
	})
}

func TestP4ResourceGrantValidation(t *testing.T) {
	t.Parallel()
	const resourceType = "device.iot/DeviceGroup"
	names := make([]string, 11)
	for i := range names {
		names[i] = fmt.Sprintf("deviceGroups/01900000-0000-7000-8000-%012d", i)
	}
	roles := make([]string, 51)
	for i := range roles {
		roles[i] = fmt.Sprintf("role_%d", i)
	}
	query := func(n int) *iamv1.ResolveResourceGrantsRequest {
		return &iamv1.ResolveResourceGrantsRequest{
			TenantId: p4Tenant, Subject: "user:" + p4User, ResourceType: resourceType, RoleCodes: roles[:n],
		}
	}
	reverse := func(n int) proto.Message {
		return &iamv1.ResolveResourceGrantsRequest{TenantId: p4Tenant, ResourceNames: names[:n]}
	}
	mixed := query(1)
	mixed.ResourceNames = names[:1]
	app := query(1)
	app.Subject = "app:" + p4User
	read := iamv1.ResourceGrantAction_RESOURCE_GRANT_ACTION_READ
	grant := &iamv1.ResourceGrant{
		Subject: "users/" + p4User, ResourceType: resourceType, ResourceName: names[0],
		Actions: []iamv1.ResourceGrantAction{read},
	}
	directApp := proto.CloneOf(grant)
	directApp.Subject = "apps/" + p4User
	duplicate := proto.CloneOf(grant)
	duplicate.Actions = []iamv1.ResourceGrantAction{read, read}
	unknown := proto.CloneOf(grant)
	unknown.Actions = []iamv1.ResourceGrantAction{99}
	checkIAMValidation(t, []iamValidationCase{
		{"用户不带角色", query(0), true},
		{"应用按角色查授权", app, true},
		{"50个角色", query(50), true},
		{"51个角色", query(51), false},
		{"空反查", reverse(0), false},
		{"反查10组", reverse(10), true},
		{"反查11组", reverse(11), false},
		{"两种方式互斥", mixed, false},
		{"用户直接授权", grant, true},
		{"禁止应用直接授权", directApp, false},
		{"重复的操作", duplicate, false},
		{"未定义的操作", unknown, false},
		{"授权版本非负", &iamv1.PermissionChangedPayload{ResourceGrantVersion: -1}, false},
	})
}

func TestP4UserTaskAndAuditValidation(t *testing.T) {
	t.Parallel()
	names := make([]string, 101)
	for i := range names {
		names[i] = fmt.Sprintf("users/01900000-0000-7000-8000-%012d", i)
	}
	checkIAMValidation(t, []iamValidationCase{
		{"批量重置上限", &iamv1.BatchResetUserPasswordsRequest{Names: names[:100]}, true},
		{"批量重置目标为空", &iamv1.BatchResetUserPasswordsRequest{}, false},
		{"批量重置目标重复", &iamv1.BatchResetUserPasswordsRequest{Names: []string{names[0], names[0]}}, false},
		{"批量重置目标过多", &iamv1.BatchResetUserPasswordsRequest{Names: names}, false},
		{"指定职务", &iamv1.AppointUserOfficerRequest{Name: names[0], Officer: iamv1.Officer_OFFICER_SECURITY}, true},
		{"非法职务", &iamv1.AppointUserOfficerRequest{Name: names[0], Officer: 99}, false},
		{"不可省略职务", &iamv1.DismissUserOfficerRequest{Name: names[0]}, false},
		{"导入上限", &iamv1.GenerateUserImportUploadUrlRequest{ContentLengthBytes: 5 << 20}, true},
		{"导入超过5MiB", &iamv1.GenerateUserImportUploadUrlRequest{ContentLengthBytes: 5<<20 + 1}, false},
		{"导入引用上传ID", &iamv1.UserImportTask{UploadId: p4User}, true},
		{"导入不接受对象存储路径", &iamv1.UserImportTask{UploadId: "iam/uploads/test.csv"}, false},
		{"审计导出条件必填", &iamv1.AuditLogExportTask{}, false},
		{"登录导出条件必填", &iamv1.LoginLogExportTask{}, false},
		{"旧审计记录", &eventv1.AuditRecord{}, true},
		{"重复次数上限", &eventv1.AuditRecord{RepeatCount: 1000000}, true},
		{"重复次数超限", &eventv1.AuditRecord{RepeatCount: 1000001}, false},
		{"重复次数为负", &eventv1.AuditRecord{RepeatCount: -1}, false},
	})
}
