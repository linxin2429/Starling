//go:build integration

package server

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/conf"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// setTenantPolicy 把租户的已存储安全策略设为 p（按 bootstrap 的写法准备，绕过用例）。
func setTenantPolicy(t *testing.T, e *testEnv, tenantID uuid.UUID, p *biz.SecurityPolicy) {
	t.Helper()
	raw, err := data.EncodePolicy(p)
	require.NoError(t, err)
	err = e.db.App.InTx(db.WithTenant(context.Background(), tenantID.String()), func(ctx context.Context) error {
		return e.db.App.Conn(ctx).Exec("UPDATE tenant_setting SET security_policy = ? WHERE tenant_id = ?",
			string(raw), tenantID).Error
	})
	require.NoError(t, err)
}

// policyITWithIP 在出站 context 上附加 apigw 设置的客户端 IP（令牌由 apigw 签发，iam 采信）。
func policyITWithIP(ctx context.Context, ip string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, grpcx.HeaderClientIP, ip)
}

// policyITOutbox 返回租户在 mq_outbox 中的全部记录（按写入顺序）。
func policyITOutbox(ctx context.Context, t *testing.T, e *testEnv, tenantID uuid.UUID) []deptOutboxRow {
	t.Helper()
	var rows []deptOutboxRow
	err := e.db.App.Conn(ctx).
		Raw("SELECT subject, payload FROM mq_outbox WHERE tenant_id = ? ORDER BY id", tenantID).Scan(&rows).Error
	require.NoError(t, err)
	return rows
}

// policyITAudits 返回租户 outbox 中的 security_policy.updated 审计（按写入顺序）。
func policyITAudits(ctx context.Context, t *testing.T, e *testEnv, tenantID uuid.UUID) []*eventv1.AuditRecord {
	t.Helper()
	var out []*eventv1.AuditRecord
	for _, row := range policyITOutbox(ctx, t, e, tenantID) {
		if row.Subject != "audit.iam.security_policy.updated" {
			continue
		}
		rec := &eventv1.AuditRecord{}
		require.NoError(t, proto.Unmarshal(row.Payload, rec))
		out = append(out, rec)
	}
	return out
}

// policyITField 返回错误 metadata 中 field 的取值（SECURITY_POLICY_INVALID）。
func policyITField(err error) string {
	return grpcx.FromError(err).Metadata()["field"]
}

// policyITPlatform 返回按 bootstrap 写法准备的平台租户策略：平台钳制后的默认值加两段白名单。
func policyITPlatform(cfg *conf.Config) *biz.SecurityPolicy {
	b := policyBounds(cfg)
	p := b.Effective(&b.Defaults, true)
	p.LoginIPAllowlist = []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("198.51.100.0/24")}
	return &p
}

// TestSecurityPolicyService 覆盖设计第 7.3 节：普通租户安全管理员可读写，系统管理员只读，padm 代租户可读写（审计的
// actor_tenant_id 为平台租户），应用不可调用；平台租户（要求登录白名单）受更严的边界、白名单不得含 /0、自锁保护；
// etag 冲突；Get → Update(*) 往返无变化、无 outbox 增量。
func TestSecurityPolicyService(t *testing.T) {
	e := startServerWith(t, func(c *conf.Config) { c.Platform.RequireLoginAllowlist = true })
	client := iamv1.NewSecurityPolicyServiceClient(e.conn)
	ctx := context.Background() // 读取 outbox 的数据库查询
	platform := biz.PlatformTenantID
	e.db.CreateTenant(t, testutil.TenantSpec{ID: platform, Code: biz.PlatformTenantCode, Plan: "platform", Platform: true})
	setTenantPolicy(t, e, platform, policyITPlatform(e.cfg))
	normal := e.db.CreateTenant(t, testutil.TenantSpec{Plan: "standard"})
	fx := newUserITFixture(e, normal)
	fx.templateRole(t, "tenant_security_admin")
	fx.templateRole(t, "tenant_admin")
	fx.role(t, "user_reader", "iam:user:read")

	secAdmin := roleITToken(t, e, principal.TypeUser, normal, "tenant_security_admin")
	sysAdmin := roleITToken(t, e, principal.TypeUser, normal, "tenant_admin")
	app := roleITToken(t, e, principal.TypeApp, normal, "tenant_security_admin")
	onBehalf := roleITPadm(t, e, normal)
	platformPadm := withToken(e.apigw.token(t, &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: platform.String(), PlatformAdmin: true,
		DataScope: principal.ScopeAll,
	}))
	get := &iamv1.GetSecurityPolicyRequest{Name: "securityPolicy"}
	minLength := func(n int32) *iamv1.UpdateSecurityPolicyRequest {
		return &iamv1.UpdateSecurityPolicyRequest{SecurityPolicy: &iamv1.SecurityPolicy{
			PasswordPolicy: &iamv1.SecurityPolicy_PasswordPolicy{MinLength: n},
		}}
	}
	allowlist := func(items ...string) *iamv1.UpdateSecurityPolicyRequest {
		return &iamv1.UpdateSecurityPolicyRequest{
			SecurityPolicy: &iamv1.SecurityPolicy{LoginIpAllowlist: items},
			UpdateMask:     &fieldmaskpb.FieldMask{Paths: []string{"login_ip_allowlist"}},
		}
	}

	t.Run("普通租户安全管理员", func(t *testing.T) {
		before, err := client.GetSecurityPolicy(secAdmin, get)
		require.NoError(t, err)
		assert.Equal(t, int32(12), before.GetPasswordPolicy().GetMinLength(), "空对象按默认值生效")
		got, err := client.UpdateSecurityPolicy(secAdmin, minLength(14))
		require.NoError(t, err)
		assert.Equal(t, int32(14), got.GetPasswordPolicy().GetMinLength())
		assert.NotEqual(t, before.GetEtag(), got.GetEtag())
		recs := policyITAudits(ctx, t, e, normal)
		require.Len(t, recs, 1)
		assert.Equal(t, []string{"password_policy.min_length"}, recs[0].GetChangedFields())
		assert.Equal(t, normal.String(), recs[0].GetTenantId())
		assert.Equal(t, normal.String(), recs[0].GetActorTenantId())
		assert.Equal(t, "iam.iot/SecurityPolicy", recs[0].GetResourceType())
	})

	t.Run("只有用户读取权限不能查看安全策略", func(t *testing.T) {
		reader := roleITToken(t, e, principal.TypeUser, normal, "user_reader")
		got, err := client.GetSecurityPolicy(reader, get)
		assert.Equal(t, errorx.CodePermissionDenied, userITCode(err))
		assert.Nil(t, got)
	})

	t.Run("普通租户系统管理员只读", func(t *testing.T) {
		_, err := client.GetSecurityPolicy(sysAdmin, get)
		require.NoError(t, err)
		_, err = client.UpdateSecurityPolicy(sysAdmin, minLength(15))
		assert.Equal(t, errorx.CodePermissionDenied, userITCode(err))
	})

	t.Run("padm 代租户", func(t *testing.T) {
		_, err := client.GetSecurityPolicy(onBehalf, get)
		require.NoError(t, err)
		got, err := client.UpdateSecurityPolicy(onBehalf, &iamv1.UpdateSecurityPolicyRequest{
			SecurityPolicy: &iamv1.SecurityPolicy{PasswordPolicy: &iamv1.SecurityPolicy_PasswordPolicy{HistoryCount: 7}},
		})
		require.NoError(t, err)
		assert.Equal(t, int32(7), got.GetPasswordPolicy().GetHistoryCount())
		recs := policyITAudits(ctx, t, e, normal)
		require.Len(t, recs, 2)
		assert.Equal(t, platform.String(), recs[1].GetActorTenantId(), "操作者属于平台租户")
		assert.Equal(t, normal.String(), recs[1].GetTenantId())
	})

	t.Run("应用不可调用", func(t *testing.T) {
		_, err := client.GetSecurityPolicy(app, get)
		assert.Equal(t, errorx.CodePermissionDenied, userITCode(err))
		_, err = client.UpdateSecurityPolicy(app, minLength(16))
		assert.Equal(t, errorx.CodePermissionDenied, userITCode(err))
	})

	t.Run("平台租户", func(t *testing.T) {
		got, err := client.GetSecurityPolicy(platformPadm, get)
		require.NoError(t, err)
		assert.Equal(t, int32(5), got.GetLockoutPolicy().GetMaxFailures())
		assert.Equal(t, 30*time.Minute, got.GetLockoutPolicy().GetLockDuration().AsDuration())
		assert.Equal(t, iamv1.SecurityPolicy_CaptchaPolicy_MODE_ALWAYS, got.GetCaptchaPolicy().GetMode())
		assert.Equal(t, 30*time.Minute, got.GetSessionPolicy().GetIdleTimeout().AsDuration())
		assert.Equal(t, 8*time.Hour, got.GetSessionPolicy().GetAbsoluteTimeout().AsDuration())
		assert.Equal(t, []string{"192.0.2.0/24", "198.51.100.0/24"}, got.GetLoginIpAllowlist())

		failures := []struct {
			name  string
			req   *iamv1.UpdateSecurityPolicyRequest
			field string
		}{
			{"失败次数超过平台上限", &iamv1.UpdateSecurityPolicyRequest{SecurityPolicy: &iamv1.SecurityPolicy{
				LockoutPolicy: &iamv1.SecurityPolicy_LockoutPolicy{MaxFailures: 6},
			}}, "lockout_policy.max_failures"},
			{"验证码 NEVER", &iamv1.UpdateSecurityPolicyRequest{SecurityPolicy: &iamv1.SecurityPolicy{
				CaptchaPolicy: &iamv1.SecurityPolicy_CaptchaPolicy{Mode: iamv1.SecurityPolicy_CaptchaPolicy_MODE_NEVER},
			}}, "captcha_policy.mode"},
			{"显式掩码清空白名单", allowlist(), "login_ip_allowlist"},
			{"白名单含 0.0.0.0/0", allowlist("0.0.0.0/0"), "login_ip_allowlist"},
		}
		for _, f := range failures {
			_, err := client.UpdateSecurityPolicy(platformPadm, f.req)
			assert.Equal(t, "SECURITY_POLICY_INVALID", userITReason(err), f.name)
			assert.Equal(t, f.field, policyITField(err), f.name)
		}
		assert.Empty(t, policyITAudits(ctx, t, e, platform), "被拒绝的更新不审计")

		got, err = client.UpdateSecurityPolicy(platformPadm, minLength(14))
		require.NoError(t, err)
		assert.Equal(t, int32(14), got.GetPasswordPolicy().GetMinLength())
		recs := policyITAudits(ctx, t, e, platform)
		require.Len(t, recs, 1)
		assert.Equal(t, []string{"password_policy.min_length"}, recs[0].GetChangedFields(), "只含修改的叶子")

		withIP := policyITWithIP(platformPadm, "192.0.2.10")
		got, err = client.UpdateSecurityPolicy(withIP, allowlist("192.0.2.0/24"))
		require.NoError(t, err, "新白名单包含当前来源")
		assert.Equal(t, []string{"192.0.2.0/24"}, got.GetLoginIpAllowlist())
		_, err = client.UpdateSecurityPolicy(withIP, allowlist("198.51.100.0/24"))
		assert.Equal(t, errorx.CodeInvalidArgument, userITCode(err))
		assert.Contains(t, grpcx.FromError(err).Metadata(), "field.security_policy.login_ip_allowlist", "自锁保护")
	})

	t.Run("etag 冲突", func(t *testing.T) {
		req := minLength(16)
		req.SecurityPolicy.Etag = `"999"`
		_, err := client.UpdateSecurityPolicy(secAdmin, req)
		assert.Equal(t, errorx.CodeAborted, userITCode(err))
		assert.Equal(t, errorx.ReasonConflict, userITReason(err))
	})

	t.Run("普通租户自锁保护", func(t *testing.T) {
		withIP := policyITWithIP(secAdmin, "203.0.113.5")
		_, err := client.UpdateSecurityPolicy(withIP, allowlist("192.0.2.0/24"))
		assert.Equal(t, errorx.CodeInvalidArgument, userITCode(err))
		assert.Contains(t, grpcx.FromError(err).Metadata(), "field.security_policy.login_ip_allowlist")
		got, err := client.UpdateSecurityPolicy(withIP, allowlist("192.0.2.0/24", "203.0.113.0/24"))
		require.NoError(t, err)
		assert.Equal(t, []string{"192.0.2.0/24", "203.0.113.0/24"}, got.GetLoginIpAllowlist())
	})

	t.Run("Get 后整体提交无变化", func(t *testing.T) {
		before := len(policyITOutbox(ctx, t, e, normal))
		cur, err := client.GetSecurityPolicy(secAdmin, get)
		require.NoError(t, err)
		got, err := client.UpdateSecurityPolicy(secAdmin, &iamv1.UpdateSecurityPolicyRequest{
			SecurityPolicy: cur, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"*"}},
		})
		require.NoError(t, err)
		assert.Equal(t, cur.GetEtag(), got.GetEtag(), "etag 不变")
		assert.True(t, proto.Equal(cur, got), "返回当前生效策略")
		assert.Len(t, policyITOutbox(ctx, t, e, normal), before, "无 outbox 增量")
		assert.NotEqual(t, `"1"`, cur.GetEtag(), "前面的用例已修改策略（往返的不是初始值）")
	})
}
