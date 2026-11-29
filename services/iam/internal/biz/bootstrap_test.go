package biz_test

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// bootstrapAllowlist 是测试用的平台租户登录白名单（未排序、含重复项，验证规范化）。
var bootstrapAllowlist = []netip.Prefix{
	netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("198.51.100.0/24"),
}

// bootstrapInput 返回合法的创建输入。
func bootstrapInput() biz.BootstrapInput {
	return biz.BootstrapInput{
		AdminUsername: " Root ", AdminDisplayName: "平台超级管理员", AdminPassword: tenantStrongPassword,
		LoginAllowlist: bootstrapAllowlist,
	}
}

// bootstrapPrepare 返回记录调用次数的 prepare。
func bootstrapPrepare(in biz.BootstrapInput, err error) (func() (biz.BootstrapInput, error), *int) {
	calls := 0
	return func() (biz.BootstrapInput, error) {
		calls++
		return in, err
	}, &calls
}

// 平台租户已存在：不调用 prepare、不开事务、不写任何数据（未登记的仓储调用使 mock 报错）。
func TestBootstrapAlreadyExists(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t)
	e.reader.EXPECT().GetTenant(gomock.Any(), biz.PlatformTenantID).Return(tenantPlatformRow(), nil)
	prepare, calls := bootstrapPrepare(bootstrapInput(), nil)
	res, err := e.uc.Bootstrap(t.Context(), prepare)
	require.NoError(t, err)
	assert.Equal(t, &biz.BootstrapResult{TenantID: biz.PlatformTenantID}, res)
	assert.Zero(t, *calls, "已存在时不调用 prepare")
	assert.Empty(t, e.tx.tenants)
	assert.Empty(t, e.rec.steps)
}

// 读取平台租户出错、prepare 出错：错误原样返回，不写任何数据。
func TestBootstrapLookupAndPrepareErrors(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t)
	e.reader.EXPECT().GetTenant(gomock.Any(), biz.PlatformTenantID).Return(nil, errTenantBoom)
	prepare, calls := bootstrapPrepare(bootstrapInput(), nil)
	_, err := e.uc.Bootstrap(t.Context(), prepare)
	require.ErrorIs(t, err, errTenantBoom)
	assert.Zero(t, *calls, "读取失败时不调用 prepare")

	errPrepare := errors.New("创建平台租户需要 --admin-password-file")
	e.reader.EXPECT().GetTenant(gomock.Any(), biz.PlatformTenantID).Return(nil, biz.ErrTenantNotFound)
	prepare, calls = bootstrapPrepare(biz.BootstrapInput{}, errPrepare)
	_, err = e.uc.Bootstrap(t.Context(), prepare)
	require.ErrorIs(t, err, errPrepare)
	assert.Equal(t, 1, *calls)
	assert.Empty(t, e.tx.tenants)
}

// 创建前的校验：任一失败都不开事务、不写任何数据。
func TestBootstrapValidation(t *testing.T) {
	t.Parallel()
	errGuard := errors.New("admin_password: 疑似开发或测试环境的口令")
	required := biz.DefaultPolicyBounds()
	required.Platform.RequireLoginAllowlist = true
	cases := []struct {
		name   string
		bounds biz.PolicyBounds
		mutate func(in *biz.BootstrapInput)
		reason string
		meta   map[string]string
		// cause 非 nil 时断言 errors.Unwrap 得到它。
		cause error
	}{
		{
			name: "登录名必填", bounds: biz.DefaultPolicyBounds(),
			mutate: func(in *biz.BootstrapInput) { in.AdminUsername = " " },
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.admin.username": "必填"},
		},
		{
			name: "生产口令守卫未通过", bounds: biz.DefaultPolicyBounds(),
			mutate: func(in *biz.BootstrapInput) { in.PasswordGuard = func(string) error { return errGuard } },
			reason: "PASSWORD_POLICY_VIOLATED", meta: map[string]string{"rule": biz.PasswordRuleDeploymentSecret},
			cause: errGuard,
		},
		{
			name: "要求白名单时白名单为空", bounds: required,
			mutate: func(in *biz.BootstrapInput) { in.LoginAllowlist = nil },
			reason: "SECURITY_POLICY_INVALID", meta: map[string]string{"field": "login_ip_allowlist"},
		},
		{
			name: "白名单含 0.0.0.0/0", bounds: biz.DefaultPolicyBounds(),
			mutate: func(in *biz.BootstrapInput) {
				in.LoginAllowlist = []netip.Prefix{netip.MustParsePrefix("0.0.0.0/0")}
			},
			reason: "SECURITY_POLICY_INVALID", meta: map[string]string{"field": "login_ip_allowlist"},
		},
		{
			name: "白名单含 ::/0", bounds: required,
			mutate: func(in *biz.BootstrapInput) {
				in.LoginAllowlist = append(in.LoginAllowlist, netip.MustParsePrefix("::/0"))
			},
			reason: "SECURITY_POLICY_INVALID", meta: map[string]string{"field": "login_ip_allowlist"},
		},
		{
			name: "口令不满足平台口令策略", bounds: biz.DefaultPolicyBounds(),
			mutate: func(in *biz.BootstrapInput) { in.AdminPassword = "Password123!" },
			reason: "PASSWORD_POLICY_VIOLATED", meta: map[string]string{"rule": biz.PasswordRuleWeak},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newTenantEnvBounds(t, c.bounds)
			e.reader.EXPECT().GetTenant(gomock.Any(), biz.PlatformTenantID).Return(nil, biz.ErrTenantNotFound)
			in := bootstrapInput()
			c.mutate(&in)
			prepare, _ := bootstrapPrepare(in, nil)
			_, err := e.uc.Bootstrap(t.Context(), prepare)
			require.Error(t, err)
			assert.Equal(t, c.reason, errorx.ReasonOf(err))
			assert.Equal(t, c.meta, errorx.From(err).Metadata())
			if c.cause != nil {
				assert.Equal(t, c.cause, errors.Unwrap(err))
			}
			assert.Empty(t, e.tx.tenants, "不写任何数据")
			assert.Empty(t, e.sealer.calls)
		})
	}
}

func TestBootstrapCreates(t *testing.T) {
	t.Parallel()
	bounds := biz.DefaultPolicyBounds()
	bounds.Platform.RequireLoginAllowlist = true
	e := newTenantEnvBounds(t, bounds)
	adminID := tenantSeqID(0x41)
	e.reader.EXPECT().GetTenant(gomock.Any(), biz.PlatformTenantID).Return(nil, biz.ErrTenantNotFound)
	e.expectProvision(biz.PlatformTenantID, true, "", biz.TemplatePlatformSuperAdmin)
	guarded := ""
	in := bootstrapInput()
	in.PasswordGuard = func(pw string) error { guarded = pw; return nil }
	prepare, calls := bootstrapPrepare(in, nil)

	res, err := e.uc.Bootstrap(t.Context(), prepare)
	require.NoError(t, err)
	assert.Equal(t, &biz.BootstrapResult{
		Created: true, TenantID: biz.PlatformTenantID, AdminID: adminID, AdminUsername: "root",
	}, res)
	assert.Equal(t, 1, *calls)
	assert.Equal(t, tenantStrongPassword, guarded, "守卫检查管理员口令")
	assert.Equal(t, []uuid.UUID{biz.PlatformTenantID}, e.tx.tenants, "单个事务，租户为平台租户")

	assert.Equal(t, &biz.Tenant{
		ID: biz.PlatformTenantID, Code: biz.PlatformTenantCode, DisplayName: "平台租户", State: biz.TenantActive,
		PlanCode: "platform", StorageTier: biz.StorageTierD30, IsPlatform: true, Revision: 1, CreatedAt: tenantNow,
		UpdatedAt: tenantNow,
	}, e.inserted, "内部套餐 platform，档位取套餐默认")

	want := bounds.Effective(&bounds.Defaults, true)
	want.LoginIPAllowlist = []netip.Prefix{
		netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("198.51.100.0/24"),
	}
	assert.Equal(t, want, e.policy, "平台钳制后的默认策略加白名单（去重排序）")
	assert.Equal(t, biz.CaptchaAlways, e.policy.Captcha.Mode)
	assert.Equal(t, 30*time.Minute, e.policy.Session.IdleTimeout)
	assert.NotZero(t, e.policy.Password.MaxAge, "存完整取值")

	require.Len(t, e.created, 1)
	admin := e.created[0]
	assert.Equal(t, adminID, admin.ID)
	assert.Equal(t, biz.PlatformTenantID, admin.TenantID)
	assert.Equal(t, "root", admin.Username)
	assert.Equal(t, "平台超级管理员", admin.DisplayName)
	assert.Equal(t, "h:"+tenantStrongPassword, admin.PasswordHash)
	assert.True(t, admin.PasswordChangeRequired, "首次登录必须改密")
	assert.Equal(t, "system:"+biz.ActorBootstrap, admin.CreatedBy, "created_by 来自 SystemContext")
	assert.Equal(t, "system:"+biz.ActorBootstrap, admin.UpdatedBy)
	assert.True(t, admin.PII.Empty())
	assert.Empty(t, e.sealer.calls, "没有邮箱，不调用 KMS")
	assert.Equal(t, map[uuid.UUID][]uuid.UUID{adminID: {tenantRoleID(biz.TemplatePlatformSuperAdmin)}}, e.bindings,
		"绑定 platform_super_admin")

	require.Equal(t, []string{"tenant.created", "user.created"}, e.eventNames())
	assert.Equal(t, biz.PlatformTenantID, e.rec.events[0].TenantID)
	assert.Equal(t, int64(1), e.rec.events[0].AggregateVersion)
	assert.Empty(t, e.rec.events[0].Payload.(biz.TenantCreated).Features, "内部套餐不开放功能")
	require.Equal(t, []string{"tenant.created", "user.created"}, e.auditActions())
	for _, a := range e.rec.audits {
		assert.Equal(t, biz.PlatformTenantID, a.TenantID)
		assert.Nil(t, a.Actor, "操作者取 context 主体 system:iam-bootstrap")
	}
	assert.Equal(t, &biz.UserView{
		User: admin, RoleIDs: []uuid.UUID{tenantRoleID(biz.TemplatePlatformSuperAdmin)}, PlatformAdmin: true,
	}, e.rec.audits[1].New)
}

// 并发创建：后到者在唯一约束上冲突后复查平台租户——存在视为已存在；仍不存在返回原冲突；复查出错同时返回两者。
func TestBootstrapConflictRecheck(t *testing.T) {
	t.Parallel()
	dup := biz.ErrTenantCodeDuplicated.WithMetadata("code", biz.PlatformTenantCode)
	cases := []struct {
		name    string
		recheck func() (*biz.Tenant, error)
		check   func(t *testing.T, res *biz.BootstrapResult, err error)
	}{
		{
			"复查存在", func() (*biz.Tenant, error) { return tenantPlatformRow(), nil },
			func(t *testing.T, res *biz.BootstrapResult, err error) {
				require.NoError(t, err)
				assert.Equal(t, &biz.BootstrapResult{TenantID: biz.PlatformTenantID}, res)
			},
		},
		{
			"复查仍不存在", func() (*biz.Tenant, error) { return nil, biz.ErrTenantNotFound },
			func(t *testing.T, _ *biz.BootstrapResult, err error) {
				assert.Same(t, dup, err, "返回原冲突错误")
			},
		},
		{
			"复查出错", func() (*biz.Tenant, error) { return nil, errTenantBoom },
			func(t *testing.T, _ *biz.BootstrapResult, err error) {
				require.ErrorIs(t, err, biz.ErrTenantCodeDuplicated)
				require.ErrorIs(t, err, errTenantBoom)
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newTenantEnv(t)
			e.reader.EXPECT().GetTenant(gomock.Any(), biz.PlatformTenantID).Return(nil, biz.ErrTenantNotFound)
			e.repo.EXPECT().InsertTenant(gomock.Any(), gomock.Any()).Return(dup)
			e.reader.EXPECT().GetTenant(gomock.Any(), biz.PlatformTenantID).DoAndReturn(
				func(context.Context, uuid.UUID) (*biz.Tenant, error) { return c.recheck() })
			prepare, _ := bootstrapPrepare(bootstrapInput(), nil)
			res, err := e.uc.Bootstrap(t.Context(), prepare)
			c.check(t, res, err)
			assert.Empty(t, e.rec.events)
			assert.Empty(t, e.rec.audits)
		})
	}

	// 其他事务内错误原样返回，不复查。
	e := newTenantEnv(t)
	e.reader.EXPECT().GetTenant(gomock.Any(), biz.PlatformTenantID).Return(nil, biz.ErrTenantNotFound)
	e.expectProvision(biz.PlatformTenantID, true, "InsertTenantSetting", biz.TemplatePlatformSuperAdmin)
	prepare, _ := bootstrapPrepare(bootstrapInput(), nil)
	_, err := e.uc.Bootstrap(t.Context(), prepare)
	require.ErrorIs(t, err, errTenantBoom)
}

// SystemContext 设置 SERVICE 主体 system:<name>。
func TestSystemContext(t *testing.T) {
	t.Parallel()
	p, ok := principal.From(biz.SystemContext(t.Context(), biz.ActorCLI))
	require.True(t, ok)
	assert.Equal(t, &principal.Principal{Type: principal.TypeService, ID: "iam-cli", Name: "iam-cli"}, p)
	assert.Equal(t, "system:iam-cli", biz.CreatedBy(biz.SystemContext(t.Context(), biz.ActorCLI)))
}
