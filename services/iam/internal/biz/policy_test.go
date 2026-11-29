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
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

// 安全策略用例测试（标识符带 policy 前缀）。

var (
	policyNow     = time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)
	errPolicyBoom = errors.New("boom")
	policyUserID  = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000f1")
)

// policyEnv 是安全策略用例的测试环境：版本、读取与写入仓储为 mock，审计为记录型替身（与仓储调用共用步骤记录）。
type policyEnv struct {
	versions *mock.MockVersionRepo
	reader   *mock.MockPolicyReader
	repo     *mock.MockSecurityPolicyRepo
	rec      *tenantSteps
	tx       *fakeTx
	bounds   biz.PolicyBounds
	uc       *biz.PolicyUsecase

	// written 为 UpdateSecurityPolicy 收到的策略。
	written *biz.SecurityPolicy
}

func newPolicyEnv(t *testing.T, mutate func(b *biz.PolicyBounds)) *policyEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &policyEnv{
		versions: mock.NewMockVersionRepo(ctrl), reader: mock.NewMockPolicyReader(ctrl),
		repo: mock.NewMockSecurityPolicyRepo(ctrl), rec: &tenantSteps{}, tx: &fakeTx{}, bounds: biz.DefaultPolicyBounds(),
	}
	if mutate != nil {
		mutate(&e.bounds)
	}
	e.uc = biz.NewPolicyUsecase(biz.PolicyDeps{
		Tx: e.tx, Versions: biz.NewVersions(e.versions, nil, nil, nil, nil), Reader: e.reader, Repo: e.repo,
		Bounds: e.bounds, Auditor: e.rec,
	})
	return e
}

// expectRead 登记锁 tenant_setting 与读取已存储策略（返回 stored 的副本）。
func (e *policyEnv) expectRead(tenant uuid.UUID, stored *biz.SecurityPolicy) {
	e.versions.EXPECT().LockTenantSetting(gomock.Any(), tenant).
		DoAndReturn(func(context.Context, uuid.UUID) (*biz.TenantSetting, error) {
			e.rec.add("LockTenant")
			return &biz.TenantSetting{TenantID: tenant}, nil
		})
	e.reader.EXPECT().GetSecurityPolicy(gomock.Any(), tenant).
		DoAndReturn(func(context.Context, uuid.UUID) (*biz.SecurityPolicy, error) {
			e.rec.add("GetSecurityPolicy")
			c := *stored
			return &c, nil
		})
}

// expectWrite 登记写入：revision 为 stored + 1，updated_at 为 policyNow；err 非空时返回该错误。
func (e *policyEnv) expectWrite(tenant uuid.UUID, stored *biz.SecurityPolicy, err error) {
	e.repo.EXPECT().UpdateSecurityPolicy(gomock.Any(), tenant, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ uuid.UUID, p *biz.SecurityPolicy) (int64, time.Time, error) {
			e.rec.add("UpdateSecurityPolicy")
			c := *p
			e.written = &c
			if err != nil {
				return 0, time.Time{}, err
			}
			return stored.Revision + 1, policyNow, nil
		})
}

// policyCtx 返回租户 tenant 内用户的 context；mutate 可补充代租户等字段。
func policyCtx(t *testing.T, tenant uuid.UUID, mutate func(p *principal.Principal)) context.Context {
	p := &principal.Principal{Type: principal.TypeUser, ID: policyUserID.String(), TenantID: tenant.String()}
	if mutate != nil {
		mutate(p)
	}
	return principal.WithPrincipal(t.Context(), p)
}

// policyOnBehalf 把主体改为平台超级管理员代租户。
func policyOnBehalf(p *principal.Principal) {
	p.HomeTenantID, p.PlatformAdmin = biz.PlatformTenantID.String(), true
}

// policyPrefixes 解析白名单。
func policyPrefixes(items ...string) []netip.Prefix {
	out := make([]netip.Prefix, len(items))
	for i, s := range items {
		out[i] = netip.MustParsePrefix(s)
	}
	return out
}

// policyStored 返回已存储的完整默认策略（revision 4）。
func policyStored(b biz.PolicyBounds) *biz.SecurityPolicy {
	p := b.Defaults
	p.Revision, p.UpdatedAt = 4, policyNow.Add(-time.Hour)
	return &p
}

// policyPlatformStored 返回按 bootstrap 写法存储的平台租户策略：平台钳制后的默认值加两段白名单（revision 4）。
func policyPlatformStored(b biz.PolicyBounds) *biz.SecurityPolicy {
	p := b.Effective(&b.Defaults, true)
	p.LoginIPAllowlist = policyPrefixes("192.0.2.0/24", "198.51.100.0/24")
	p.Revision, p.UpdatedAt = 4, policyNow.Add(-time.Hour)
	return &p
}

// policyValues 返回以 base 为起点、经 mutate 修改的请求取值。
func policyValues(base biz.SecurityPolicy, mutate func(p *biz.SecurityPolicy)) biz.SecurityPolicy {
	mutate(&base)
	return base
}

func TestPolicyGet(t *testing.T) {
	t.Parallel()
	custom := &biz.SecurityPolicy{
		Password: biz.PasswordPolicy{MinLength: 16}, Lockout: biz.LockoutPolicy{MaxFailures: 10},
		Session:  biz.SessionPolicy{IdleTimeout: 4 * time.Hour},
		Revision: 7, UpdatedAt: policyNow,
	}
	tests := []struct {
		name   string
		tenant uuid.UUID
		bounds func(b *biz.PolicyBounds)
		check  func(t *testing.T, p *biz.SecurityPolicy)
	}{
		{"普通租户补全默认值", tenantA, nil, func(t *testing.T, p *biz.SecurityPolicy) {
			assert.Equal(t, 16, p.Password.MinLength)
			assert.Equal(t, 3, p.Password.MinCharacterClasses)
			assert.Equal(t, 10, p.Lockout.MaxFailures)
			assert.Equal(t, 4*time.Hour, p.Session.IdleTimeout)
			assert.Equal(t, biz.CaptchaAfterFailures, p.Captcha.Mode)
		}},
		{"平台租户按平台边界钳制", biz.PlatformTenantID, nil, func(t *testing.T, p *biz.SecurityPolicy) {
			assert.Equal(t, 5, p.Lockout.MaxFailures)
			assert.Equal(t, biz.CaptchaAlways, p.Captcha.Mode)
			assert.Equal(t, 30*time.Minute, p.Session.IdleTimeout)
		}},
		{
			"禁止覆盖登录策略时锁定与验证码取默认值", tenantA,
			func(b *biz.PolicyBounds) { b.AllowTenantLoginPolicyOverride = false },
			func(t *testing.T, p *biz.SecurityPolicy) {
				assert.Equal(t, biz.DefaultSecurityPolicy().Lockout, p.Lockout)
				assert.Equal(t, biz.DefaultSecurityPolicy().Captcha, p.Captcha)
				assert.Equal(t, 16, p.Password.MinLength)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newPolicyEnv(t, tt.bounds)
			e.reader.EXPECT().GetSecurityPolicy(gomock.Any(), tt.tenant).Return(custom, nil)
			got, err := e.uc.Get(policyCtx(t, tt.tenant, nil))
			require.NoError(t, err)
			assert.Equal(t, int64(7), got.Revision)
			assert.Equal(t, policyNow, got.UpdatedAt)
			assert.Equal(t, 1, e.tx.snapshots, "在只读快照中读取")
			tt.check(t, got)
		})
	}

	e := newPolicyEnv(t, nil)
	_, err := e.uc.Get(t.Context())
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	_, err = e.uc.Get(principal.WithPrincipal(t.Context(), &principal.Principal{Type: principal.TypeUser, ID: "u"}))
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	e.reader.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, biz.ErrTenantNotFound)
	_, err = e.uc.Get(policyCtx(t, tenantA, nil))
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
}

// policyCase 是 Update 的一个用例。
type policyCase struct {
	name   string
	tenant uuid.UUID
	who    func(p *principal.Principal)
	bounds func(b *biz.PolicyBounds)
	stored func(b biz.PolicyBounds) *biz.SecurityPolicy
	// in 由生效策略 base 构造请求。
	in func(base biz.SecurityPolicy) biz.SecurityPolicyUpdate
	// field 非空时期望 SECURITY_POLICY_INVALID 且 metadata field 等于它。
	field string
	// invalid 非空时期望 INVALID_ARGUMENT 且 metadata 含键 invalid。
	invalid string
	// changed 为期望写入并审计的叶子；为 nil 表示幂等无写入。
	changed []string
	check   func(t *testing.T, e *policyEnv, out *biz.SecurityPolicy)
}

func (c policyCase) run(t *testing.T) {
	t.Parallel()
	e := newPolicyEnv(t, c.bounds)
	tenant := c.tenant
	if tenant == uuid.Nil {
		tenant = tenantA
	}
	storedFn := c.stored
	if storedFn == nil {
		storedFn = policyStored
	}
	stored := storedFn(e.bounds)
	base := e.bounds.Effective(stored, tenant == biz.PlatformTenantID)
	e.expectRead(tenant, stored)
	failed := c.field != "" || c.invalid != ""
	if !failed && c.changed != nil {
		e.expectWrite(tenant, stored, nil)
	}
	out, err := e.uc.Update(policyCtx(t, tenant, c.who), c.in(base))
	switch {
	case c.field != "":
		require.ErrorIs(t, err, biz.ErrSecurityPolicyInvalid)
		assert.Equal(t, c.field, errorx.From(err).Metadata()["field"])
	case c.invalid != "":
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "%v", err)
		assert.Contains(t, errorx.From(err).Metadata(), c.invalid)
	default:
		require.NoError(t, err)
	}
	assert.Equal(t, []uuid.UUID{tenant}, e.tx.tenants, "在调用方租户的事务中执行")
	if failed || c.changed == nil {
		assert.Nil(t, e.written, "不写入")
		assert.Empty(t, e.rec.audits, "不审计")
		if !failed {
			assert.Equal(t, base, *out, "幂等返回生效策略")
			assert.Equal(t, stored.Revision, out.Revision, "etag 不变")
		}
		return
	}
	assert.Equal(t, []string{"LockTenant", "GetSecurityPolicy", "UpdateSecurityPolicy", "Record"}, e.rec.steps)
	require.Len(t, e.rec.audits, 1)
	a := e.rec.audits[0]
	assert.Equal(t, tenant, a.TenantID)
	assert.Equal(t, "security_policy", a.Entity)
	assert.Equal(t, "updated", a.Action)
	assert.Equal(t, biz.SecurityPolicyResourceType, a.ResourceType)
	assert.Equal(t, "securityPolicy", a.ResourceName)
	assert.Equal(t, c.changed, a.ChangedFields)
	assert.Nil(t, a.Actor, "操作者取 context 主体")
	assert.Equal(t, &base, a.Old, "前值为更新前的生效策略")
	newVal, ok := a.New.(*biz.SecurityPolicy)
	require.True(t, ok)
	written := *e.written
	written.Revision, written.UpdatedAt = stored.Revision+1, policyNow
	assert.Equal(t, written, *newVal, "后值为写入的策略（新的 revision 与更新时间）")
	assert.Equal(t, c.changed, biz.ChangedPolicyFields(base, *e.written))
	assert.Equal(t, stored.Revision+1, out.Revision)
	assert.Equal(t, policyNow, out.UpdatedAt)
	if c.check != nil {
		c.check(t, e, out)
	}
}

// policyLeaf 返回只修改 field 一个叶子的请求。
func policyLeaf(field string, mutate func(p *biz.SecurityPolicy)) func(base biz.SecurityPolicy) biz.SecurityPolicyUpdate {
	return func(base biz.SecurityPolicy) biz.SecurityPolicyUpdate {
		return biz.SecurityPolicyUpdate{Values: policyValues(base, mutate), Fields: []string{field}}
	}
}

func TestPolicyUpdateTenant(t *testing.T) {
	t.Parallel()
	tests := []policyCase{
		{
			name:    "单个叶子",
			in:      policyLeaf(biz.PolicyFieldMinLength, func(p *biz.SecurityPolicy) { p.Password.MinLength = 14 }),
			changed: []string{biz.PolicyFieldMinLength},
			check: func(t *testing.T, e *policyEnv, out *biz.SecurityPolicy) {
				assert.Equal(t, 14, e.written.Password.MinLength)
				assert.Equal(t, 14, out.Password.MinLength)
				assert.Equal(t, 90*24*time.Hour, e.written.Password.MaxAge, "未修改的叶子保留")
			},
		},
		{
			name: "只修改请求的叶子（其余取值不生效）",
			in: func(base biz.SecurityPolicy) biz.SecurityPolicyUpdate {
				return biz.SecurityPolicyUpdate{Values: policyValues(base, func(p *biz.SecurityPolicy) {
					p.Password.MinLength, p.Lockout.MaxFailures = 14, 9
				}), Fields: []string{biz.PolicyFieldMinLength}}
			},
			changed: []string{biz.PolicyFieldMinLength},
			check: func(t *testing.T, e *policyEnv, _ *biz.SecurityPolicy) {
				assert.Equal(t, 5, e.written.Lockout.MaxFailures)
			},
		},
		{
			name: "顶层整体替换：未提供的子字段按零值写入被拒",
			in: func(biz.SecurityPolicy) biz.SecurityPolicyUpdate {
				return biz.SecurityPolicyUpdate{
					Values: biz.SecurityPolicy{Lockout: biz.LockoutPolicy{MaxFailures: 6}},
					Fields: biz.PolicyLeaves("lockout_policy"),
				}
			},
			field: biz.PolicyFieldFailureWindow,
		},
		{
			name: "顶层整体替换",
			in: func(biz.SecurityPolicy) biz.SecurityPolicyUpdate {
				return biz.SecurityPolicyUpdate{
					Values: biz.SecurityPolicy{Lockout: biz.LockoutPolicy{
						MaxFailures: 6, FailureWindow: 10 * time.Minute, LockDuration: 20 * time.Minute,
					}},
					Fields: biz.PolicyLeaves("lockout_policy"),
				}
			},
			changed: []string{biz.PolicyFieldFailureWindow, biz.PolicyFieldLockDuration, biz.PolicyFieldMaxFailures},
		},
		{
			name: "全量替换",
			in: func(base biz.SecurityPolicy) biz.SecurityPolicyUpdate {
				return biz.SecurityPolicyUpdate{Values: policyValues(base, func(p *biz.SecurityPolicy) {
					p.Password.MinLength = 16
					p.LoginIPAllowlist = policyPrefixes("198.51.100.0/24", "10.0.0.0/8", "10.0.0.0/8")
				}), Fields: biz.PolicyLeafFields}
			},
			changed: []string{biz.PolicyFieldLoginIPAllowlist, biz.PolicyFieldMinLength},
			check: func(t *testing.T, e *policyEnv, _ *biz.SecurityPolicy) {
				assert.Equal(t, policyPrefixes("10.0.0.0/8", "198.51.100.0/24"), e.written.LoginIPAllowlist,
					"白名单去重排序")
			},
		},
		{
			name: "无变化不写不审计",
			in:   policyLeaf(biz.PolicyFieldMinLength, func(p *biz.SecurityPolicy) { p.Password.MinLength = 12 }),
		},
		{
			name: "没有要修改的字段",
			in:   func(biz.SecurityPolicy) biz.SecurityPolicyUpdate { return biz.SecurityPolicyUpdate{} },
		},
		{
			name: "显式清零可选字段",
			in: func(base biz.SecurityPolicy) biz.SecurityPolicyUpdate {
				return biz.SecurityPolicyUpdate{Values: policyValues(base, func(p *biz.SecurityPolicy) {
					p.Password.MaxAge, p.Password.HistoryCount, p.Password.ForbidUsername = 0, 0, false
				}), Fields: []string{biz.PolicyFieldMaxAge, biz.PolicyFieldHistoryCount, biz.PolicyFieldForbidUsername}}
			},
			changed: []string{biz.PolicyFieldForbidUsername, biz.PolicyFieldHistoryCount, biz.PolicyFieldMaxAge},
			check: func(t *testing.T, e *policyEnv, _ *biz.SecurityPolicy) {
				assert.Zero(t, e.written.Password.MaxAge)
				assert.Zero(t, e.written.Password.HistoryCount)
				assert.False(t, e.written.Password.ForbidUsername)
			},
		},
		{
			name:   "下界收紧后低于下限的口令长度被拒",
			bounds: func(b *biz.PolicyBounds) { b.MinPasswordLength = 10 },
			in:     policyLeaf(biz.PolicyFieldMinLength, func(p *biz.SecurityPolicy) { p.Password.MinLength = 9 }),
			field:  biz.PolicyFieldMinLength,
		},
		{
			name:   "已存储的越界口令长度须在下一次更新中修正",
			bounds: func(b *biz.PolicyBounds) { b.MinPasswordLength = 10 },
			stored: func(b biz.PolicyBounds) *biz.SecurityPolicy {
				p := policyStored(b)
				p.Password.MinLength = 8
				return p
			},
			in:    policyLeaf(biz.PolicyFieldHistoryCount, func(p *biz.SecurityPolicy) { p.Password.HistoryCount = 3 }),
			field: biz.PolicyFieldMinLength,
		},
		{
			name:  "验证码阈值不小于锁定阈值",
			in:    policyLeaf(biz.PolicyFieldCaptchaThreshold, func(p *biz.SecurityPolicy) { p.Captcha.FailureThreshold = 5 }),
			field: biz.PolicyFieldCaptchaThreshold,
		},
		{
			name:   "禁止覆盖登录策略：非默认值被拒",
			bounds: func(b *biz.PolicyBounds) { b.AllowTenantLoginPolicyOverride = false },
			in:     policyLeaf(biz.PolicyFieldMaxFailures, func(p *biz.SecurityPolicy) { p.Lockout.MaxFailures = 6 }),
			field:  biz.PolicyFieldMaxFailures,
		},
		{
			name:   "禁止覆盖登录策略：验证码非默认值被拒",
			bounds: func(b *biz.PolicyBounds) { b.AllowTenantLoginPolicyOverride = false },
			in:     policyLeaf(biz.PolicyFieldCaptchaMode, func(p *biz.SecurityPolicy) { p.Captcha.Mode = biz.CaptchaNever }),
			field:  biz.PolicyFieldCaptchaMode,
		},
		{
			name:   "禁止覆盖登录策略：Get 结果原样提交",
			bounds: func(b *biz.PolicyBounds) { b.AllowTenantLoginPolicyOverride = false },
			stored: func(b biz.PolicyBounds) *biz.SecurityPolicy {
				p := policyStored(b)
				p.Lockout.MaxFailures, p.Captcha.Mode = 10, biz.CaptchaNever
				return p
			},
			in: func(base biz.SecurityPolicy) biz.SecurityPolicyUpdate {
				return biz.SecurityPolicyUpdate{Values: base, Fields: biz.PolicyLeafFields}
			},
		},
		{
			name:   "禁止覆盖登录策略：更新时锁定与验证码写入默认值",
			bounds: func(b *biz.PolicyBounds) { b.AllowTenantLoginPolicyOverride = false },
			stored: func(b biz.PolicyBounds) *biz.SecurityPolicy {
				p := policyStored(b)
				p.Lockout.MaxFailures, p.Captcha.Mode = 10, biz.CaptchaNever
				return p
			},
			in: func(base biz.SecurityPolicy) biz.SecurityPolicyUpdate {
				return biz.SecurityPolicyUpdate{Values: policyValues(base, func(p *biz.SecurityPolicy) {
					p.Password.MinLength = 15
				}), Fields: biz.PolicyLeafFields}
			},
			changed: []string{biz.PolicyFieldMinLength},
			check: func(t *testing.T, e *policyEnv, _ *biz.SecurityPolicy) {
				assert.Equal(t, e.bounds.Defaults.Lockout, e.written.Lockout)
				assert.Equal(t, e.bounds.Defaults.Captcha, e.written.Captcha)
			},
		},
		{
			name:    "etag 匹配",
			in:      policyETag(4),
			changed: []string{biz.PolicyFieldMinLength},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
	t.Run("etag 冲突", func(t *testing.T) {
		t.Parallel()
		e := newPolicyEnv(t, nil)
		stored := policyStored(e.bounds)
		e.expectRead(tenantA, stored)
		_, err := e.uc.Update(policyCtx(t, tenantA, nil), policyETag(3)(e.bounds.Effective(stored, false)))
		require.ErrorIs(t, err, biz.ErrConflict)
		assert.Nil(t, e.written)
		assert.Empty(t, e.rec.audits)
	})
	t.Run("无变化 + etag 冲突", func(t *testing.T) {
		t.Parallel()
		e := newPolicyEnv(t, nil)
		stored := policyStored(e.bounds)
		e.expectRead(tenantA, stored)
		// 原样提交生效值（无实际变化）但 etag 过期：幂等判断之前先校验 etag（D5）。
		in := policyLeaf(biz.PolicyFieldMinLength, func(*biz.SecurityPolicy) {})(e.bounds.Effective(stored, false))
		in.ExpectedRevision = stored.Revision - 1
		_, err := e.uc.Update(policyCtx(t, tenantA, nil), in)
		require.ErrorIs(t, err, biz.ErrConflict)
		assert.Nil(t, e.written)
		assert.Empty(t, e.rec.audits)
	})
}

// policyETag 返回带期望 revision 的单叶子请求（口令长度改为 14）。
func policyETag(rev int64) func(base biz.SecurityPolicy) biz.SecurityPolicyUpdate {
	return func(base biz.SecurityPolicy) biz.SecurityPolicyUpdate {
		in := policyLeaf(biz.PolicyFieldMinLength, func(p *biz.SecurityPolicy) { p.Password.MinLength = 14 })(base)
		in.ExpectedRevision = rev
		return in
	}
}

func TestPolicyUpdatePlatform(t *testing.T) {
	t.Parallel()
	requireAllowlist := func(b *biz.PolicyBounds) { b.Platform.RequireLoginAllowlist = true }
	allow := func(items ...string) func(base biz.SecurityPolicy) biz.SecurityPolicyUpdate {
		return policyLeaf(biz.PolicyFieldLoginIPAllowlist, func(p *biz.SecurityPolicy) {
			p.LoginIPAllowlist = policyPrefixes(items...)
		})
	}
	tests := []policyCase{
		{
			name: "失败次数超过平台上限", bounds: requireAllowlist, stored: policyPlatformStored,
			in:    policyLeaf(biz.PolicyFieldMaxFailures, func(p *biz.SecurityPolicy) { p.Lockout.MaxFailures = 6 }),
			field: biz.PolicyFieldMaxFailures,
		},
		{
			name: "验证码必须为 ALWAYS", bounds: requireAllowlist, stored: policyPlatformStored,
			in:    policyLeaf(biz.PolicyFieldCaptchaMode, func(p *biz.SecurityPolicy) { p.Captcha.Mode = biz.CaptchaNever }),
			field: biz.PolicyFieldCaptchaMode,
		},
		{
			name: "空闲超时超过平台上限", bounds: requireAllowlist, stored: policyPlatformStored,
			in: policyLeaf(biz.PolicyFieldIdleTimeout, func(p *biz.SecurityPolicy) {
				p.Session.IdleTimeout = 31 * time.Minute
			}),
			field: biz.PolicyFieldIdleTimeout,
		},
		{
			name: "要求白名单时不能清空", bounds: requireAllowlist, stored: policyPlatformStored, in: allow(),
			field: biz.PolicyFieldLoginIPAllowlist,
		},
		{
			name: "白名单不得含 0.0.0.0/0", bounds: requireAllowlist, stored: policyPlatformStored,
			in: allow("192.0.2.0/24", "0.0.0.0/0"), field: biz.PolicyFieldLoginIPAllowlist,
		},
		{
			name: "白名单不得含 ::/0", stored: policyPlatformStored, in: allow("::/0"),
			field: biz.PolicyFieldLoginIPAllowlist,
		},
		{
			name: "以生效值为基准：已存储值越过收紧后的边界时只改口令长度成功",
			bounds: func(b *biz.PolicyBounds) {
				b.Platform.RequireLoginAllowlist = true
				b.Platform.MaxIdleTimeout = 15 * time.Minute
			},
			stored: func(b biz.PolicyBounds) *biz.SecurityPolicy {
				p := policyPlatformStored(b)
				p.Session.IdleTimeout = 30 * time.Minute
				return p
			},
			in:      policyLeaf(biz.PolicyFieldMinLength, func(p *biz.SecurityPolicy) { p.Password.MinLength = 14 }),
			changed: []string{biz.PolicyFieldMinLength},
			check: func(t *testing.T, e *policyEnv, out *biz.SecurityPolicy) {
				assert.Equal(t, 15*time.Minute, e.written.Session.IdleTimeout, "写入钳制后的生效值")
				assert.Equal(t, 15*time.Minute, out.Session.IdleTimeout)
			},
		},
		{
			name:    "存储为空对象时只改口令长度成功",
			stored:  func(biz.PolicyBounds) *biz.SecurityPolicy { return &biz.SecurityPolicy{Revision: 4} },
			in:      policyLeaf(biz.PolicyFieldMinLength, func(p *biz.SecurityPolicy) { p.Password.MinLength = 14 }),
			changed: []string{biz.PolicyFieldMinLength},
			check: func(t *testing.T, e *policyEnv, _ *biz.SecurityPolicy) {
				assert.Equal(t, biz.CaptchaAlways, e.written.Captcha.Mode)
				assert.Equal(t, 30*time.Minute, e.written.Lockout.LockDuration)
			},
		},
		{
			name: "修改白名单", bounds: requireAllowlist, stored: policyPlatformStored, in: allow("192.0.2.0/24"),
			changed: []string{biz.PolicyFieldLoginIPAllowlist},
		},
	}
	for i := range tests {
		tests[i].tenant = biz.PlatformTenantID
		t.Run(tests[i].name, tests[i].run)
	}
}

func TestPolicyUpdateSelfLock(t *testing.T) {
	t.Parallel()
	withIP := func(ip string, items ...string) func(base biz.SecurityPolicy) biz.SecurityPolicyUpdate {
		return func(base biz.SecurityPolicy) biz.SecurityPolicyUpdate {
			in := policyLeaf(biz.PolicyFieldLoginIPAllowlist, func(p *biz.SecurityPolicy) {
				p.LoginIPAllowlist = policyPrefixes(items...)
			})(base)
			if ip != "" {
				in.ClientIP = netip.MustParseAddr(ip)
			}
			return in
		}
	}
	allowlist := []string{biz.PolicyFieldLoginIPAllowlist}
	tests := []policyCase{
		{
			name: "新白名单不含当前来源被拒", in: withIP("203.0.113.5", "192.0.2.0/24"),
			invalid: "field.security_policy.login_ip_allowlist",
		},
		{name: "新白名单包含当前来源放行", in: withIP("192.0.2.10", "192.0.2.0/24"), changed: allowlist},
		{name: "代租户跳过", who: policyOnBehalf, in: withIP("203.0.113.5", "192.0.2.0/24"), changed: allowlist},
		{name: "无可信 IP 跳过", in: withIP("", "192.0.2.0/24"), changed: allowlist},
		{
			name: "清空白名单不检查",
			stored: func(b biz.PolicyBounds) *biz.SecurityPolicy {
				p := policyStored(b)
				p.LoginIPAllowlist = policyPrefixes("192.0.2.0/24")
				return p
			},
			in: withIP("203.0.113.5"), changed: allowlist,
		},
		{
			name: "白名单未变化不检查",
			stored: func(b biz.PolicyBounds) *biz.SecurityPolicy {
				p := policyStored(b)
				p.LoginIPAllowlist = policyPrefixes("192.0.2.0/24")
				return p
			},
			in: func(base biz.SecurityPolicy) biz.SecurityPolicyUpdate {
				in := policyLeaf(biz.PolicyFieldMinLength, func(p *biz.SecurityPolicy) { p.Password.MinLength = 13 })(base)
				in.ClientIP = netip.MustParseAddr("203.0.113.5")
				return in
			},
			changed: []string{biz.PolicyFieldMinLength},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, tt.run)
	}
}

// 调用方、字段与各依赖的错误原样返回，不写入。
func TestPolicyUpdateErrors(t *testing.T) {
	t.Parallel()
	in := biz.SecurityPolicyUpdate{
		Values: biz.SecurityPolicy{Password: biz.PasswordPolicy{MinLength: 14}}, Fields: []string{biz.PolicyFieldMinLength},
	}

	e := newPolicyEnv(t, nil)
	_, err := e.uc.Update(t.Context(), in)
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	_, err = e.uc.Update(principal.WithPrincipal(t.Context(), &principal.Principal{Type: principal.TypeUser}), in)
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	_, err = e.uc.Update(policyCtx(t, tenantA, nil), biz.SecurityPolicyUpdate{Fields: []string{"password_policy"}})
	assert.Equal(t, "不支持更新字段 password_policy", errorx.From(err).Metadata()["field.update_mask"])
	assert.Empty(t, e.tx.tenants, "字段非法时不开启事务")

	e.versions.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(nil, biz.ErrTenantNotFound)
	_, err = e.uc.Update(policyCtx(t, tenantA, nil), in)
	require.ErrorIs(t, err, biz.ErrTenantNotFound)

	e.versions.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(&biz.TenantSetting{}, nil)
	e.reader.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, errPolicyBoom)
	_, err = e.uc.Update(policyCtx(t, tenantA, nil), in)
	require.ErrorIs(t, err, errPolicyBoom)

	stored := policyStored(e.bounds)
	e.expectRead(tenantA, stored)
	e.expectWrite(tenantA, stored, errPolicyBoom)
	_, err = e.uc.Update(policyCtx(t, tenantA, nil), in)
	require.ErrorIs(t, err, errPolicyBoom)
	assert.Empty(t, e.rec.audits)

	e.rec.auditEr = errPolicyBoom
	e.expectRead(tenantA, stored)
	e.expectWrite(tenantA, stored, nil)
	_, err = e.uc.Update(policyCtx(t, tenantA, nil), in)
	require.ErrorIs(t, err, errPolicyBoom)
}

func TestPolicyLeaves(t *testing.T) {
	t.Parallel()
	tests := map[string][]string{
		"password_policy": {
			biz.PolicyFieldMinLength, biz.PolicyFieldMinCharacterClasses, biz.PolicyFieldForbidUsername,
			biz.PolicyFieldMaxAge, biz.PolicyFieldHistoryCount,
		},
		"lockout_policy":           {biz.PolicyFieldMaxFailures, biz.PolicyFieldFailureWindow, biz.PolicyFieldLockDuration},
		"captcha_policy":           {biz.PolicyFieldCaptchaMode, biz.PolicyFieldCaptchaThreshold},
		"session_policy":           {biz.PolicyFieldIdleTimeout, biz.PolicyFieldAbsoluteTimeout, biz.PolicyFieldMaxSessions},
		"login_ip_allowlist":       {biz.PolicyFieldLoginIPAllowlist},
		biz.PolicyFieldMaxFailures: {biz.PolicyFieldMaxFailures},
		"lockout_policy.nope":      nil,
		"nope":                     nil,
		"password":                 nil,
	}
	for path, want := range tests {
		assert.Equal(t, want, biz.PolicyLeaves(path), path)
	}
	all := make([]string, 0, len(biz.PolicyLeafFields))
	for _, top := range []string{
		"password_policy", "lockout_policy", "captcha_policy", "session_policy", "login_ip_allowlist",
	} {
		all = append(all, biz.PolicyLeaves(top)...)
	}
	assert.Equal(t, biz.PolicyLeafFields, all, "五个顶层字段按固定顺序恰好覆盖全部 14 个叶子")
	assert.Len(t, biz.PolicyLeafFields, 14)
}

func TestApplyAndChangedPolicyFields(t *testing.T) {
	t.Parallel()
	base := biz.DefaultSecurityPolicy()
	base.LoginIPAllowlist = policyPrefixes("198.51.100.0/24", "192.0.2.0/24")
	values := biz.SecurityPolicy{
		Password: biz.PasswordPolicy{MinLength: 20, ForbidUsername: false, MaxAge: 0, HistoryCount: 1},
		Lockout:  biz.LockoutPolicy{MaxFailures: 9, FailureWindow: time.Hour, LockDuration: time.Hour},
		Captcha:  biz.CaptchaPolicy{Mode: biz.CaptchaAlways, FailureThreshold: 2},
		Session: biz.SessionPolicy{
			IdleTimeout: time.Hour, AbsoluteTimeout: 2 * time.Hour, MaxSessionsPerUser: 3,
		},
		LoginIPAllowlist: policyPrefixes("192.0.2.0/24", "198.51.100.0/24", "192.0.2.0/24"),
	}
	tests := []struct {
		name    string
		fields  []string
		changed []string
	}{
		{"空集合", nil, nil},
		{"未知叶子忽略", []string{"nope"}, nil},
		{"单个叶子", []string{biz.PolicyFieldMinLength}, []string{biz.PolicyFieldMinLength}},
		{
			"bool 与 Duration 置零",
			[]string{biz.PolicyFieldMaxAge, biz.PolicyFieldForbidUsername},
			[]string{biz.PolicyFieldForbidUsername, biz.PolicyFieldMaxAge},
		},
		{"白名单顺序与重复不算变化", []string{biz.PolicyFieldLoginIPAllowlist}, nil},
		{"全部叶子（升序）", biz.PolicyLeafFields, []string{
			biz.PolicyFieldCaptchaThreshold, biz.PolicyFieldCaptchaMode, biz.PolicyFieldFailureWindow,
			biz.PolicyFieldLockDuration, biz.PolicyFieldMaxFailures, biz.PolicyFieldForbidUsername,
			biz.PolicyFieldHistoryCount, biz.PolicyFieldMaxAge, biz.PolicyFieldMinCharacterClasses,
			biz.PolicyFieldMinLength, biz.PolicyFieldAbsoluteTimeout, biz.PolicyFieldIdleTimeout,
			biz.PolicyFieldMaxSessions,
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := biz.ApplyPolicyFields(base, values, tt.fields)
			assert.Equal(t, tt.changed, biz.ChangedPolicyFields(base, got))
			assert.Equal(t, policyPrefixes("198.51.100.0/24", "192.0.2.0/24"), base.LoginIPAllowlist, "base 不被修改")
		})
	}
	got := biz.ApplyPolicyFields(base, values, []string{biz.PolicyFieldLoginIPAllowlist})
	assert.Equal(t, policyPrefixes("192.0.2.0/24", "198.51.100.0/24"), got.LoginIPAllowlist, "去重排序")
	got.LoginIPAllowlist[0] = netip.MustParsePrefix("10.0.0.0/8")
	assert.Equal(t, policyPrefixes("192.0.2.0/24", "198.51.100.0/24", "192.0.2.0/24"), values.LoginIPAllowlist,
		"values 不被修改")
	untouched := biz.ApplyPolicyFields(base, values, nil)
	untouched.LoginIPAllowlist[0] = netip.MustParsePrefix("10.0.0.0/8")
	assert.Equal(t, netip.MustParsePrefix("198.51.100.0/24"), base.LoginIPAllowlist[0], "结果不与 base 共享白名单")
}
