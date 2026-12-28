package biz_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// seedDemoRow 返回已存在的演示租户。
func seedDemoRow() *biz.Tenant {
	return tenantWith(tenantRow(), func(t *biz.Tenant) { t.ID, t.Code = tenantSeqID(0x99), biz.DemoTenantCode })
}

// 编码 demo 已存在：不写任何数据；读取出错原样返回。
func TestSeedDemoAlreadyExists(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t)
	e.reader.EXPECT().GetTenantByCode(gomock.Any(), biz.DemoTenantCode).Return(seedDemoRow(), nil)
	res, err := e.uc.SeedDemo(t.Context(), tenantStrongPassword)
	require.NoError(t, err)
	assert.Equal(t, &biz.SeedResult{TenantID: tenantSeqID(0x99)}, res)
	assert.Empty(t, e.tx.tenants)

	e.reader.EXPECT().GetTenantByCode(gomock.Any(), biz.DemoTenantCode).Return(nil, errTenantBoom)
	_, err = e.uc.SeedDemo(t.Context(), tenantStrongPassword)
	require.ErrorIs(t, err, errTenantBoom)
	assert.Empty(t, e.tx.tenants)
}

func TestSeedDemoCreates(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t)
	id, adminID, viewerID := tenantSeqID(0x41), tenantSeqID(0x42), tenantSeqID(0x43)
	e.reader.EXPECT().GetTenantByCode(gomock.Any(), biz.DemoTenantCode).Return(nil, biz.ErrTenantNotFound)
	e.expectProvision(id, false, "", biz.TemplateTenantAdmin, "tenant_viewer")

	res, err := e.uc.SeedDemo(t.Context(), tenantStrongPassword)
	require.NoError(t, err)
	assert.Equal(t, &biz.SeedResult{Created: true, TenantID: id}, res)
	assert.Equal(t, []uuid.UUID{id}, e.tx.tenants, "单个事务")
	assert.Equal(t, &biz.Tenant{
		ID: id, Code: "demo", DisplayName: "演示租户", State: biz.TenantActive, PlanCode: "standard",
		StorageTier: biz.StorageTierD90, Revision: 1, CreatedAt: tenantNow, UpdatedAt: tenantNow,
	}, e.inserted)
	assert.Equal(t, e.bounds.Defaults, e.policy, "默认安全策略（完整取值）")

	require.Len(t, e.created, 2)
	for i, want := range []struct {
		id                    uuid.UUID
		username, displayName string
	}{{adminID, "admin", "演示管理员"}, {viewerID, "viewer", "演示只读用户"}} {
		u := e.created[i]
		assert.Equal(t, want.id, u.ID)
		assert.Equal(t, id, u.TenantID)
		assert.Equal(t, want.username, u.Username)
		assert.Equal(t, want.displayName, u.DisplayName)
		assert.Equal(t, "h:"+tenantStrongPassword, u.PasswordHash, "共用同一口令")
		assert.False(t, u.PasswordChangeRequired, "演示用户不需要改密")
		assert.Equal(t, "system:"+biz.ActorSeed, u.CreatedBy)
	}
	assert.Equal(t, map[uuid.UUID][]uuid.UUID{
		adminID: {tenantRoleID(biz.TemplateTenantAdmin)}, viewerID: {tenantRoleID("tenant_viewer")},
	}, e.bindings)
	assert.Empty(t, e.sealer.calls)
	assert.Equal(t, []string{"tenant.created", "user.created", "user.created"}, e.eventNames())
	assert.Equal(t, []string{"tenant.created", "user.created", "user.created"}, e.auditActions())
	assert.Equal(t, []string{biz.FeatureOpenAPI}, e.rec.events[0].Payload.(biz.TenantCreated).Features)
	for _, a := range e.rec.audits {
		assert.Equal(t, id, a.TenantID)
		assert.Nil(t, a.Actor, "操作者取 context 主体 system:iam-seed")
	}
	assert.False(t, e.rec.audits[1].New.(*biz.UserView).PlatformAdmin)
}

// 口令不合规：不开事务。
func TestSeedDemoPassword(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, password, reason string
		meta                   map[string]string
	}{
		{"口令为空", "", errorx.ReasonInvalidArgument, map[string]string{"field.admin.password": "必填"}},
		{"弱口令", "Password123!", "PASSWORD_POLICY_VIOLATED", map[string]string{"rule": biz.PasswordRuleWeak}},
		{"太短", "Ab1!", "PASSWORD_POLICY_VIOLATED", map[string]string{"rule": biz.PasswordRuleMinLength}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newTenantEnv(t)
			e.reader.EXPECT().GetTenantByCode(gomock.Any(), biz.DemoTenantCode).Return(nil, biz.ErrTenantNotFound)
			_, err := e.uc.SeedDemo(t.Context(), c.password)
			require.Error(t, err)
			assert.Equal(t, c.reason, errorx.ReasonOf(err))
			assert.Equal(t, c.meta, errorx.From(err).Metadata())
			assert.Empty(t, e.tx.tenants)
		})
	}
}

// 并发创建：冲突后复查编码 demo（与 bootstrap 相同的三个分支）；其他事务内错误原样返回。
func TestSeedDemoConflictRecheck(t *testing.T) {
	t.Parallel()
	dup := biz.ErrTenantCodeDuplicated.WithMetadata("code", biz.DemoTenantCode)
	cases := []struct {
		name    string
		recheck func() (*biz.Tenant, error)
		check   func(t *testing.T, res *biz.SeedResult, err error)
	}{
		{
			"复查存在", func() (*biz.Tenant, error) { return seedDemoRow(), nil },
			func(t *testing.T, res *biz.SeedResult, err error) {
				require.NoError(t, err)
				assert.Equal(t, &biz.SeedResult{TenantID: tenantSeqID(0x99)}, res)
			},
		},
		{
			"复查仍不存在", func() (*biz.Tenant, error) { return nil, biz.ErrTenantNotFound },
			func(t *testing.T, _ *biz.SeedResult, err error) { assert.Same(t, dup, err) },
		},
		{
			"复查出错", func() (*biz.Tenant, error) { return nil, errTenantBoom },
			func(t *testing.T, _ *biz.SeedResult, err error) {
				require.ErrorIs(t, err, biz.ErrTenantCodeDuplicated)
				require.ErrorIs(t, err, errTenantBoom)
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newTenantEnv(t)
			e.reader.EXPECT().GetTenantByCode(gomock.Any(), biz.DemoTenantCode).Return(nil, biz.ErrTenantNotFound)
			e.repo.EXPECT().InsertTenant(gomock.Any(), gomock.Any()).Return(dup)
			e.reader.EXPECT().GetTenantByCode(gomock.Any(), biz.DemoTenantCode).DoAndReturn(
				func(context.Context, string) (*biz.Tenant, error) { return c.recheck() })
			res, err := e.uc.SeedDemo(t.Context(), tenantStrongPassword)
			c.check(t, res, err)
		})
	}

	e := newTenantEnv(t)
	e.reader.EXPECT().GetTenantByCode(gomock.Any(), biz.DemoTenantCode).Return(nil, biz.ErrTenantNotFound)
	e.expectProvision(tenantSeqID(0x41), false, "InsertUsers", biz.TemplateTenantAdmin, "tenant_viewer")
	_, err := e.uc.SeedDemo(t.Context(), tenantStrongPassword)
	require.ErrorIs(t, err, errTenantBoom)
}

func TestSeedDemoAt(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t)
	const code = "p3fixture"
	id := uuid.MustParse("019ba570-0000-7000-8000-000000000001")
	for _, tc := range []struct{ code, id string }{
		{"", id.String()},
		{biz.PlatformTenantCode, id.String()},
		{biz.DemoTenantCode, id.String()},
		{code, biz.PlatformTenantID.String()},
		{code, "bad"},
		{code, uuid.NewString()},
		{code, uuid.Nil.String()},
	} {
		_, err := e.uc.SeedDemoAt(t.Context(), tenantStrongPassword, tc.code, tc.id)
		require.Error(t, err, tc)
	}
	e.reader.EXPECT().GetTenantByCode(gomock.Any(), code).Return(nil, biz.ErrTenantNotFound)
	e.expectProvision(id, false, "", biz.TemplateTenantAdmin, "tenant_viewer")
	got, err := e.uc.SeedDemoAt(t.Context(), tenantStrongPassword, code, id.String())
	require.NoError(t, err)
	assert.Equal(t, &biz.SeedResult{Created: true, TenantID: id}, got)
	assert.Equal(t, code, e.inserted.Code)
	e.reader.EXPECT().GetTenantByCode(gomock.Any(), code).Return(e.inserted, nil).Times(2)
	got, err = e.uc.SeedDemoAt(t.Context(), tenantStrongPassword, code, id.String())
	require.NoError(t, err)
	assert.False(t, got.Created)
	_, err = e.uc.SeedDemoAt(t.Context(), tenantStrongPassword, code, "019ba570-0000-7000-8000-000000000002")
	require.ErrorIs(t, err, biz.ErrTenantCodeDuplicated)
	assert.Len(t, e.tx.tenants, 1)
}
