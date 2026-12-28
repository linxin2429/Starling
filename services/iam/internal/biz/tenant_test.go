package biz_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 平台级接口的调用方判定：平台租户的用户（含 padm 代租户）放行；带平台租户 htid 但不是 padm、普通租户用户、
// 无主体、应用一律 PERMISSION_DENIED，且不触达任何仓储。
func TestTenantRequirePlatformUser(t *testing.T) {
	t.Parallel()
	platform := biz.PlatformTenantID.String()
	cases := []struct {
		name string
		p    *principal.Principal
		ok   bool
	}{
		{"平台租户的用户", &principal.Principal{Type: principal.TypeUser, ID: "u", TenantID: platform}, true},
		{"padm 代租户", &principal.Principal{
			Type: principal.TypeUser, ID: "u", TenantID: tenantA.String(), HomeTenantID: platform, PlatformAdmin: true,
		}, true},
		{"带平台租户 htid 但不是 padm", &principal.Principal{
			Type: principal.TypeUser, ID: "u", TenantID: tenantA.String(), HomeTenantID: platform,
		}, false},
		{"普通租户用户", &principal.Principal{Type: principal.TypeUser, ID: "u", TenantID: tenantA.String()}, false},
		{"普通租户 padm 无 htid", &principal.Principal{
			Type: principal.TypeUser, ID: "u", TenantID: tenantA.String(), PlatformAdmin: true,
		}, false},
		{"无主体", nil, false},
		{"应用", &principal.Principal{Type: principal.TypeApp, ID: "a", TenantID: platform}, false},
		{"服务", &principal.Principal{Type: principal.TypeService, ID: "apigw"}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newTenantEnv(t)
			ctx := t.Context()
			if c.p != nil {
				ctx = tenantCtx(t, c.p)
			}
			calls := map[string]func() error{
				"Authorize": func() error { return e.uc.Authorize(ctx) },
				"Get":       func() error { _, err := e.uc.Get(ctx, tenantA); return err },
				"List":      func() error { _, err := e.uc.List(ctx, listing.Query{}); return err },
				"Create":    func() error { _, err := e.uc.Create(ctx, biz.TenantCreate{}); return err },
				"Update":    func() error { _, err := e.uc.Update(ctx, biz.TenantUpdate{ID: tenantA}); return err },
				"Disable":   func() error { _, err := e.uc.Disable(ctx, tenantA, 0); return err },
				"Enable":    func() error { _, err := e.uc.Enable(ctx, tenantA, 0); return err },
				"GetPlan":   func() error { _, err := e.uc.GetPlan(ctx, "basic"); return err },
				"ListPlans": func() error {
					_, err := e.uc.ListPlans(ctx)
					return err
				},
			}
			if !c.ok {
				for name, call := range calls {
					err := call()
					assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), name)
					assert.Equal(t, errorx.ReasonPermissionDenied, errorx.ReasonOf(err), name)
				}
				return
			}
			require.NoError(t, calls["Authorize"]())
			require.NoError(t, calls["GetPlan"]())
			require.NoError(t, calls["ListPlans"]())
		})
	}
}

func TestTenantGetAndList(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t)
	ctx := tenantOperator(t)
	row := tenantRow()
	e.reader.EXPECT().GetTenant(gomock.Any(), tenantA).Return(row, nil)
	v, err := e.uc.Get(ctx, tenantA)
	require.NoError(t, err)
	assert.Same(t, row, v.Tenant)
	assert.Equal(t, []string{biz.FeatureOpenAPI}, v.Features, "标准版生效 open_api")

	e.reader.EXPECT().GetTenant(gomock.Any(), tenantA).Return(nil, biz.ErrTenantNotFound)
	_, err = e.uc.Get(ctx, tenantA)
	require.ErrorIs(t, err, biz.ErrTenantNotFound)

	q := listing.Query{
		Filter: []listing.FilterCondition{{Field: "state", Op: listing.OpEq, Value: "STATE_ACTIVE"}},
		Page:   listing.Page{Limit: 3},
	}
	e.repo.EXPECT().ListTenants(gomock.Any(), q).Return([]*biz.Tenant{row, tenantPlatformRow()}, nil)
	e.repo.EXPECT().CountTenants(gomock.Any(), q.Filter).Return(int64(2), nil)
	list, err := e.uc.List(ctx, q)
	require.NoError(t, err)
	require.Len(t, list.Tenants, 2)
	assert.Equal(t, int64(2), list.Total)
	assert.Empty(t, list.Tenants[1].Features, "平台套餐不含任何功能")
	assert.Equal(t, 1, e.tx.snapshots, "本页与总数读自同一快照")

	e.repo.EXPECT().ListTenants(gomock.Any(), q).Return(nil, errTenantBoom)
	_, err = e.uc.List(ctx, q)
	require.ErrorIs(t, err, errTenantBoom)
	e.repo.EXPECT().ListTenants(gomock.Any(), q).Return(nil, nil)
	e.repo.EXPECT().CountTenants(gomock.Any(), q.Filter).Return(int64(0), errTenantBoom)
	_, err = e.uc.List(ctx, q)
	require.ErrorIs(t, err, errTenantBoom)
}

// tenantCreateInput 返回合法的建租户输入（标准版、带邮箱）。
func tenantCreateInput() biz.TenantCreate {
	return biz.TenantCreate{
		Code: "acme", DisplayName: "Acme 公司", PlanCode: "standard",
		FeatureOverrides: map[string]bool{"oidc": true},
		Admin: &biz.TenantAdmin{
			Username: " Admin ", DisplayName: "管理员", Password: tenantStrongPassword, Email: " Admin@Example.com ",
		},
	}
}

func TestTenantCreate(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t)
	ctx := tenantOperator(t)
	id, adminID := tenantSeqID(0x41), tenantSeqID(0x42)
	e.reader.EXPECT().GetTenantByCode(gomock.Any(), "acme").Return(nil, biz.ErrTenantNotFound)
	e.expectProvision(id, false, "", biz.TemplateTenantAdmin)

	v, err := e.uc.Create(ctx, tenantCreateInput())
	require.NoError(t, err)

	assert.Equal(t, []string{
		"InsertTenant", "InsertTenantSetting", "ApplyTemplates", "GetRolesByCodes", "InsertUsers",
		"InsertSubjectBindings", "Publish", "Record",
	}, e.rec.steps, "事务内的调用顺序")
	assert.Equal(t, []uuid.UUID{id}, e.tx.tenants, "单个事务，租户为新租户")

	want := &biz.Tenant{
		ID: id, Code: "acme", DisplayName: "Acme 公司", State: biz.TenantActive, PlanCode: "standard",
		StorageTier: biz.StorageTierD90, FeatureOverrides: map[string]bool{"oidc": true}, Revision: 1,
		CreatedAt: tenantNow, UpdatedAt: tenantNow,
	}
	assert.Equal(t, want, e.inserted, "档位取套餐默认值，功能覆盖随租户保存")
	assert.Equal(t, want, v.Tenant)
	assert.Equal(t, []string{"oidc", biz.FeatureOpenAPI}, v.Features, "套餐默认值叠加租户覆盖")

	assert.Equal(t, e.bounds.Defaults, e.policy, "存完整的默认安全策略")
	assert.NotZero(t, e.policy.Password.MaxAge)
	assert.NotZero(t, e.policy.Password.HistoryCount)
	assert.True(t, e.policy.Password.ForbidUsername)

	require.Len(t, e.created, 1)
	admin := e.created[0]
	assert.Equal(t, adminID, admin.ID)
	assert.Equal(t, id, admin.TenantID)
	assert.Equal(t, "admin", admin.Username, "登录名小写并去空白")
	assert.Equal(t, "管理员", admin.DisplayName)
	assert.Equal(t, "h:"+tenantStrongPassword, admin.PasswordHash)
	assert.Equal(t, []string{"h:" + tenantStrongPassword}, admin.PasswordHistory)
	assert.True(t, admin.PasswordChangeRequired, "首次登录必须改密")
	assert.Equal(t, biz.UserActive, admin.State)
	assert.Equal(t, int64(1), admin.AuthzVersion)
	assert.Equal(t, int64(1), admin.Revision)
	assert.Equal(t, uuid.Nil, admin.DepartmentID)
	assert.Equal(t, "user:"+tenantActorID.String(), admin.CreatedBy)
	assert.Equal(t, userSealed(biz.UserPII{Email: "admin@example.com"}), admin.PII)
	assert.Equal(t, []tenantSealCall{{
		tenantID: id, userID: adminID, pii: biz.UserPII{Email: "admin@example.com"}, txCount: 0,
	}}, e.sealer.calls, "邮箱规范化后在事务外（建租户事务开始之前）以新租户 ID 加密")
	assert.Equal(t, []int{0}, e.hasher.hashTx, "argon2id 在建租户事务开始之前计算")
	assert.Equal(t, map[uuid.UUID][]uuid.UUID{adminID: {tenantRoleID(biz.TemplateTenantAdmin)}}, e.bindings)

	require.Equal(t, []string{"tenant.created", "user.created"}, e.eventNames())
	assert.Equal(t, biz.Event{
		TenantID: id, AggregateID: id.String(), AggregateVersion: 1,
		Payload: biz.TenantCreated{
			Code: "acme", DisplayName: "Acme 公司", PlanCode: "standard", StorageTier: biz.StorageTierD90,
			Features: []string{"oidc", biz.FeatureOpenAPI},
		},
	}, e.rec.events[0])
	assert.Equal(t, biz.Event{
		TenantID: id, AggregateID: adminID.String(), AggregateVersion: 1,
		Payload: biz.UserCreated{UserID: adminID, Username: "admin", DisplayName: "管理员"},
	}, e.rec.events[1])

	require.Equal(t, []string{"tenant.created", "user.created"}, e.auditActions(), "恰好两条审计")
	ta, ua := e.rec.audits[0], e.rec.audits[1]
	assert.Equal(t, id, ta.TenantID)
	assert.Equal(t, biz.TenantResourceType, ta.ResourceType)
	assert.Equal(t, "tenants/"+id.String(), ta.ResourceName)
	assert.Nil(t, ta.Old)
	assert.Same(t, v, ta.New)
	assert.Nil(t, ta.Actor, "操作者取 context 主体")
	assert.Equal(t, id, ua.TenantID)
	assert.Equal(t, "users/"+adminID.String(), ua.ResourceName)
	assert.Equal(t, &biz.UserView{
		User: admin, RoleIDs: []uuid.UUID{tenantRoleID(biz.TemplateTenantAdmin)}, PlatformAdmin: false,
	}, ua.New)
}

// 指定档位、没有邮箱时：档位按输入，不调用 KMS（PII 为空）。
func TestTenantCreateExplicitTierWithoutEmail(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t)
	id := tenantSeqID(0x41)
	e.reader.EXPECT().GetTenantByCode(gomock.Any(), "acme").Return(nil, biz.ErrTenantNotFound)
	e.expectProvision(id, false, "", biz.TemplateTenantAdmin)
	in := tenantCreateInput()
	in.PlanCode, in.StorageTier, in.FeatureOverrides = "basic", biz.StorageTierD365, nil
	in.Admin.Email = "  "
	v, err := e.uc.Create(tenantOperator(t), in)
	require.NoError(t, err)
	assert.Equal(t, biz.StorageTierD365, v.Tenant.StorageTier)
	assert.Empty(t, v.Features)
	assert.Empty(t, e.sealer.calls, "邮箱为空时不调用 KMS")
	assert.True(t, e.created[0].PII.Empty())
}

func TestTenantCreateValidation(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("名", 65)
	cases := []struct {
		name   string
		mutate func(in *biz.TenantCreate)
		// precheck 为 true 时登记编码预查（返回不存在）；为 false 时用例断言校验在预查之前失败（未登记的调用使 mock 报错）。
		precheck bool
		reason   string
		meta     map[string]string
	}{
		{
			name: "编码必填", mutate: func(in *biz.TenantCreate) { in.Code = "" },
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.tenant.code": "必填"},
		},
		{
			name: "编码格式", mutate: func(in *biz.TenantCreate) { in.Code = "Acme" },
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.tenant.code": "格式非法"},
		},
		{
			name: "保留编码", mutate: func(in *biz.TenantCreate) { in.Code = "platform" },
			reason: "TENANT_CODE_DUPLICATED", meta: map[string]string{"code": "platform"},
		},
		{
			name: "显示名为空白", mutate: func(in *biz.TenantCreate) { in.DisplayName = "  " },
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.tenant.display_name": "必填"},
		},
		{
			name: "显示名过长", mutate: func(in *biz.TenantCreate) { in.DisplayName = long },
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.tenant.display_name": "最多 64 个字符"},
		},
		{
			name: "套餐必填", mutate: func(in *biz.TenantCreate) { in.PlanCode = "" },
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.tenant.plan": "必填"},
		},
		{
			name: "套餐不存在", mutate: func(in *biz.TenantCreate) { in.PlanCode = "gold" },
			reason: "PLAN_NOT_FOUND", meta: map[string]string{"plan": "gold"},
		},
		{
			name: "内部套餐", mutate: func(in *biz.TenantCreate) { in.PlanCode = "platform" },
			reason: errorx.ReasonInvalidArgument,
			meta:   map[string]string{"field.tenant.plan": "内部套餐不能分配给普通租户"},
		},
		{
			name: "档位非法", mutate: func(in *biz.TenantCreate) { in.StorageTier = 9 },
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.tenant.storage_tier": "取值非法"},
		},
		{
			name: "未知功能", mutate: func(in *biz.TenantCreate) { in.FeatureOverrides = map[string]bool{"zz": true} },
			reason: errorx.ReasonInvalidArgument,
			meta:   map[string]string{"field.tenant.feature_overrides": "未知的功能编码 zz"},
		},
		{
			name: "初始管理员必填", mutate: func(in *biz.TenantCreate) { in.Admin = nil },
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.tenant.initial_admin": "必填"},
		},
		{
			name: "管理员登录名必填", mutate: func(in *biz.TenantCreate) { in.Admin.Username = " " },
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.tenant.initial_admin.username": "必填"},
		},
		{
			name: "管理员登录名格式", mutate: func(in *biz.TenantCreate) { in.Admin.Username = "a b" },
			reason: errorx.ReasonInvalidArgument,
			meta:   map[string]string{"field.tenant.initial_admin.username": "格式非法"},
		},
		{
			name: "管理员口令必填", mutate: func(in *biz.TenantCreate) { in.Admin.Password = "" },
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.tenant.initial_admin.password": "必填"},
		},
		{
			name: "口令过短", mutate: func(in *biz.TenantCreate) { in.Admin.Password = "Ab1!xyz9" }, precheck: true,
			reason: "PASSWORD_POLICY_VIOLATED", meta: map[string]string{"rule": biz.PasswordRuleMinLength},
		},
		{
			name: "口令含登录名", mutate: func(in *biz.TenantCreate) { in.Admin.Password = "Admin-Secret!x1" },
			precheck: true, reason: "PASSWORD_POLICY_VIOLATED",
			meta: map[string]string{"rule": biz.PasswordRuleContainsUsername},
		},
		{name: "弱口令", mutate: func(in *biz.TenantCreate) {
			in.Admin.Password = "Password123!"
		}, precheck: true, reason: "PASSWORD_POLICY_VIOLATED", meta: map[string]string{"rule": biz.PasswordRuleWeak}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newTenantEnv(t)
			if c.precheck {
				e.reader.EXPECT().GetTenantByCode(gomock.Any(), "acme").Return(nil, biz.ErrTenantNotFound)
			}
			in := tenantCreateInput()
			c.mutate(&in)
			_, err := e.uc.Create(tenantOperator(t), in)
			require.Error(t, err)
			assert.Equal(t, c.reason, errorx.ReasonOf(err), "%v", err)
			ex := errorx.From(err)
			for k, v := range c.meta {
				assert.Equal(t, v, ex.Metadata()[k], k)
			}
			assert.Empty(t, e.sealer.calls)
			assert.Empty(t, e.tx.tenants, "校验失败不进入事务")
		})
	}
}

// 编码预查命中、预查出错、Seal 与哈希失败：不进入事务。
func TestTenantCreatePrecheckAndPrepareFailures(t *testing.T) {
	t.Parallel()
	ctx := tenantOperator(t)

	e := newTenantEnv(t)
	e.reader.EXPECT().GetTenantByCode(gomock.Any(), "acme").Return(tenantRow(), nil)
	_, err := e.uc.Create(ctx, tenantCreateInput())
	require.ErrorIs(t, err, biz.ErrTenantCodeDuplicated)
	assert.Equal(t, "acme", errorx.From(err).Metadata()["code"])

	e = newTenantEnv(t)
	e.reader.EXPECT().GetTenantByCode(gomock.Any(), "acme").Return(nil, errTenantBoom)
	_, err = e.uc.Create(ctx, tenantCreateInput())
	require.ErrorIs(t, err, errTenantBoom)

	e = newTenantEnv(t)
	e.reader.EXPECT().GetTenantByCode(gomock.Any(), "acme").Return(nil, biz.ErrTenantNotFound)
	e.sealer.err = errTenantBoom
	_, err = e.uc.Create(ctx, tenantCreateInput())
	require.ErrorIs(t, err, errTenantBoom)
	assert.Contains(t, err.Error(), "加密用户的个人信息")

	e = newTenantEnv(t)
	e.reader.EXPECT().GetTenantByCode(gomock.Any(), "acme").Return(nil, biz.ErrTenantNotFound)
	e.hasher.err = biz.ErrUnavailable
	_, err = e.uc.Create(ctx, tenantCreateInput())
	require.ErrorIs(t, err, biz.ErrUnavailable, "argon2id 排队超时")
	assert.Empty(t, e.tx.tenants)
}

// 事务内任一步失败：错误原样返回（唯一冲突仍为 TENANT_CODE_DUPLICATED），已记录的事件与审计随事务回滚。
func TestTenantCreateTxFailures(t *testing.T) {
	t.Parallel()
	for _, step := range []string{
		"InsertTenant", "InsertTenantSetting", "ApplyTemplates", "GetRolesByCodes", "MissingRole", "InsertUsers",
		"InsertSubjectBindings", "Publish", "Record",
	} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			e := newTenantEnv(t)
			id := tenantSeqID(0x41)
			e.reader.EXPECT().GetTenantByCode(gomock.Any(), "acme").Return(nil, biz.ErrTenantNotFound)
			switch step {
			case "Publish":
				e.rec.pubErr = errTenantBoom
				e.expectProvision(id, false, "", biz.TemplateTenantAdmin)
			case "Record":
				e.rec.auditEr = errTenantBoom
				e.expectProvision(id, false, "", biz.TemplateTenantAdmin)
			default:
				e.expectProvision(id, false, step, biz.TemplateTenantAdmin)
			}
			_, err := e.uc.Create(tenantOperator(t), tenantCreateInput())
			require.Error(t, err)
			if step == "MissingRole" {
				assert.Contains(t, err.Error(), "缺少内置角色 tenant_admin")
				assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), "不伪装成业务错误")
				return
			}
			require.ErrorIs(t, err, errTenantBoom)
		})
	}

	e := newTenantEnv(t)
	e.reader.EXPECT().GetTenantByCode(gomock.Any(), "acme").Return(nil, biz.ErrTenantNotFound)
	dup := biz.ErrTenantCodeDuplicated.WithMetadata("code", "acme")
	e.repo.EXPECT().InsertTenant(gomock.Any(), gomock.Any()).Return(dup)
	_, err := e.uc.Create(tenantOperator(t), tenantCreateInput())
	require.ErrorIs(t, err, biz.ErrTenantCodeDuplicated, "事务内唯一冲突原样返回")
	assert.Empty(t, e.rec.events)
	assert.Empty(t, e.rec.audits)
}

// tenantPtr 返回值的指针（TenantUpdate / TenantPatch 的可选字段）。
func tenantPtr[T any](v T) *T { return &v }

func TestTenantUpdate(t *testing.T) {
	t.Parallel()
	cur := tenantRow()
	cases := []struct {
		name string
		cur  *biz.Tenant
		in   biz.TenantUpdate
		// patch 为期望的 UpdateTenant 参数；nil 表示不应写入。
		patch   *biz.TenantPatch
		changed []string
		// appChanged 为是否应发布租户级 app.changed。
		appChanged   bool
		grantReduced bool
	}{
		{
			name: "只改显示名", cur: cur, in: biz.TenantUpdate{DisplayName: tenantPtr("新名")},
			patch: &biz.TenantPatch{DisplayName: tenantPtr("新名")}, changed: []string{"display_name"},
		},
		{
			name: "改套餐关闭 open_api", cur: cur, in: biz.TenantUpdate{PlanCode: tenantPtr("basic")},
			patch: &biz.TenantPatch{PlanCode: tenantPtr("basic")}, changed: []string{"plan"}, appChanged: true, grantReduced: true,
		},
		{
			name: "覆盖关闭 open_api", cur: cur,
			in:      biz.TenantUpdate{FeatureOverrides: tenantPtr(map[string]bool{biz.FeatureOpenAPI: false})},
			patch:   &biz.TenantPatch{FeatureOverrides: tenantPtr(map[string]bool{biz.FeatureOpenAPI: false})},
			changed: []string{"feature_overrides"}, appChanged: true, grantReduced: true,
		},
		{
			name: "换套餐但功能不变", cur: cur, in: biz.TenantUpdate{PlanCode: tenantPtr("enterprise")},
			patch: &biz.TenantPatch{PlanCode: tenantPtr("enterprise")}, changed: []string{"plan"},
		},
		{
			name: "三项同时变化", cur: cur, in: biz.TenantUpdate{
				DisplayName: tenantPtr("新名"), PlanCode: tenantPtr("basic"),
				FeatureOverrides: tenantPtr(map[string]bool{biz.FeatureOpenAPI: true}),
			},
			patch: &biz.TenantPatch{
				DisplayName: tenantPtr("新名"), PlanCode: tenantPtr("basic"),
				FeatureOverrides: tenantPtr(map[string]bool{biz.FeatureOpenAPI: true}),
			},
			changed: []string{"display_name", "feature_overrides", "plan"}, grantReduced: true,
		},
		{
			name: "保留 open_api 的套餐降档", cur: tenantWith(cur, func(t *biz.Tenant) { t.PlanCode = "enterprise" }),
			in:    biz.TenantUpdate{PlanCode: tenantPtr("standard")},
			patch: &biz.TenantPatch{PlanCode: tenantPtr("standard")}, changed: []string{"plan"}, grantReduced: true,
		},
		{
			name: "与原值相同时幂等", cur: cur, in: biz.TenantUpdate{
				DisplayName: tenantPtr("Acme"), PlanCode: tenantPtr("standard"), FeatureOverrides: tenantPtr[map[string]bool](nil),
			},
		},
		{
			name: "平台租户只改显示名", cur: tenantPlatformRow(), in: biz.TenantUpdate{
				DisplayName: tenantPtr("平台"), PlanCode: tenantPtr("platform"), FeatureOverrides: tenantPtr(map[string]bool{}),
			},
			patch: &biz.TenantPatch{DisplayName: tenantPtr("平台")}, changed: []string{"display_name"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newTenantEnv(t)
			in := c.in
			in.ID, in.ExpectedRevision = c.cur.ID, c.cur.Revision
			e.repo.EXPECT().LockTenantRow(gomock.Any(), c.cur.ID).Return(c.cur, nil)
			var updated *biz.Tenant
			if c.patch != nil {
				updated = tenantWith(c.cur, func(t *biz.Tenant) {
					t.Revision++
					t.UpdatedAt = tenantNow
					if c.patch.DisplayName != nil {
						t.DisplayName = *c.patch.DisplayName
					}
					if c.patch.PlanCode != nil {
						t.PlanCode = *c.patch.PlanCode
					}
					if c.patch.FeatureOverrides != nil {
						t.FeatureOverrides = *c.patch.FeatureOverrides
					}
				})
				e.repo.EXPECT().UpdateTenant(gomock.Any(), c.cur.ID, *c.patch).Return(updated, nil)
			}
			v, err := e.uc.Update(tenantOperator(t), in)
			require.NoError(t, err)
			assert.Equal(t, []uuid.UUID{c.cur.ID}, e.tx.tenants)
			if c.patch == nil {
				assert.Same(t, c.cur, v.Tenant, "无变化时返回当前租户")
				assert.Empty(t, e.rec.events, "不发事件")
				assert.Empty(t, e.rec.audits, "不记审计")
				return
			}
			assert.Same(t, updated, v.Tenant)
			var wantEvents []string
			if c.grantReduced {
				wantEvents = append(wantEvents, "permission.changed")
				require.NotEmpty(t, e.rec.events)
				assert.Equal(t, biz.PermissionChanged{
					PermVersion: 2, OrgTreeVersion: 1, Reason: biz.PermReasonGrantEpochChanged,
				}, e.rec.events[0].Payload)
			}
			updateIndex := len(wantEvents)
			wantEvents = append(wantEvents, "tenant.updated")
			if c.appChanged {
				wantEvents = append(wantEvents, "app.changed")
			}
			require.Equal(t, wantEvents, e.eventNames())
			ev := e.rec.events[updateIndex]
			assert.Equal(t, c.cur.ID, ev.TenantID)
			assert.Equal(t, c.cur.ID.String(), ev.AggregateID)
			assert.Equal(t, updated.Revision, ev.AggregateVersion, "aggregate_version 为变更后的 revision")
			assert.Equal(t, biz.TenantUpdated{PlanCode: updated.PlanCode, Features: v.Features, ChangedFields: c.changed},
				ev.Payload)
			if c.appChanged {
				assert.Equal(t, biz.Event{
					TenantID: c.cur.ID, AggregateID: c.cur.ID.String(),
					Payload: biz.AppChanged{AppID: uuid.Nil, Change: biz.AppTenantAppsDisabled},
				}, e.rec.events[updateIndex+1])
			}
			require.Equal(t, []string{"tenant.updated"}, e.auditActions())
			a := e.rec.audits[0]
			assert.Equal(t, c.changed, a.ChangedFields)
			assert.Same(t, c.cur, a.Old.(*biz.TenantView).Tenant)
			assert.Same(t, updated, a.New.(*biz.TenantView).Tenant)
			assert.Equal(t, c.cur.ID, a.TenantID)
		})
	}
}

func TestTenantUpdateErrors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		cur  *biz.Tenant
		in   biz.TenantUpdate
		// lockErr 为 LockTenantRow 的错误；updateErr 非 nil 时登记 UpdateTenant 并返回它。
		lockErr, updateErr error
		// noLock 为 true 表示在加锁之前失败。
		noLock bool
		reason string
		meta   map[string]string
	}{
		{
			name: "显示名为空白", in: biz.TenantUpdate{DisplayName: tenantPtr(" ")}, noLock: true,
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.tenant.display_name": "必填"},
		},
		{
			name: "掩码内套餐为空", in: biz.TenantUpdate{PlanCode: tenantPtr("")}, noLock: true,
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.tenant.plan": "必填"},
		},
		{
			name: "加锁失败", in: biz.TenantUpdate{DisplayName: tenantPtr("x")}, lockErr: biz.ErrTenantNotFound,
			reason: "TENANT_NOT_FOUND",
		},
		{
			name: "etag 冲突", cur: tenantRow(), in: biz.TenantUpdate{DisplayName: tenantPtr("x"), ExpectedRevision: 2},
			reason: errorx.ReasonConflict,
		},
		{
			// 与原值相同的幂等更新同样先校验 etag（D5）。
			name: "无变化 + etag 冲突", cur: tenantRow(),
			in:     biz.TenantUpdate{DisplayName: tenantPtr("Acme"), ExpectedRevision: 2},
			reason: errorx.ReasonConflict,
		},
		{
			name: "平台租户改套餐", cur: tenantPlatformRow(), in: biz.TenantUpdate{PlanCode: tenantPtr("basic")},
			reason: "PLATFORM_TENANT_PROTECTED",
		},
		{
			name: "平台租户改功能覆盖", cur: tenantPlatformRow(),
			in:     biz.TenantUpdate{FeatureOverrides: tenantPtr(map[string]bool{biz.FeatureOpenAPI: true})},
			reason: "PLATFORM_TENANT_PROTECTED",
		},
		{
			name: "套餐不存在", cur: tenantRow(), in: biz.TenantUpdate{PlanCode: tenantPtr("gold")},
			reason: "PLAN_NOT_FOUND", meta: map[string]string{"plan": "gold"},
		},
		{
			name: "内部套餐", cur: tenantRow(), in: biz.TenantUpdate{PlanCode: tenantPtr("platform")},
			reason: errorx.ReasonInvalidArgument, meta: map[string]string{"field.tenant.plan": "内部套餐不能分配给普通租户"},
		},
		{
			name: "未知功能", cur: tenantRow(), in: biz.TenantUpdate{FeatureOverrides: tenantPtr(map[string]bool{"zz": true})},
			reason: errorx.ReasonInvalidArgument,
			meta:   map[string]string{"field.tenant.feature_overrides": "未知的功能编码 zz"},
		},
		{
			name: "写入失败", cur: tenantRow(), in: biz.TenantUpdate{DisplayName: tenantPtr("x")},
			updateErr: biz.ErrTenantNotFound, reason: "TENANT_NOT_FOUND",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newTenantEnv(t)
			in := c.in
			in.ID = tenantA
			if c.cur != nil {
				in.ID = c.cur.ID
			}
			if !c.noLock {
				e.repo.EXPECT().LockTenantRow(gomock.Any(), in.ID).Return(c.cur, c.lockErr)
			}
			if c.updateErr != nil {
				e.repo.EXPECT().UpdateTenant(gomock.Any(), in.ID, gomock.Any()).Return(nil, c.updateErr)
			}
			_, err := e.uc.Update(tenantOperator(t), in)
			require.Error(t, err)
			assert.Equal(t, c.reason, errorx.ReasonOf(err), "%v", err)
			for k, v := range c.meta {
				assert.Equal(t, v, errorx.From(err).Metadata()[k], k)
			}
			assert.Empty(t, e.rec.events)
			assert.Empty(t, e.rec.audits)
		})
	}

	// 事件或审计写入失败原样返回。
	for _, fail := range []string{"Publish", "Record"} {
		e := newTenantEnv(t)
		e.rec.pubErr, e.rec.auditEr = nil, nil
		if fail == "Publish" {
			e.rec.pubErr = errTenantBoom
		} else {
			e.rec.auditEr = errTenantBoom
		}
		cur := tenantRow()
		e.repo.EXPECT().LockTenantRow(gomock.Any(), cur.ID).Return(cur, nil)
		e.repo.EXPECT().UpdateTenant(gomock.Any(), cur.ID, gomock.Any()).
			Return(tenantWith(cur, func(t *biz.Tenant) { t.DisplayName = "x" }), nil)
		_, err := e.uc.Update(tenantOperator(t), biz.TenantUpdate{ID: cur.ID, DisplayName: tenantPtr("x")})
		require.ErrorIs(t, err, errTenantBoom, fail)
	}
}

func TestTenantDisableEnable(t *testing.T) {
	t.Parallel()
	active, disabledAt := tenantRow(), tenantNow.Add(-time.Minute)
	active.TenantEpoch = 1
	disabled := tenantWith(active, func(t *biz.Tenant) {
		t.TenantEpoch = 2
		t.State, t.DisabledAt, t.SessionsNotBefore = biz.TenantDisabled, &disabledAt, &disabledAt
	})

	t.Run("停用", func(t *testing.T) {
		t.Parallel()
		e := newTenantEnv(t)
		now := tenantNow.Add(-789 * time.Nanosecond)
		updated := tenantWith(active, func(t *biz.Tenant) {
			t.TenantEpoch = 2
			t.State, t.DisabledAt, t.SessionsNotBefore, t.Revision = biz.TenantDisabled, &now, &now, 4
		})
		e.repo.EXPECT().LockTenantRow(gomock.Any(), tenantA).Return(active, nil)
		e.repo.EXPECT().MarkTenantDisabled(gomock.Any(), tenantA, tenantNow).Return(updated, nil)
		v, err := e.uc.Disable(tenantOperator(t), tenantA, 3)
		require.NoError(t, err)
		assert.Same(t, updated, v.Tenant)
		require.Equal(t, []biz.Event{{
			TenantID: tenantA, AggregateID: tenantA.String(), AggregateVersion: 4,
			Payload: biz.TenantStateChanged{Disabled: true, ChangeTime: now, TenantEpoch: 2},
		}}, e.rec.events, "ChangeTime 使用仓储实际返回的会话下限，aggregate_version 为新 revision")
		require.Equal(t, []string{"tenant.disabled", "grant_epoch.advanced"}, e.auditActions())
		assert.Equal(t, int64(2), e.rec.audits[1].New.(*biz.EpochAudit).Value)
		a := e.rec.audits[0]
		assert.Equal(t, []string{"state"}, a.ChangedFields)
		assert.Same(t, active, a.Old.(*biz.TenantView).Tenant)
		assert.Same(t, updated, a.New.(*biz.TenantView).Tenant)
	})

	t.Run("启用", func(t *testing.T) {
		t.Parallel()
		e := newTenantEnv(t)
		updated := tenantWith(disabled, func(t *biz.Tenant) { t.State, t.DisabledAt, t.Revision = biz.TenantActive, nil, 4 })
		e.repo.EXPECT().LockTenantRow(gomock.Any(), tenantA).Return(disabled, nil)
		e.repo.EXPECT().MarkTenantEnabled(gomock.Any(), tenantA).Return(updated, nil)
		v, err := e.uc.Enable(tenantOperator(t), tenantA, 0)
		require.NoError(t, err)
		assert.Same(t, updated, v.Tenant)
		require.Equal(t, []biz.Event{{
			TenantID: tenantA, AggregateID: tenantA.String(), AggregateVersion: 4,
			Payload: biz.TenantStateChanged{Disabled: false, ChangeTime: tenantNow, TenantEpoch: 2},
		}}, e.rec.events)
		require.Equal(t, []string{"tenant.enabled"}, e.auditActions())
		assert.Equal(t, []string{"state"}, e.rec.audits[0].ChangedFields)
	})

	idempotent := []struct {
		name    string
		cur     *biz.Tenant
		disable bool
	}{
		{"重复停用", disabled, true},
		{"重复启用", active, false},
		{"启用平台租户", tenantPlatformRow(), false},
	}
	for _, c := range idempotent {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newTenantEnv(t)
			e.repo.EXPECT().LockTenantRow(gomock.Any(), c.cur.ID).Return(c.cur, nil)
			fn := e.uc.Enable
			if c.disable {
				fn = e.uc.Disable
			}
			v, err := fn(tenantOperator(t), c.cur.ID, c.cur.Revision)
			require.NoError(t, err)
			assert.Same(t, c.cur, v.Tenant)
			assert.Empty(t, e.rec.events)
			assert.Empty(t, e.rec.audits)
		})
	}

	failures := []struct {
		name     string
		cur      *biz.Tenant
		expected int64
		disable  bool
		reason   string
		// markErr 非 nil 时登记写入并返回它。
		markErr error
	}{
		{name: "停用平台租户", cur: tenantPlatformRow(), disable: true, reason: "PLATFORM_TENANT_PROTECTED"},
		{name: "停用 etag 冲突", cur: active, expected: 2, disable: true, reason: errorx.ReasonConflict},
		{name: "启用 etag 冲突", cur: disabled, expected: 2, reason: errorx.ReasonConflict},
		// 幂等无操作同样先校验 etag（D5）。
		{name: "重复停用 etag 冲突", cur: disabled, expected: 2, disable: true, reason: errorx.ReasonConflict},
		{name: "重复启用 etag 冲突", cur: active, expected: 2, reason: errorx.ReasonConflict},
		{name: "停用写入失败", cur: active, disable: true, reason: "TENANT_NOT_FOUND", markErr: biz.ErrTenantNotFound},
		{name: "启用写入失败", cur: disabled, reason: "TENANT_NOT_FOUND", markErr: biz.ErrTenantNotFound},
	}
	for _, c := range failures {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newTenantEnv(t)
			e.repo.EXPECT().LockTenantRow(gomock.Any(), c.cur.ID).Return(c.cur, nil)
			fn := e.uc.Enable
			if c.disable {
				fn = e.uc.Disable
				if c.markErr != nil {
					e.repo.EXPECT().MarkTenantDisabled(gomock.Any(), c.cur.ID, gomock.Any()).Return(nil, c.markErr)
				}
			} else if c.markErr != nil {
				e.repo.EXPECT().MarkTenantEnabled(gomock.Any(), c.cur.ID).Return(nil, c.markErr)
			}
			_, err := fn(tenantOperator(t), c.cur.ID, c.expected)
			require.Error(t, err)
			assert.Equal(t, c.reason, errorx.ReasonOf(err), "%v", err)
			assert.Empty(t, e.rec.events)
		})
	}

	t.Run("授权代次错误则拒绝发布", func(t *testing.T) {
		t.Parallel()
		e := newTenantEnv(t)
		invalid := tenantWith(disabled, func(row *biz.Tenant) { row.TenantEpoch = active.TenantEpoch })
		e.repo.EXPECT().LockTenantRow(gomock.Any(), tenantA).Return(active, nil)
		e.repo.EXPECT().MarkTenantDisabled(gomock.Any(), tenantA, tenantNow).Return(invalid, nil)
		_, err := e.uc.Disable(tenantOperator(t), tenantA, 0)
		require.Equal(t, errorx.ReasonInternal, errorx.ReasonOf(err))
		e.repo.EXPECT().LockTenantRow(gomock.Any(), tenantA).Return(disabled, nil)
		e.repo.EXPECT().MarkTenantEnabled(gomock.Any(), tenantA).Return(active, nil)
		_, err = e.uc.Enable(tenantOperator(t), tenantA, 0)
		require.Equal(t, errorx.ReasonInternal, errorx.ReasonOf(err))
		assert.Empty(t, e.rec.events)
		assert.Empty(t, e.rec.audits)
	})

	t.Run("停用后缺少会话下限则拒绝发出事件", func(t *testing.T) {
		t.Parallel()
		e := newTenantEnv(t)
		invalid := tenantWith(disabled, func(t *biz.Tenant) { t.SessionsNotBefore = nil })
		e.repo.EXPECT().LockTenantRow(gomock.Any(), tenantA).Return(active, nil)
		e.repo.EXPECT().MarkTenantDisabled(gomock.Any(), tenantA, tenantNow).Return(invalid, nil)
		_, err := e.uc.Disable(tenantOperator(t), tenantA, 0)
		require.Equal(t, errorx.ReasonInternal, errorx.ReasonOf(err))
		assert.Empty(t, e.rec.events)
		assert.Empty(t, e.rec.audits)
	})

	t.Run("加锁失败与事件写入失败", func(t *testing.T) {
		t.Parallel()
		e := newTenantEnv(t)
		e.repo.EXPECT().LockTenantRow(gomock.Any(), tenantA).Return(nil, errTenantBoom)
		_, err := e.uc.Disable(tenantOperator(t), tenantA, 0)
		require.ErrorIs(t, err, errTenantBoom)

		e.rec.pubErr = errTenantBoom
		e.repo.EXPECT().LockTenantRow(gomock.Any(), tenantA).Return(active, nil)
		e.repo.EXPECT().MarkTenantDisabled(gomock.Any(), tenantA, gomock.Any()).Return(disabled, nil)
		_, err = e.uc.Disable(tenantOperator(t), tenantA, 0)
		require.ErrorIs(t, err, errTenantBoom)
		assert.Empty(t, e.rec.audits)
	})
}

// ListStates 不做调用方判定，原样透传仓储结果与错误。
func TestTenantListStates(t *testing.T) {
	t.Parallel()
	e := newTenantEnv(t)
	rows := []biz.TenantStateRow{{ID: tenantA, State: biz.TenantDisabled, StorageTier: biz.StorageTierD90, Revision: 7}}
	e.repo.EXPECT().ListTenantStates(gomock.Any(), uuid.Nil, 1001).Return(rows, nil)
	got, err := e.uc.ListStates(context.Background(), uuid.Nil, 1001)
	require.NoError(t, err)
	assert.Equal(t, rows, got)
	e.repo.EXPECT().ListTenantStates(gomock.Any(), tenantA, 3).Return(nil, errTenantBoom)
	_, err = e.uc.ListStates(context.Background(), tenantA, 3)
	require.ErrorIs(t, err, errTenantBoom)
}
