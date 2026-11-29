//go:build integration

package server

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	eventv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/event/v1"
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/pkg/mq"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data/catalog"
	"github.com/dengxinlin/iot-platform/services/iam/internal/testutil"
)

// tenantITPassword 满足普通租户默认口令策略。
const tenantITPassword = "Str0ng-Secret!x"

// tenantITEnv 是 TenantService 装配用例的环境：平台租户（含 platform_operator / platform_auditor 内置角色）与一个
// 普通租户（含被直接写入 iam:tenant:* 的自定义角色 tenant_ops，模拟越权配置）。
type tenantITEnv struct {
	e        *testEnv
	normal   uuid.UUID
	tenants  iamv1.TenantServiceClient
	internal iamv1.InternalServiceClient
}

func newTenantITEnv(t *testing.T, e *testEnv) *tenantITEnv {
	t.Helper()
	e.db.CreateTenant(t, testutil.TenantSpec{
		ID: biz.PlatformTenantID, Code: biz.PlatformTenantCode, Plan: "platform", Platform: true,
	})
	pf := newUserITFixture(e, biz.PlatformTenantID)
	pf.templateRole(t, "platform_operator")
	pf.templateRole(t, "platform_auditor")
	normal := e.db.CreateTenant(t, testutil.TenantSpec{Plan: "standard"})
	newUserITFixture(e, normal).role(t, "tenant_ops", "iam:tenant:*", "iam:plan:read")
	return &tenantITEnv{
		e: e, normal: normal, tenants: iamv1.NewTenantServiceClient(e.conn),
		internal: iamv1.NewInternalServiceClient(e.conn),
	}
}

// user 返回用户主体令牌（ID 随机、数据范围 ALL）；mutate 补充租户、角色与 padm 等字段。
func (x *tenantITEnv) user(t *testing.T, mutate func(p *principal.Principal)) context.Context {
	t.Helper()
	p := &principal.Principal{Type: principal.TypeUser, ID: uuid.NewString(), DataScope: principal.ScopeAll}
	mutate(p)
	return withToken(x.e.apigw.token(t, p))
}

// operator 返回平台运营（平台租户，roles [platform_operator]）。
func (x *tenantITEnv) operator(t *testing.T) context.Context {
	return x.user(t, func(p *principal.Principal) {
		p.TenantID, p.Roles = biz.PlatformTenantID.String(), []string{"platform_operator"}
	})
}

// service 返回服务主体令牌（服务名即主体 ID）。
func (x *tenantITEnv) service(t *testing.T, s signer, name string) context.Context {
	t.Helper()
	return withToken(s.token(t, &principal.Principal{Type: principal.TypeService, ID: name}))
}

// createReq 返回合法的建租户请求。
func tenantITCreateReq(code, plan string) *iamv1.CreateTenantRequest {
	return &iamv1.CreateTenantRequest{Tenant: &iamv1.Tenant{
		Code: code, DisplayName: "租户 " + code, Plan: "plans/" + plan,
		InitialAdmin: &iamv1.Tenant_InitialAdmin{
			Username: "admin", DisplayName: "管理员", Password: tenantITPassword, Email: "admin@" + code + ".example.com",
		},
	}}
}

// tenantITRPC 是鉴权矩阵中的一个 RPC。
type tenantITRPC struct {
	name string
	call func(ctx context.Context) error
}

// rpcs 返回 TenantService 全部 8 个 RPC：Create 创建编码为 code 的租户，其余方法作用于 *target
// （Create 成功后改为新建的租户）。
func (x *tenantITEnv) rpcs(code string, target *string) []tenantITRPC {
	c := x.tenants
	return []tenantITRPC{
		{"CreateTenant", func(ctx context.Context) error {
			tn, err := c.CreateTenant(ctx, tenantITCreateReq(code, "basic"))
			if err == nil {
				*target = tn.GetName()
			}
			return err
		}},
		{"GetTenant", func(ctx context.Context) error {
			_, err := c.GetTenant(ctx, &iamv1.GetTenantRequest{Name: *target})
			return err
		}},
		{"ListTenants", func(ctx context.Context) error {
			_, err := c.ListTenants(ctx, &iamv1.ListTenantsRequest{})
			return err
		}},
		{"UpdateTenant", func(ctx context.Context) error {
			_, err := c.UpdateTenant(ctx, &iamv1.UpdateTenantRequest{
				Tenant:     &iamv1.Tenant{Name: *target, DisplayName: "改名 " + code},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
			})
			return err
		}},
		{"DisableTenant", func(ctx context.Context) error {
			_, err := c.DisableTenant(ctx, &iamv1.DisableTenantRequest{Name: *target})
			return err
		}},
		{"EnableTenant", func(ctx context.Context) error {
			_, err := c.EnableTenant(ctx, &iamv1.EnableTenantRequest{Name: *target})
			return err
		}},
		{"GetPlan", func(ctx context.Context) error {
			_, err := c.GetPlan(ctx, &iamv1.GetPlanRequest{Name: "plans/basic"})
			return err
		}},
		{"ListPlans", func(ctx context.Context) error {
			_, err := c.ListPlans(ctx, &iamv1.ListPlansRequest{})
			return err
		}},
	}
}

// outbox 返回租户在 mq_outbox 中的记录（按写入顺序）。
func (x *tenantITEnv) outbox(t *testing.T, tenant uuid.UUID) []deptOutboxRow {
	t.Helper()
	return deptOutbox(t, x.e, tenant)
}

// domainEvents 返回租户 outbox 中 subject 为 subject 的领域事件。
func (x *tenantITEnv) domainEvents(t *testing.T, tenant uuid.UUID, subject string) []*eventv1.DomainEvent {
	t.Helper()
	var out []*eventv1.DomainEvent
	for _, row := range x.outbox(t, tenant) {
		if row.Subject != subject {
			continue
		}
		ev := &eventv1.DomainEvent{}
		require.NoError(t, proto.Unmarshal(row.Payload, ev))
		out = append(out, ev)
	}
	return out
}

// audits 返回租户 outbox 中的审计记录（subject 以 audit. 开头），按 subject 索引。调用方只用于每种审计至多一行的
// 租户（新建的租户），同一 subject 出现多行即判失败，因此返回的 map 长度就是审计行数。
func (x *tenantITEnv) audits(t *testing.T, tenant uuid.UUID) map[string]*eventv1.AuditRecord {
	t.Helper()
	out := map[string]*eventv1.AuditRecord{}
	for _, row := range x.outbox(t, tenant) {
		if !strings.HasPrefix(row.Subject, "audit.") {
			continue
		}
		require.NotContains(t, out, row.Subject, "同一 subject 的审计重复写入")
		rec := &eventv1.AuditRecord{}
		require.NoError(t, proto.Unmarshal(row.Payload, rec))
		out[row.Subject] = rec
	}
	return out
}

// auditRows 返回租户 outbox 中审计行（subject 以 audit. 开头）的数量，不按 subject 去重。
func (x *tenantITEnv) auditRows(t *testing.T, tenant uuid.UUID) int {
	t.Helper()
	n := 0
	for _, row := range x.outbox(t, tenant) {
		if strings.HasPrefix(row.Subject, "audit.") {
			n++
		}
	}
	return n
}

// count 在租户 tenant 的事务中执行返回单个计数的查询。
func (x *tenantITEnv) count(t *testing.T, tenant uuid.UUID, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	err := x.e.db.App.InTx(db.WithTenant(context.Background(), tenant.String()), func(ctx context.Context) error {
		return x.e.db.App.Conn(ctx).Raw(sql, args...).Row().Scan(&n)
	})
	require.NoError(t, err)
	return n
}

// TestTenantServiceAuthz 覆盖设计第 7.1 节的鉴权矩阵：平台运营、平台超级管理员（含代租户）全部成功；平台审计员由 authz
// 拒绝；普通租户的用户（即使持有 iam:tenant:*）、普通租户 padm、带平台租户 htid 但不是 padm 的代租户主体由 biz 拒绝；
// 应用与服务主体由 grpcx 按主体类型拒绝；无令牌 UNAUTHENTICATED。
func TestTenantServiceAuthz(t *testing.T) {
	e := startServer(t)
	x := newTenantITEnv(t, e)
	platform := biz.PlatformTenantID.String()
	normalName := "tenants/" + x.normal.String()

	allowed := []struct {
		name string
		ctx  context.Context
		// onBehalf 为代租户主体：审计的 actor_tenant_id 为平台租户。
		onBehalf bool
	}{
		{"平台运营", x.operator(t), false},
		{"平台超级管理员", x.user(t, func(p *principal.Principal) { p.TenantID, p.PlatformAdmin = platform, true }), false},
		{"padm 代租户", x.user(t, func(p *principal.Principal) {
			p.TenantID, p.HomeTenantID, p.PlatformAdmin = x.normal.String(), platform, true
		}), true},
	}
	for i, c := range allowed {
		t.Run(c.name, func(t *testing.T) {
			var target string
			code := fmt.Sprintf("authz-ok-%d", i)
			for _, rpc := range x.rpcs(code, &target) {
				require.NoError(t, rpc.call(c.ctx), rpc.name)
			}
			id := uuid.MustParse(target[len("tenants/"):])
			rec := x.audits(t, id)["audit.iam.tenant.created"]
			require.NotNil(t, rec)
			assert.Equal(t, id.String(), rec.GetTenantId())
			assert.Equal(t, platform, rec.GetActorTenantId(), "操作者属于平台租户")
		})
	}

	// authz 与 biz 的拒绝错误码、reason 相同，只能按消息区分：msg 证明拒绝发生在哪一层（biz 用例说明 authz 已放行）。
	const (
		authzDenied = "没有执行该操作的权限"
		bizDenied   = "只有平台租户的用户可以调用平台级接口"
	)
	denied := []struct {
		name string
		ctx  context.Context
		code errorx.Code
		msg  string
	}{
		{"平台审计员（authz）", x.user(t, func(p *principal.Principal) {
			p.TenantID, p.Roles = platform, []string{"platform_auditor"}
		}), errorx.CodePermissionDenied, authzDenied},
		{"普通租户用户（biz）", x.user(t, func(p *principal.Principal) {
			p.TenantID, p.Roles = x.normal.String(), []string{"tenant_ops"}
		}), errorx.CodePermissionDenied, bizDenied},
		{"普通租户 padm 无 htid（biz）", x.user(t, func(p *principal.Principal) {
			p.TenantID, p.PlatformAdmin = x.normal.String(), true
		}), errorx.CodePermissionDenied, bizDenied},
		{"带平台租户 htid 但不是 padm（biz）", x.user(t, func(p *principal.Principal) {
			p.TenantID, p.HomeTenantID, p.Roles = x.normal.String(), platform, []string{"tenant_ops"}
		}), errorx.CodePermissionDenied, bizDenied},
		{"应用（grpcx）", withToken(e.apigw.token(t, &principal.Principal{
			Type: principal.TypeApp, ID: uuid.NewString(), TenantID: platform, Scopes: []string{"*"},
		})), errorx.CodePermissionDenied, ""},
		{"服务（grpcx）", x.service(t, e.apigw, "apigw"), errorx.CodePermissionDenied, ""},
		{"无令牌", context.Background(), errorx.CodeUnauthenticated, ""},
	}
	for i, c := range denied {
		t.Run(c.name, func(t *testing.T) {
			target := normalName
			for _, rpc := range x.rpcs(fmt.Sprintf("authz-no-%d", i), &target) {
				err := rpc.call(c.ctx)
				assert.Equal(t, c.code, userITCode(err), rpc.name)
				if c.msg != "" && err != nil {
					assert.Equal(t, c.msg, grpcx.FromError(err).Message(), rpc.name)
				}
			}
		})
	}
	assert.Equal(t, int64(0), x.count(t, x.normal, "SELECT count(*) FROM tenant WHERE code LIKE 'authz-no-%'"),
		"被拒绝的调用没有写入")
	assert.Empty(t, x.outbox(t, x.normal), "被拒绝的调用不产生事件与审计")
}

// TestTenantServiceLifecycle 覆盖设计第 7.1 节的功能用例：建租户的完整初始化、改套餐关闭 open_api、停用与启用的
// 版本与事件、平台租户保护、套餐读取，以及 tenant.disabled 经 outbox relay 实际发布到 NATS。
func TestTenantServiceLifecycle(t *testing.T) {
	e := startServer(t)
	x := newTenantITEnv(t, e)
	op := x.operator(t)
	ctx := context.Background()

	// 创建。
	created, err := x.tenants.CreateTenant(op, tenantITCreateReq("life-acme", "standard"))
	require.NoError(t, err)
	id := uuid.MustParse(created.GetName()[len("tenants/"):])
	assert.Equal(t, "plans/standard", created.GetPlan())
	assert.Equal(t, iamv1.StorageTier_STORAGE_TIER_D90, created.GetStorageTier())
	assert.Equal(t, []string{biz.FeatureOpenAPI}, created.GetFeatures())
	assert.Equal(t, iamv1.Tenant_STATE_ACTIVE, created.GetState())
	assert.Equal(t, `"1"`, created.GetEtag())

	cat, err := catalog.Load()
	require.NoError(t, err)
	fx := newUserITFixture(e, id)
	require.NoError(t, fx.tx.InTx(ctx, id, func(ctx context.Context) error {
		s, err := data.NewVersionRepo(fx.d).GetTenantSetting(ctx, id)
		require.NoError(t, err)
		assert.Equal(t, cat.Version(), s.CatalogVersion, "目录模板已写入")
		pol, err := data.NewPolicyReader(fx.d).GetSecurityPolicy(ctx, id)
		require.NoError(t, err)
		want := policyBounds(e.cfg).Defaults
		assert.Empty(t, pol.LoginIPAllowlist)
		pol.Revision, pol.UpdatedAt, pol.LoginIPAllowlist = 0, time.Time{}, nil
		assert.Equal(t, want, *pol, "存完整的默认策略")
		assert.NotZero(t, pol.Password.MaxAge)
		return nil
	}))
	assert.Equal(t, int64(len(cat.TemplatesFor(false))),
		x.count(t, id, "SELECT count(*) FROM role WHERE template_code IS NOT NULL"), "内置角色数 = 普通租户模板数")
	var (
		adminID        uuid.UUID
		changeRequired bool
	)
	require.NoError(t, e.db.App.InTx(db.WithTenant(ctx, id.String()), func(ctx context.Context) error {
		return e.db.App.Conn(ctx).Raw(`SELECT id, is_password_change_required FROM iam_user WHERE username = 'admin'`).
			Row().Scan(&adminID, &changeRequired)
	}))
	assert.True(t, changeRequired, "首次登录必须改密")
	assert.Equal(t, int64(1), x.count(t, id, `SELECT count(*) FROM role_binding b JOIN role r ON r.id = b.role_id
WHERE b.subject_id = ? AND r.template_code = 'tenant_admin'`, adminID), "管理员绑定 tenant_admin")

	device := x.service(t, e.device, "device")
	perms, err := x.internal.ResolveRolePermissions(device, &iamv1.ResolveRolePermissionsRequest{
		TenantId: id.String(), Role: "tenant_viewer",
	})
	require.NoError(t, err, "新租户的内置角色立即可解析")
	assert.Contains(t, perms.GetPermissions(), "iam:user:read")

	adminCtx := x.user(t, func(p *principal.Principal) {
		p.ID, p.TenantID, p.Roles = adminID.String(), id.String(), []string{"tenant_admin"}
	})
	users, err := iamv1.NewUserServiceClient(e.conn).ListUsers(adminCtx, &iamv1.ListUsersRequest{})
	require.NoError(t, err)
	require.Len(t, users.GetUsers(), 1)
	assert.Equal(t, "admin", users.GetUsers()[0].GetUsername())

	createdEvents := x.domainEvents(t, id, "dom.iam.tenant.created")
	require.Len(t, createdEvents, 1)
	assert.Equal(t, int64(1), createdEvents[0].GetAggregateVersion())
	require.Len(t, x.domainEvents(t, id, "dom.iam.user.created"), 1)
	require.Equal(t, 2, x.auditRows(t, id), "该租户的审计行恰好两条")
	audits := x.audits(t, id)
	require.Len(t, audits, 2)
	for _, subject := range []string{"audit.iam.tenant.created", "audit.iam.user.created"} {
		rec := audits[subject]
		require.NotNil(t, rec, subject)
		assert.Equal(t, id.String(), rec.GetTenantId(), subject)
		assert.Equal(t, biz.PlatformTenantID.String(), rec.GetActorTenantId(), subject)
	}

	// 改套餐 standard → basic：open_api 不再生效，另发租户级 app.changed。
	name := created.GetName()
	updated, err := x.tenants.UpdateTenant(op, &iamv1.UpdateTenantRequest{
		Tenant: &iamv1.Tenant{Name: name, Plan: "plans/basic", Etag: created.GetEtag()},
	})
	require.NoError(t, err)
	assert.Equal(t, `"2"`, updated.GetEtag())
	assert.Empty(t, updated.GetFeatures())
	evs := x.domainEvents(t, id, "dom.iam.tenant.updated")
	require.Len(t, evs, 1)
	assert.Equal(t, int64(2), evs[0].GetAggregateVersion())
	var up iamv1.TenantUpdatedPayload
	require.NoError(t, evs[0].GetPayload().UnmarshalTo(&up))
	assert.NotContains(t, up.GetFeatures(), biz.FeatureOpenAPI)
	assert.Equal(t, []string{"plan"}, up.GetChangedFields())
	evs = x.domainEvents(t, id, "dom.iam.app.changed")
	require.Len(t, evs, 1)
	assert.Equal(t, id.String(), evs[0].GetAggregateId(), "租户级 app.changed 的 aggregate_id 为租户 ID")
	var ac iamv1.AppChangedPayload
	require.NoError(t, evs[0].GetPayload().UnmarshalTo(&ac))
	assert.Equal(t, iamv1.AppChangedPayload_CHANGE_TENANT_APPS_DISABLED, ac.GetChange())

	before := len(x.outbox(t, id))
	same, err := x.tenants.UpdateTenant(op, &iamv1.UpdateTenantRequest{
		Tenant: &iamv1.Tenant{Name: name, Plan: "plans/basic"},
	})
	require.NoError(t, err)
	assert.Equal(t, `"2"`, same.GetEtag(), "同值更新不递增版本")
	assert.Len(t, x.outbox(t, id), before, "同值更新无 outbox 增量")
	_, err = x.tenants.UpdateTenant(op, &iamv1.UpdateTenantRequest{
		Tenant:     &iamv1.Tenant{Name: name, StorageTier: iamv1.StorageTier_STORAGE_TIER_D365},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"storage_tier"}},
	})
	assert.Equal(t, errorx.CodeInvalidArgument, userITCode(err), "storage_tier 不可修改")

	// 停用与启用：tenant.disabled 经 relay 发布到 NATS。
	nc, err := nats.Connect(natsURL)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	msgs := make(chan *nats.Msg, 16)
	sub, err := nc.ChanSubscribe("dom.iam.tenant.>", msgs)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	require.NoError(t, nc.Flush())

	disabled, err := x.tenants.DisableTenant(op, &iamv1.DisableTenantRequest{Name: name, Etag: `"2"`})
	require.NoError(t, err)
	assert.Equal(t, `"3"`, disabled.GetEtag())
	assert.NotNil(t, disabled.GetDisableTime())
	before = len(x.outbox(t, id))
	_, err = x.tenants.DisableTenant(op, &iamv1.DisableTenantRequest{Name: name})
	require.NoError(t, err, "重复停用幂等")
	assert.Len(t, x.outbox(t, id), before, "重复停用无增量")
	enabled, err := x.tenants.EnableTenant(op, &iamv1.EnableTenantRequest{Name: name, Etag: `"3"`})
	require.NoError(t, err)
	assert.Equal(t, `"4"`, enabled.GetEtag())
	assert.Nil(t, enabled.GetDisableTime(), "启用清空 disabled_at")
	var snb *time.Time
	require.NoError(t, e.db.App.Conn(ctx).Raw("SELECT sessions_not_before FROM tenant WHERE id = ?", id).Row().Scan(&snb))
	assert.NotNil(t, snb, "启用保留 sessions_not_before")
	for subject, version := range map[string]int64{"dom.iam.tenant.disabled": 3, "dom.iam.tenant.enabled": 4} {
		evs := x.domainEvents(t, id, subject)
		require.Len(t, evs, 1, subject)
		assert.Equal(t, version, evs[0].GetAggregateVersion(), subject)
	}
	assert.Equal(t, errorx.ReasonConflict, userITReason(func() error {
		_, err := x.tenants.DisableTenant(op, &iamv1.DisableTenantRequest{Name: name, Etag: `"3"`})
		return err
	}()), "etag 不匹配")

	var got *eventv1.DomainEvent
	require.Eventually(t, func() bool {
		for {
			select {
			case m := <-msgs:
				if m.Subject != "dom.iam.tenant.disabled" {
					continue
				}
				ev := &eventv1.DomainEvent{}
				if proto.Unmarshal(m.Data, ev) != nil || ev.GetTenantId() != id.String() {
					continue
				}
				assert.Equal(t, id.String(), m.Header.Get(mq.HeaderTenant), "ce-tenant 为目标租户")
				got = ev
				return true
			default:
				return false
			}
		}
	}, 20*time.Second, 50*time.Millisecond, "dom.iam.tenant.disabled 应经 outbox relay 发布到 NATS")
	assert.Equal(t, int64(3), got.GetAggregateVersion())

	// 平台租户：套餐不可改、不可停用，显示名可改。
	platformName := "tenants/" + biz.PlatformTenantID.String()
	_, err = x.tenants.UpdateTenant(op, &iamv1.UpdateTenantRequest{
		Tenant: &iamv1.Tenant{Name: platformName, Plan: "plans/basic"},
	})
	assert.Equal(t, "PLATFORM_TENANT_PROTECTED", userITReason(err))
	_, err = x.tenants.DisableTenant(op, &iamv1.DisableTenantRequest{Name: platformName})
	assert.Equal(t, "PLATFORM_TENANT_PROTECTED", userITReason(err))
	renamed, err := x.tenants.UpdateTenant(op, &iamv1.UpdateTenantRequest{
		Tenant: &iamv1.Tenant{Name: platformName, DisplayName: "平台", Plan: "plans/platform"},
	})
	require.NoError(t, err, "显示名可改，套餐同值往返不报错")
	assert.Equal(t, "平台", renamed.GetDisplayName())

	// 套餐。
	p, err := x.tenants.GetPlan(op, &iamv1.GetPlanRequest{Name: "plans/platform"})
	require.NoError(t, err)
	assert.Equal(t, "plans/platform", p.GetName())
	plans, err := x.tenants.ListPlans(op, &iamv1.ListPlansRequest{})
	require.NoError(t, err)
	for _, pl := range plans.GetPlans() {
		assert.NotEqual(t, "plans/platform", pl.GetName(), "不含内部套餐")
	}
	assert.Len(t, plans.GetPlans(), len(cat.Plans(false)))

	// 列表过滤与 GetTenant。
	list, err := x.tenants.ListTenants(op, &iamv1.ListTenantsRequest{Filter: `code = "life-*"`})
	require.NoError(t, err)
	require.Len(t, list.GetTenants(), 1)
	assert.Equal(t, name, list.GetTenants()[0].GetName())
	assert.Equal(t, int32(1), list.GetTotalSize())
	_, err = x.tenants.GetTenant(op, &iamv1.GetTenantRequest{Name: "tenants/" + uuid.NewString()})
	assert.Equal(t, "TENANT_NOT_FOUND", userITReason(err))
	_, err = x.tenants.CreateTenant(op, tenantITCreateReq("life-acme", "basic"))
	assert.Equal(t, "TENANT_CODE_DUPLICATED", userITReason(err))
	_, err = x.tenants.CreateTenant(op, tenantITCreateReq("life-int", "platform"))
	assert.Equal(t, errorx.CodeInvalidArgument, userITCode(err), "内部套餐不能分配")
}

// TestListTenantStates 覆盖设计第 7.2 节：apigw、data 可跨页遍历全部租户（含平台租户），aggregate_version 等于
// tenant.revision；白名单外的服务与用户主体被拒。
func TestListTenantStates(t *testing.T) {
	e := startServer(t)
	x := newTenantITEnv(t, e)
	for i := range 3 {
		_, err := x.tenants.CreateTenant(x.operator(t), tenantITCreateReq(fmt.Sprintf("states-%d", i), "basic"))
		require.NoError(t, err)
	}
	disabled := e.db.CreateTenant(t, testutil.TenantSpec{State: "disabled"})
	want := map[string]int64{}
	rows, err := e.db.App.Conn(context.Background()).Raw("SELECT id, revision FROM tenant").Rows()
	require.NoError(t, err)
	for rows.Next() {
		var (
			id  uuid.UUID
			rev int64
		)
		require.NoError(t, rows.Scan(&id, &rev))
		want[id.String()] = rev
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Len(t, want, 6, "平台租户、普通租户、3 个新建租户与 1 个停用租户")

	for name, ctx := range map[string]context.Context{
		"apigw": x.service(t, e.apigw, "apigw"),
		"data":  x.service(t, e.data, "data"),
	} {
		t.Run(name, func(t *testing.T) {
			got := map[string]int64{}
			var (
				token string
				pages int
			)
			for {
				resp, err := x.internal.ListTenantStates(ctx, &iamv1.ListTenantStatesRequest{
					PageSize: 2, PageToken: token,
				})
				require.NoError(t, err)
				pages++
				for _, s := range resp.GetTenantStates() {
					got[s.GetTenantId()] = s.GetAggregateVersion()
					switch s.GetTenantId() {
					case disabled.String():
						assert.Equal(t, iamv1.Tenant_STATE_DISABLED, s.GetState())
					case biz.PlatformTenantID.String():
						assert.Equal(t, iamv1.Tenant_STATE_ACTIVE, s.GetState())
						assert.Equal(t, iamv1.StorageTier_STORAGE_TIER_D30, s.GetStorageTier())
					}
				}
				if token = resp.GetNextPageToken(); token == "" {
					break
				}
			}
			assert.Equal(t, want, got, "含平台租户，aggregate_version 等于 tenant.revision")
			assert.Equal(t, 3, pages)
		})
	}

	for name, ctx := range map[string]context.Context{
		"device（白名单不含该权限码）": x.service(t, e.device, "device"),
		"rogue（无白名单）":       x.service(t, e.rogue, "rogue"),
		"USER（padm）": x.user(t, func(p *principal.Principal) {
			p.TenantID, p.PlatformAdmin = biz.PlatformTenantID.String(), true
		}),
	} {
		_, err := x.internal.ListTenantStates(ctx, &iamv1.ListTenantStatesRequest{})
		assert.Equal(t, errorx.CodePermissionDenied, userITCode(err), name)
	}
	_, err = x.internal.ListTenantStates(x.service(t, e.data, "data"),
		&iamv1.ListTenantStatesRequest{PageToken: "garbage"})
	assert.Equal(t, errorx.CodeInvalidArgument, userITCode(err), "非法令牌")
}
