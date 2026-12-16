//go:build integration

package server

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// auditQITRow 是直接写入 audit_log 的测试行；SourceID / OriginTenantID 非零时为副本。
type auditQITRow struct {
	ID, Tenant, ActorTenant, SourceID, OriginTenant uuid.UUID
	At                                              time.Time
	Action                                          string
}

// auditQITInsert 以 SQL 在行的租户事务内写入审计行（不经消费者），返回行 ID。
func auditQITInsert(t *testing.T, e *testEnv, r auditQITRow) uuid.UUID {
	t.Helper()
	if r.ID == uuid.Nil {
		r.ID = idgen.NewV7At(r.At)
	}
	if r.Action == "" {
		r.Action = "updated"
	}
	null := func(id uuid.UUID) any {
		if id == uuid.Nil {
			return nil
		}
		return id
	}
	ctx := db.WithTenant(context.Background(), r.Tenant.String())
	require.NoError(t, e.db.App.InTx(ctx, func(ctx context.Context) error {
		return e.db.App.Conn(ctx).Exec(`INSERT INTO audit_log (id, created_at, tenant_id, received_at, source, actor_type,
actor_id, actor_tenant_id, action, resource_type, new_value, result, source_id, origin_tenant_id, created_by, updated_by)
VALUES (?, ?, ?, ?, 'iam', 'user', 'u-1', ?, ?, 'iam.iot/User', '{"k": "v"}', 'succeeded', ?, ?, 'system:iam',
'system:iam')`, r.ID, r.At, r.Tenant, r.At, null(r.ActorTenant), r.Action, null(r.SourceID), null(r.OriginTenant)).Error
	}))
	return r.ID
}

// auditQITNames 返回审计日志的资源名。
func auditQITNames(logs []*iamv1.AuditLog) []string {
	out := make([]string, len(logs))
	for i, l := range logs {
		out[i] = l.GetName()
	}
	return out
}

// auditQITCode 返回 gRPC 调用的错误类别（成功为 OK）。
func auditQITCode(err error) errorx.Code {
	if err == nil {
		return errorx.CodeOK
	}
	return roleITCode(err)
}

// auditQITAssertField 断言错误为 INVALID_ARGUMENT 且 metadata 含 field。
func auditQITAssertField(t *testing.T, err error, field string) {
	t.Helper()
	require.Error(t, err)
	got := grpcx.FromError(err)
	assert.Equal(t, errorx.CodeInvalidArgument, got.Code())
	assert.Contains(t, got.Metadata(), field)
}

// TestAuditQueryWiring 覆盖 AuditService 的装配：鉴权矩阵、租户隔离与代租户、平台副本过滤、分页令牌、时间窗口与
// Get 的 NOT_FOUND。审计行以 SQL 直接写入，登录日志由真实登录产生。
func TestAuditQueryWiring(t *testing.T) {
	e := authITServer(t, nil)
	f := newAuthITFixture(t, e, "", nil)
	tenant := f.tenant
	other := e.db.CreateTenant(t, testutil.TenantSpec{})
	platform := biz.PlatformTenantID
	e.db.CreateTenant(t, testutil.TenantSpec{ID: platform, Code: biz.PlatformTenantCode, Plan: "platform", Platform: true})
	// 角色权限取自内置模板（审计员两类日志都可读，安全管理员只可读登录日志，只读用户都不可读）。
	logPerms := []string{"iam:auditLog:read", "iam:loginLog:read"}
	deptSeedRole(t, e, tenant, "tenant_auditor", logPerms...)
	deptSeedRole(t, e, tenant, "tenant_security_admin", "iam:loginLog:read", "iam:session:*")
	deptSeedRole(t, e, tenant, "tenant_viewer", "iam:user:read")
	deptSeedRole(t, e, other, "tenant_auditor", logPerms...)
	deptSeedRole(t, e, platform, "platform_auditor", logPerms...)

	now := time.Now().UTC().Truncate(time.Millisecond)
	deleted := auditQITInsert(t, e, auditQITRow{Tenant: tenant, At: now.Add(-3 * time.Minute), Action: "deleted"})
	auditQITInsert(t, e, auditQITRow{Tenant: tenant, At: now.Add(-2 * time.Minute)})
	auditQITInsert(t, e, auditQITRow{Tenant: tenant, At: now.Add(-2 * time.Minute)})
	src := auditQITInsert(t, e, auditQITRow{Tenant: tenant, ActorTenant: platform, At: now.Add(-time.Minute)})
	mirror := auditQITInsert(t, e, auditQITRow{
		Tenant: platform, ActorTenant: platform, SourceID: src, OriginTenant: tenant, At: now.Add(-time.Minute),
	})
	platformOwn := auditQITInsert(t, e, auditQITRow{Tenant: platform, ActorTenant: platform, At: now.Add(-time.Minute)})
	inOther := auditQITInsert(t, e, auditQITRow{Tenant: other, At: now.Add(-time.Minute)})

	// 登录日志：一次成功、一次口令错误。
	uid := f.user(t, "alice", nil)
	loginCtx := authITCtx(t, e, authITNewIP())
	_, err := f.login(loginCtx, "alice", authITPassword)
	require.NoError(t, err)
	_, err = f.login(loginCtx, "alice", "wrong-password")
	require.Error(t, err)

	c := iamv1.NewAuditServiceClient(e.conn)
	listAudit := c.ListAuditLogs
	// 各主体的令牌（在外层测试中签发）。
	auditor := roleITToken(t, e, principal.TypeUser, tenant, "tenant_auditor")
	// 用真实登录生成的资源名验证详情鉴权，避免不存在的目标掩盖跨租户问题。
	ownLogins, err := c.ListLoginLogs(auditor, &iamv1.ListLoginLogsRequest{Filter: "user = users/" + uid.String()})
	require.NoError(t, err)
	require.Len(t, ownLogins.GetLoginLogs(), 2)
	login := &iamv1.GetLoginLogRequest{Name: ownLogins.GetLoginLogs()[1].GetName()}
	padm := roleITPadm(t, e, tenant)
	padmOther := roleITPadm(t, e, other)
	otherAuditor := roleITToken(t, e, principal.TypeUser, other, "tenant_auditor")
	platformAuditor := roleITToken(t, e, principal.TypeUser, platform, "platform_auditor")
	// 租户审计员与 padm 代租户读到相同的结果。
	tenantReaders := []struct {
		name string
		ctx  context.Context
	}{{"租户审计员", auditor}, {"padm 代租户", padm}}
	cases := []struct {
		name         string
		ctx          context.Context
		audit, login errorx.Code
	}{
		{"租户审计员", auditor, errorx.CodeOK, errorx.CodeOK},
		{
			"安全管理员只可读登录日志", roleITToken(t, e, principal.TypeUser, tenant, "tenant_security_admin"),
			errorx.CodePermissionDenied, errorx.CodeOK,
		},
		{
			"无日志权限的用户", roleITToken(t, e, principal.TypeUser, tenant, "tenant_viewer"),
			errorx.CodePermissionDenied, errorx.CodePermissionDenied,
		},
		{"APP 主体", roleITToken(t, e, principal.TypeApp, tenant, "tenant_auditor"), errorx.CodeOK, errorx.CodeOK},
		{"SERVICE 主体", withToken(e.apigw.token(t, &principal.Principal{
			Type: principal.TypeService, ID: "apigw", TenantID: tenant.String(),
		})), errorx.CodePermissionDenied, errorx.CodePermissionDenied},
		{"未认证", context.Background(), errorx.CodeUnauthenticated, errorx.CodeUnauthenticated},
		{"padm 代租户", padm, errorx.CodeOK, errorx.CodeOK},
	}

	t.Run("鉴权矩阵", func(t *testing.T) {
		for _, tc := range cases {
			_, err := listAudit(tc.ctx, &iamv1.ListAuditLogsRequest{})
			assert.Equal(t, tc.audit, auditQITCode(err), "%s ListAuditLogs: %v", tc.name, err)
			_, err = c.GetAuditLog(tc.ctx, &iamv1.GetAuditLogRequest{Name: "auditLogs/" + deleted.String()})
			assert.Equal(t, tc.audit, auditQITCode(err), "%s GetAuditLog: %v", tc.name, err)
			_, err = c.ListLoginLogs(tc.ctx, &iamv1.ListLoginLogsRequest{})
			assert.Equal(t, tc.login, auditQITCode(err), "%s ListLoginLogs: %v", tc.name, err)
			got, err := c.GetLoginLog(tc.ctx, login)
			assert.Equal(t, tc.login, auditQITCode(err), "%s GetLoginLog: %v", tc.name, err)
			if tc.login == errorx.CodeOK {
				assert.Equal(t, login.GetName(), got.GetName(), tc.name)
			} else {
				assert.Nil(t, got, tc.name)
			}
		}
	})

	t.Run("租户隔离与代租户", func(t *testing.T) {
		for _, r := range tenantReaders {
			resp, err := listAudit(r.ctx, &iamv1.ListAuditLogsRequest{}) //nolint:contextcheck // 按主体切换调用上下文
			require.NoError(t, err, r.name)
			require.Len(t, resp.GetAuditLogs(), 4)
			assert.Equal(t, "auditLogs/"+src.String(), resp.GetAuditLogs()[0].GetName(), "按发生时间倒序")
			assert.Equal(t, "auditLogs/"+deleted.String(), resp.GetAuditLogs()[3].GetName())
			for _, l := range resp.GetAuditLogs() {
				assert.Equal(t, "tenants/"+tenant.String(), l.GetTenant())
				assert.Empty(t, l.GetSourceAuditLog())
			}
			assert.Equal(t, "tenants/"+platform.String(), resp.GetAuditLogs()[0].GetActorTenant(), "跨租户操作")
		}
		resp, err := listAudit(otherAuditor, &iamv1.ListAuditLogsRequest{})
		require.NoError(t, err)
		assert.Equal(t, []string{"auditLogs/" + inOther.String()}, auditQITNames(resp.GetAuditLogs()))
		_, err = c.GetAuditLog(otherAuditor, &iamv1.GetAuditLogRequest{Name: "auditLogs/" + deleted.String()})
		assert.Equal(t, errorx.CodeNotFound, auditQITCode(err), "其他租户的记录不可见")
		logins, err := c.ListLoginLogs(otherAuditor, &iamv1.ListLoginLogsRequest{})
		require.NoError(t, err)
		assert.Empty(t, logins.GetLoginLogs())
		got, err := c.GetLoginLog(otherAuditor, login)
		assert.Equal(t, errorx.CodeNotFound, auditQITCode(err))
		assert.Nil(t, got)
	})

	t.Run("平台审计员按 tenant 过滤副本", func(t *testing.T) {
		pa := platformAuditor
		resp, err := listAudit(pa, &iamv1.ListAuditLogsRequest{Filter: `tenant = "tenants/` + tenant.String() + `"`})
		require.NoError(t, err)
		require.Len(t, resp.GetAuditLogs(), 1)
		m := resp.GetAuditLogs()[0]
		assert.Equal(t, "auditLogs/"+mirror.String(), m.GetName())
		assert.Equal(t, "tenants/"+tenant.String(), m.GetTenant())
		assert.Equal(t, "auditLogs/"+src.String(), m.GetSourceAuditLog())
		assert.Equal(t, "v", m.GetNewValue().GetFields()["k"].GetStringValue())

		// 平台租户 ID 固定，共享 NATS 上的审计消费者可能写入其他测试的平台审计，以下只断言包含关系。
		resp, err = listAudit(pa, &iamv1.ListAuditLogsRequest{Filter: "tenant = tenants/" + platform.String()})
		require.NoError(t, err)
		names := auditQITNames(resp.GetAuditLogs())
		assert.Contains(t, names, "auditLogs/"+platformOwn.String())
		assert.NotContains(t, names, "auditLogs/"+mirror.String(), "本租户过滤只匹配原记录")
		resp, err = listAudit(pa, &iamv1.ListAuditLogsRequest{})
		require.NoError(t, err)
		assert.Subset(t, auditQITNames(resp.GetAuditLogs()),
			[]string{"auditLogs/" + platformOwn.String(), "auditLogs/" + mirror.String()}, "平台租户的原记录与副本")
		got, err := c.GetAuditLog(pa, &iamv1.GetAuditLogRequest{Name: "auditLogs/" + mirror.String()})
		require.NoError(t, err)
		assert.Equal(t, "auditLogs/"+src.String(), got.GetSourceAuditLog())
	})

	t.Run("分页令牌与过滤", func(t *testing.T) {
		names := make([]string, 0, 4)
		req := &iamv1.ListAuditLogsRequest{PageSize: 3, Filter: "result = SUCCEEDED"}
		resp, err := listAudit(auditor, req)
		require.NoError(t, err)
		require.Len(t, resp.GetAuditLogs(), 3)
		names = append(names, auditQITNames(resp.GetAuditLogs())...)
		tok := resp.GetNextPageToken()
		require.NotEmpty(t, tok)

		// 令牌绑定过滤：完整枚举名与短名等价；其他过滤或被篡改的令牌为 field.page_token。
		resp, err = listAudit(auditor, &iamv1.ListAuditLogsRequest{
			PageSize: 3, Filter: "result = RESULT_SUCCEEDED", PageToken: tok,
		})
		require.NoError(t, err)
		names = append(names, auditQITNames(resp.GetAuditLogs())...)
		assert.Empty(t, resp.GetNextPageToken())
		assert.Len(t, names, 4)
		assert.ElementsMatch(t, names, uniqueStrings(names), "翻页不重复")

		_, err = listAudit(auditor, &iamv1.ListAuditLogsRequest{Filter: "action = deleted", PageToken: tok})
		auditQITAssertField(t, err, "field.page_token")
		_, err = listAudit(auditor, &iamv1.ListAuditLogsRequest{Filter: "result = SUCCEEDED", PageToken: tok + "x"})
		auditQITAssertField(t, err, "field.page_token")
		_, err = listAudit(padmOther, &iamv1.ListAuditLogsRequest{
			Filter: "result = SUCCEEDED", PageToken: tok,
		})
		auditQITAssertField(t, err, "field.page_token")

		resp, err = listAudit(auditor, &iamv1.ListAuditLogsRequest{Filter: `action = "deleted"`})
		require.NoError(t, err)
		assert.Equal(t, []string{"auditLogs/" + deleted.String()}, auditQITNames(resp.GetAuditLogs()))
	})

	t.Run("时间窗口", func(t *testing.T) {
		old := now.Add(-40 * 24 * time.Hour).Format(time.RFC3339)
		_, err := listAudit(auditor, &iamv1.ListAuditLogsRequest{Filter: `occur_time >= "` + old + `"`})
		auditQITAssertField(t, err, "field.filter")
		_, err = c.ListLoginLogs(auditor, &iamv1.ListLoginLogsRequest{Filter: `occur_time < "` + old + `" ` +
			`occur_time >= "` + now.Format(time.RFC3339) + `"`})
		auditQITAssertField(t, err, "field.filter")
		_, err = listAudit(auditor, &iamv1.ListAuditLogsRequest{Filter: `occur_time > "` + old + `"`})
		auditQITAssertField(t, err, "field.filter")
		resp, err := listAudit(auditor, &iamv1.ListAuditLogsRequest{
			Filter: `occur_time >= "` + now.Add(-150*time.Second).Format(time.RFC3339Nano) + `" AND occur_time < "` +
				now.Add(-90*time.Second).Format(time.RFC3339Nano) + `"`,
		})
		require.NoError(t, err)
		assert.Len(t, resp.GetAuditLogs(), 2, "只含 now − 2 分钟的两行")
		// 亚微秒边界：下界晚于 now − 2 分钟 900ns，不含该时刻的行；上界晚于 now − 1 分钟 900ns，含该时刻的行。
		subMicro := 900 * time.Nanosecond
		resp, err = listAudit(auditor, &iamv1.ListAuditLogsRequest{
			Filter: `occur_time >= "` + now.Add(-2*time.Minute+subMicro).Format(time.RFC3339Nano) +
				`" AND occur_time < "` + now.Add(-time.Minute+subMicro).Format(time.RFC3339Nano) + `"`,
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"auditLogs/" + src.String()}, auditQITNames(resp.GetAuditLogs()))
	})

	t.Run("登录日志", func(t *testing.T) {
		failed, ok := ownLogins.GetLoginLogs()[0], ownLogins.GetLoginLogs()[1]
		assert.Equal(t, iamv1.LoginLog_RESULT_FAILED, failed.GetResult())
		assert.Equal(t, "bad_credentials", failed.GetFailureReason())
		assert.Equal(t, iamv1.LoginLog_RESULT_SUCCEEDED, ok.GetResult())
		assert.Equal(t, iamv1.LoginLog_EVENT_LOGIN, ok.GetEvent())
		assert.Equal(t, "alice", ok.GetUsername())
		assert.Regexp(t, `^users/`+uid.String()+`/sessions/[0-9a-f-]{36}$`, ok.GetSession())
		assert.NotEmpty(t, ok.GetClientIp())

		got, err := c.GetLoginLog(auditor, &iamv1.GetLoginLogRequest{Name: ok.GetName()})
		require.NoError(t, err)
		assert.Equal(t, ok.GetSession(), got.GetSession())

		resp, err := c.ListLoginLogs(auditor, &iamv1.ListLoginLogsRequest{
			PageSize: 1, Filter: `username = "ALICE" result = FAILED event = EVENT_LOGIN`,
		})
		require.NoError(t, err)
		assert.Equal(t, []string{failed.GetName()}, []string{resp.GetLoginLogs()[0].GetName()})
		assert.Empty(t, resp.GetNextPageToken())

		resp, err = c.ListLoginLogs(auditor, &iamv1.ListLoginLogsRequest{PageSize: 1})
		require.NoError(t, err)
		require.NotEmpty(t, resp.GetNextPageToken())
		next, err := c.ListLoginLogs(auditor, &iamv1.ListLoginLogsRequest{PageSize: 1, PageToken: resp.GetNextPageToken()})
		require.NoError(t, err)
		assert.Equal(t, ok.GetName(), next.GetLoginLogs()[0].GetName())
		_, err = c.ListLoginLogs(auditor, &iamv1.ListLoginLogsRequest{
			Filter: "event = LOGOUT", PageToken: resp.GetNextPageToken(),
		})
		auditQITAssertField(t, err, "field.page_token")
	})

	t.Run("Get 的 NOT_FOUND", func(t *testing.T) {
		for _, name := range []string{
			"auditLogs/" + uuid.NewString(), "auditLogs/" + idgen.New().String(), "auditLogs/" + inOther.String(),
		} {
			_, err := c.GetAuditLog(auditor, &iamv1.GetAuditLogRequest{Name: name})
			assert.Equal(t, errorx.CodeNotFound, auditQITCode(err), name)
		}
		for _, name := range []string{"loginLogs/" + uuid.NewString(), "loginLogs/" + idgen.New().String()} {
			_, err := c.GetLoginLog(auditor, &iamv1.GetLoginLogRequest{Name: name})
			assert.Equal(t, errorx.CodeNotFound, auditQITCode(err), name)
		}
		_, err := c.GetAuditLog(auditor, &iamv1.GetAuditLogRequest{Name: "auditLogs/x"})
		assert.Equal(t, errorx.CodeInvalidArgument, auditQITCode(err), "格式由 protovalidate 拦截")
	})
}

// uniqueStrings 返回去重后的字符串（保持首次出现的顺序）。
func uniqueStrings(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}
