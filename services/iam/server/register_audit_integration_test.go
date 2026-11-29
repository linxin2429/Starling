//go:build integration

package server

import (
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/common/v1"
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/audit"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/testutil"
)

// TestAuditEndToEnd 覆盖审计的完整链路：gRPC 业务操作写 outbox → relay 发布到 AUDIT → iam-audit 消费落库 →
// AuditService 查询；padm 代租户操作时，目标租户可查原记录，平台审计员按 tenant 过滤可查指向原记录的副本。
func TestAuditEndToEnd(t *testing.T) {
	e := startAuditServer(t)
	tenant := e.db.CreateTenant(t, testutil.TenantSpec{})
	platform := biz.PlatformTenantID
	e.db.CreateTenant(t, testutil.TenantSpec{ID: platform, Code: biz.PlatformTenantCode, Plan: "platform", Platform: true})
	logPerms := []string{"iam:auditLog:read", "iam:loginLog:read"}
	deptSeedRole(t, e.testEnv, tenant, "dept_admin", "iam:department:*")
	deptSeedRole(t, e.testEnv, tenant, "tenant_auditor", logPerms...)
	deptSeedRole(t, e.testEnv, platform, "platform_auditor", logPerms...)

	depts := iamv1.NewDepartmentServiceClient(e.conn)
	logs := iamv1.NewAuditServiceClient(e.conn)
	auditor := roleITToken(t, e.testEnv, principal.TypeUser, tenant, "tenant_auditor")
	platformAuditor := roleITToken(t, e.testEnv, principal.TypeUser, platform, "platform_auditor")
	admin := deptUserCtx(t, e.testEnv, tenant, principal.ScopeAll, nil, "dept_admin")
	padm := roleITPadm(t, e.testEnv, tenant)

	// waitLog 轮询 ListAuditLogs 直到过滤结果恰为一条，返回该条。
	waitLog := func(ctx context.Context, filter string) *iamv1.AuditLog {
		t.Helper()
		var (
			got []*iamv1.AuditLog
			err error
		)
		require.Eventually(t, func() bool {
			var resp *iamv1.ListAuditLogsResponse
			resp, err = logs.ListAuditLogs(ctx, &iamv1.ListAuditLogsRequest{Filter: filter})
			got = resp.GetAuditLogs()
			return err != nil || len(got) > 0
		}, auditITWait, 100*time.Millisecond, "审计应经 outbox、AUDIT 流与消费者落库：%s", filter)
		require.NoError(t, err)
		require.Len(t, got, 1, filter)
		return got[0]
	}

	t.Run("租户用户操作", func(t *testing.T) {
		dept, err := depts.CreateDepartment(admin, &iamv1.CreateDepartmentRequest{
			Department: &iamv1.Department{DisplayName: "总部"},
		})
		require.NoError(t, err)

		l := waitLog(auditor, `resource_name = "`+dept.GetName()+`"`)
		assert.Equal(t, "iam", l.GetSource())
		assert.Equal(t, "created", l.GetAction())
		assert.Equal(t, "iam.iot/Department", l.GetResourceType())
		assert.Equal(t, commonv1.PrincipalType_PRINCIPAL_TYPE_USER, l.GetActorType())
		assert.Equal(t, "tenants/"+tenant.String(), l.GetTenant())
		assert.Equal(t, "tenants/"+tenant.String(), l.GetActorTenant())
		assert.Equal(t, iamv1.AuditLog_RESULT_SUCCEEDED, l.GetResult())
		assert.Contains(t, slices.Collect(maps.Values(l.GetNewValue().AsMap())), any("总部"), "新值为部门的 API 表示")
		assert.Empty(t, l.GetSourceAuditLog())

		got, err := logs.GetAuditLog(auditor, &iamv1.GetAuditLogRequest{Name: l.GetName()})
		require.NoError(t, err)
		assert.Equal(t, l.GetName(), got.GetName())
		assert.Equal(t, dept.GetName(), got.GetResourceName())

		// 租户用户的操作不产生平台副本。
		resp, err := logs.ListAuditLogs(platformAuditor, &iamv1.ListAuditLogsRequest{
			Filter: `tenant = "tenants/` + tenant.String() + `" resource_name = "` + dept.GetName() + `"`,
		})
		require.NoError(t, err)
		assert.Empty(t, resp.GetAuditLogs())
	})

	t.Run("padm 代租户操作", func(t *testing.T) {
		dept, err := depts.CreateDepartment(padm, &iamv1.CreateDepartmentRequest{
			Department: &iamv1.Department{DisplayName: "平台代建"},
		})
		require.NoError(t, err)

		// 目标租户查到原记录，操作者租户为平台租户。
		orig := waitLog(auditor, `resource_name = "`+dept.GetName()+`"`)
		assert.Equal(t, "tenants/"+tenant.String(), orig.GetTenant())
		assert.Equal(t, "tenants/"+platform.String(), orig.GetActorTenant())
		assert.Empty(t, orig.GetSourceAuditLog())

		// 平台审计员按 tenant 过滤查到副本，副本指向原记录。
		mirror := waitLog(platformAuditor, `tenant = "tenants/`+tenant.String()+`" resource_name = "`+dept.GetName()+`"`)
		origID := uuid.MustParse(orig.GetName()[len("auditLogs/"):])
		assert.Equal(t, "auditLogs/"+audit.MirrorID(origID, platform).String(), mirror.GetName())
		assert.Equal(t, orig.GetName(), mirror.GetSourceAuditLog())
		assert.Equal(t, "tenants/"+tenant.String(), mirror.GetTenant(), "副本的 tenant 为原记录所属租户")
		assert.Equal(t, orig.GetAction(), mirror.GetAction())
		assert.Equal(t, orig.GetActorId(), mirror.GetActorId())
		assert.Equal(t, orig.GetNewValue().AsMap(), mirror.GetNewValue().AsMap())

		got, err := logs.GetAuditLog(platformAuditor, &iamv1.GetAuditLogRequest{Name: mirror.GetName()})
		require.NoError(t, err)
		assert.Equal(t, orig.GetName(), got.GetSourceAuditLog())
		// 副本只在平台租户：目标租户读不到副本，平台审计员也不能直接读目标租户的原记录。
		_, err = logs.GetAuditLog(auditor, &iamv1.GetAuditLogRequest{Name: mirror.GetName()})
		assert.Equal(t, errorx.CodeNotFound, auditQITCode(err))
		_, err = logs.GetAuditLog(platformAuditor, &iamv1.GetAuditLogRequest{Name: orig.GetName()})
		assert.Equal(t, errorx.CodeNotFound, auditQITCode(err))
	})
}
