//go:build integration

package server

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// deptSeedRole 直接写入一个自定义角色及其权限（绕过 RoleService，只为构造调用方的权限），返回角色 ID。
func deptSeedRole(t *testing.T, e *testEnv, tenantID uuid.UUID, code string, perms ...string) uuid.UUID {
	t.Helper()
	roleID := uuid.Must(uuid.NewV7())
	ctx := db.WithTenant(context.Background(), tenantID.String())
	err := e.db.App.InTx(ctx, func(ctx context.Context) error {
		conn := e.db.App.Conn(ctx)
		if err := conn.Exec(`INSERT INTO role (id, tenant_id, code, display_name, data_scope, created_by, updated_by)
VALUES (?, ?, ?, ?, 'all', 'system:test', 'system:test')`, roleID, tenantID, code, code).Error; err != nil {
			return err
		}
		for _, p := range perms {
			if err := conn.Exec(`INSERT INTO role_permission (id, tenant_id, role_id, permission, created_by, updated_by)
VALUES (?, ?, ?, ?, 'system:test', 'system:test')`, uuid.Must(uuid.NewV7()), tenantID, roleID, p).Error; err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)
	return roleID
}

// deptSeedUser 直接写入一个不属于任何部门的用户（绕过 UserService），deleted 为真时写为已删除，返回资源名。
func deptSeedUser(t *testing.T, e *testEnv, tenantID uuid.UUID, deleted bool) string {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	ctx := db.WithTenant(context.Background(), tenantID.String())
	err := e.db.App.InTx(ctx, func(ctx context.Context) error {
		return e.db.App.Conn(ctx).Exec(`INSERT INTO iam_user (id, tenant_id, username, password_hash, password_updated_at,
created_by, updated_by, deleted_at) VALUES (?, ?, ?, 'h', now(), 'system:test', 'system:test',
CASE WHEN ? THEN now() END)`, id, tenantID, "u"+id.String()[24:], deleted).Error
	})
	require.NoError(t, err)
	return "users/" + id.String()
}

// deptUserCtx 返回经 apigw 签发的用户主体令牌的出站 context。
func deptUserCtx(t *testing.T, e *testEnv, tenantID uuid.UUID, ds principal.DataScope, orgs []string,
	roles ...string,
) context.Context {
	t.Helper()
	return withToken(e.apigw.token(t, &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: tenantID.String(), Roles: roles, DataScope: ds,
		OrgIDs: orgs,
	}))
}

// deptOutboxRow 是 mq_outbox 中的一条记录。
type deptOutboxRow struct {
	Subject string
	Payload []byte
}

// deptOutbox 返回租户在 mq_outbox 中的全部记录（按写入顺序）。
func deptOutbox(t *testing.T, e *testEnv, tenantID uuid.UUID) []deptOutboxRow {
	t.Helper()
	var rows []deptOutboxRow
	err := e.db.App.Conn(context.Background()).
		Raw("SELECT subject, payload FROM mq_outbox WHERE tenant_id = ? ORDER BY id", tenantID).Scan(&rows).Error
	require.NoError(t, err)
	return rows
}

func deptReason(err error) string { return errorx.ReasonOf(grpcx.FromError(err)) }

func deptCode(err error) errorx.Code { return errorx.CodeOf(grpcx.FromError(err)) }

func TestDepartmentServiceIntegration(t *testing.T) {
	e := startServer(t)
	tenant := e.db.CreateTenant(t, testutil.TenantSpec{})
	other := e.db.CreateTenant(t, testutil.TenantSpec{})
	deptSeedRole(t, e, tenant, "dept_admin", "iam:department:*")
	readerRoleID := deptSeedRole(t, e, tenant, "dept_reader", "iam:department:read")
	deptSeedRole(t, e, tenant, "user_reader", "iam:user:read")
	deptSeedRole(t, e, other, "dept_admin", "iam:department:*")
	leader := deptSeedUser(t, e, tenant, false)
	deletedUser := deptSeedUser(t, e, tenant, true)
	foreignUser := deptSeedUser(t, e, other, false)

	client := iamv1.NewDepartmentServiceClient(e.conn)
	admin := deptUserCtx(t, e, tenant, principal.ScopeAll, nil, "dept_admin")

	// 创建：根部门与两个下级（测试部门指定负责人）。
	root, err := client.CreateDepartment(admin, &iamv1.CreateDepartmentRequest{
		Department: &iamv1.Department{DisplayName: "总部"}, RequestId: uuid.NewString(),
	})
	require.NoError(t, err)
	assert.Equal(t, int32(1), root.GetDepth())
	rd, err := client.CreateDepartment(admin, &iamv1.CreateDepartmentRequest{
		Department: &iamv1.Department{Parent: root.GetName(), DisplayName: "研发", SortOrder: 1},
	})
	require.NoError(t, err)
	qa, err := client.CreateDepartment(admin, &iamv1.CreateDepartmentRequest{
		Department: &iamv1.Department{Parent: root.GetName(), DisplayName: "测试", SortOrder: 2, Leader: leader},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{root.GetName()}, qa.GetAncestors())
	assert.Equal(t, leader, qa.GetLeader())
	_, err = client.CreateDepartment(admin, &iamv1.CreateDepartmentRequest{
		Department: &iamv1.Department{Parent: root.GetName(), DisplayName: "研发"},
	})
	assert.Equal(t, "DEPARTMENT_NAME_DUPLICATED", deptReason(err))
	// 负责人引用协议：另一租户的用户、已删除的用户都按不存在处理。
	for _, bad := range []string{foreignUser, deletedUser} {
		_, err = client.CreateDepartment(admin, &iamv1.CreateDepartmentRequest{
			Department: &iamv1.Department{Parent: root.GetName(), DisplayName: "运维", Leader: bad},
		})
		assert.Equal(t, "USER_NOT_FOUND", deptReason(err), bad)
	}

	// 读取与列表。
	got, err := client.GetDepartment(admin, &iamv1.GetDepartmentRequest{Name: rd.GetName()})
	require.NoError(t, err)
	assert.Equal(t, "研发", got.GetDisplayName())
	list, err := client.ListDepartments(admin, &iamv1.ListDepartmentsRequest{
		Filter: `parent = "` + root.GetName() + `"`, PageSize: 1,
	})
	require.NoError(t, err)
	assert.Equal(t, int32(2), list.GetTotalSize())
	require.Len(t, list.GetDepartments(), 1)
	assert.Equal(t, rd.GetName(), list.GetDepartments()[0].GetName(), "默认按 depth, sort_order 排序")
	next, err := client.ListDepartments(admin, &iamv1.ListDepartmentsRequest{
		Filter: `parent = "` + root.GetName() + `"`, PageSize: 1, PageToken: list.GetNextPageToken(),
	})
	require.NoError(t, err)
	assert.Equal(t, qa.GetName(), next.GetDepartments()[0].GetName())

	// 更新：etag 乐观锁；只带负责人的 PATCH 按负责人引用协议校验。
	upd, err := client.UpdateDepartment(admin, &iamv1.UpdateDepartmentRequest{
		Department: &iamv1.Department{Name: rd.GetName(), DisplayName: "研发中心", Etag: rd.GetEtag()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	})
	require.NoError(t, err)
	assert.NotEqual(t, rd.GetEtag(), upd.GetEtag())
	_, err = client.UpdateDepartment(admin, &iamv1.UpdateDepartmentRequest{
		Department: &iamv1.Department{Name: rd.GetName(), SortOrder: 9, Etag: rd.GetEtag()},
	})
	assert.Equal(t, errorx.CodeAborted, deptCode(err))
	for _, bad := range []string{foreignUser, deletedUser} {
		_, err = client.UpdateDepartment(admin, &iamv1.UpdateDepartmentRequest{
			Department: &iamv1.Department{Name: rd.GetName(), Leader: bad},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"leader"}},
		})
		assert.Equal(t, "USER_NOT_FOUND", deptReason(err), bad)
	}
	rdNow, err := client.UpdateDepartment(admin, &iamv1.UpdateDepartmentRequest{
		Department: &iamv1.Department{Name: rd.GetName(), Leader: leader, Etag: upd.GetEtag()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"leader"}},
	})
	require.NoError(t, err)
	assert.Equal(t, leader, rdNow.GetLeader())
	assert.Equal(t, "研发中心", rdNow.GetDisplayName())

	// 移动：测试 → 研发中心之下；不能移到自身下级之下。
	mv, err := client.MoveDepartment(admin, &iamv1.MoveDepartmentRequest{Name: qa.GetName(), Parent: rd.GetName()})
	require.NoError(t, err)
	assert.Equal(t, []string{root.GetName(), rd.GetName()}, mv.GetAncestors())
	assert.Equal(t, int32(3), mv.GetDepth())
	_, err = client.MoveDepartment(admin, &iamv1.MoveDepartmentRequest{Name: rd.GetName(), Parent: qa.GetName()})
	assert.Equal(t, "DEPARTMENT_TREE_INVALID", deptReason(err))

	// 展开：服务主体在同一快照中读取子树与 org_tree_version。
	internal := iamv1.NewInternalServiceClient(e.conn)
	device := withToken(e.device.token(t, &principal.Principal{Type: principal.TypeService, ID: "device"}))
	rdID := rd.GetName()[len("departments/"):]
	exp, err := internal.ExpandDepartments(device, &iamv1.ExpandDepartmentsRequest{
		TenantId: tenant.String(), DepartmentIds: []string{rdID},
	})
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{rdID, mv.GetName()[len("departments/"):]}, exp.GetDepartmentIds())
	assert.Equal(t, int64(5), exp.GetOrgTreeVersion(), "3 次创建 + 1 次移动")
	rogue := withToken(e.rogue.token(t, &principal.Principal{Type: principal.TypeService, ID: "rogue"}))
	_, err = internal.ExpandDepartments(rogue, &iamv1.ExpandDepartmentsRequest{
		TenantId: tenant.String(), DepartmentIds: []string{rdID},
	})
	assert.Equal(t, errorx.CodePermissionDenied, deptCode(err))

	// 越权调用（鉴权拒绝与 BOLA）之前的快照：之后逐个核对没有被修改。
	snapshots := make([]*iamv1.Department, 0, 3)
	for _, d := range []*iamv1.Department{root, rd, mv} {
		s, err := client.GetDepartment(admin, &iamv1.GetDepartmentRequest{Name: d.GetName()})
		require.NoError(t, err)
		snapshots = append(snapshots, s)
	}

	// 鉴权：匿名、缺权限码、APP 只能读、SERVICE 被拒。
	_, err = client.GetDepartment(context.Background(), &iamv1.GetDepartmentRequest{Name: rd.GetName()})
	assert.Equal(t, errorx.CodeUnauthenticated, deptCode(err))
	userReader := deptUserCtx(t, e, tenant, principal.ScopeAll, nil, "user_reader")
	_, err = client.GetDepartment(userReader, &iamv1.GetDepartmentRequest{Name: rd.GetName()})
	assert.Equal(t, errorx.CodePermissionDenied, deptCode(err))
	deniedList, err := client.ListDepartments(userReader, &iamv1.ListDepartmentsRequest{})
	assert.Equal(t, errorx.CodePermissionDenied, deptCode(err))
	assert.Nil(t, deniedList)
	reader := deptUserCtx(t, e, tenant, principal.ScopeAll, nil, "dept_reader")
	_, err = client.GetDepartment(reader, &iamv1.GetDepartmentRequest{Name: rd.GetName()})
	require.NoError(t, err)
	app := withToken(e.apigw.token(t, &principal.Principal{
		Type: principal.TypeApp, ID: uuid.NewString(), TenantID: tenant.String(), Roles: []string{"dept_admin"},
		Scopes: []string{"iam:department:*"}, DataScope: principal.ScopeAll,
	}))
	appList, err := client.ListDepartments(app, &iamv1.ListDepartmentsRequest{})
	require.NoError(t, err)
	assert.Equal(t, int32(3), appList.GetTotalSize())
	_, err = client.GetDepartment(app, &iamv1.GetDepartmentRequest{Name: rd.GetName()})
	require.NoError(t, err)
	gw := withToken(e.apigw.token(t, &principal.Principal{Type: principal.TypeService, ID: "apigw"}))
	_, err = client.GetDepartment(gw, &iamv1.GetDepartmentRequest{Name: rd.GetName()})
	assert.Equal(t, errorx.CodePermissionDenied, deptCode(err))
	_, err = client.ListDepartments(gw, &iamv1.ListDepartmentsRequest{})
	assert.Equal(t, errorx.CodePermissionDenied, deptCode(err))
	for name, ctx := range map[string]context.Context{"reader": reader, "app": app, "service": gw} {
		_, err = client.CreateDepartment(ctx, &iamv1.CreateDepartmentRequest{Department: &iamv1.Department{DisplayName: "x"}})
		assert.Equal(t, errorx.CodePermissionDenied, deptCode(err), name)
		_, err = client.UpdateDepartment(ctx, &iamv1.UpdateDepartmentRequest{
			Department: &iamv1.Department{Name: rd.GetName(), DisplayName: "x"},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
		})
		assert.Equal(t, errorx.CodePermissionDenied, deptCode(err), name)
		_, err = client.DeleteDepartment(ctx, &iamv1.DeleteDepartmentRequest{Name: mv.GetName()})
		assert.Equal(t, errorx.CodePermissionDenied, deptCode(err), name)
		_, err = client.MoveDepartment(ctx, &iamv1.MoveDepartmentRequest{Name: mv.GetName()})
		assert.Equal(t, errorx.CodePermissionDenied, deptCode(err), name)
	}

	// BOLA：另一租户与数据范围外的部门一律 NOT_FOUND。
	stranger := deptUserCtx(t, e, other, principal.ScopeAll, nil, "dept_admin")
	_, err = client.CreateDepartment(stranger, &iamv1.CreateDepartmentRequest{
		Department: &iamv1.Department{Parent: root.GetName(), DisplayName: "跨租户子部门"},
	})
	assert.Equal(t, errorx.CodeNotFound, deptCode(err))
	assert.Equal(t, "DEPARTMENT_NOT_FOUND", deptReason(err))
	_, err = client.GetDepartment(stranger, &iamv1.GetDepartmentRequest{Name: rd.GetName()})
	assert.Equal(t, "DEPARTMENT_NOT_FOUND", deptReason(err))
	_, err = client.UpdateDepartment(stranger, &iamv1.UpdateDepartmentRequest{
		Department: &iamv1.Department{Name: rd.GetName(), DisplayName: "x"},
	})
	assert.Equal(t, "DEPARTMENT_NOT_FOUND", deptReason(err))
	_, err = client.DeleteDepartment(stranger, &iamv1.DeleteDepartmentRequest{Name: mv.GetName()})
	assert.Equal(t, "DEPARTMENT_NOT_FOUND", deptReason(err))
	_, err = client.MoveDepartment(stranger, &iamv1.MoveDepartmentRequest{Name: mv.GetName(), Parent: root.GetName()})
	assert.Equal(t, "DEPARTMENT_NOT_FOUND", deptReason(err))
	_, err = client.MoveDepartment(stranger, &iamv1.MoveDepartmentRequest{Name: mv.GetName()})
	assert.Equal(t, "DEPARTMENT_NOT_FOUND", deptReason(err))
	strangerList, err := client.ListDepartments(stranger, &iamv1.ListDepartmentsRequest{})
	require.NoError(t, err)
	assert.Zero(t, strangerList.GetTotalSize())
	scoped := deptUserCtx(t, e, tenant, principal.ScopeOrgAndBelow, []string{rdID}, "dept_admin")
	_, err = client.GetDepartment(scoped, &iamv1.GetDepartmentRequest{Name: root.GetName()})
	assert.Equal(t, "DEPARTMENT_NOT_FOUND", deptReason(err))
	_, err = client.GetDepartment(scoped, &iamv1.GetDepartmentRequest{Name: mv.GetName()})
	require.NoError(t, err, "本部门及下级可见")
	_, err = client.MoveDepartment(scoped, &iamv1.MoveDepartmentRequest{Name: mv.GetName()})
	assert.Equal(t, "PERMISSION_NOT_GRANTABLE", deptReason(err), "移为根部门要求 ALL")
	for _, s := range snapshots {
		now, err := client.GetDepartment(admin, &iamv1.GetDepartmentRequest{Name: s.GetName()})
		require.NoError(t, err)
		assert.True(t, proto.Equal(s, now), "越权调用不应修改部门 %s：\nwant %v\ngot  %v", s.GetName(), s, now)
	}

	// 删除：有下级不能删；叶子部门可删，之后不可见；角色自定义数据范围中的引用随之移除并递增权限版本。
	_, err = client.DeleteDepartment(admin, &iamv1.DeleteDepartmentRequest{Name: rd.GetName()})
	assert.Equal(t, "DEPARTMENT_NOT_EMPTY", deptReason(err))
	tctx := db.WithTenant(context.Background(), tenant.String())
	require.NoError(t, e.db.App.InTx(tctx, func(ctx context.Context) error {
		return e.db.App.Conn(ctx).Exec(`INSERT INTO role_department (id, tenant_id, role_id, department_id, created_by,
updated_by) VALUES (?, ?, ?, ?, 'system:test', 'system:test')`,
			uuid.Must(uuid.NewV7()), tenant, readerRoleID, mv.GetName()[len("departments/"):]).Error
	}))
	_, err = client.DeleteDepartment(admin, &iamv1.DeleteDepartmentRequest{Name: mv.GetName(), Etag: mv.GetEtag()})
	require.NoError(t, err)
	_, err = client.GetDepartment(admin, &iamv1.GetDepartmentRequest{Name: mv.GetName()})
	assert.Equal(t, "DEPARTMENT_NOT_FOUND", deptReason(err))
	var refs, roleRevision int64
	require.NoError(t, e.db.App.InTx(tctx, func(ctx context.Context) error {
		if err := e.db.App.Conn(ctx).Raw("SELECT count(*) FROM role_department").Scan(&refs).Error; err != nil {
			return err
		}
		return e.db.App.Conn(ctx).Raw("SELECT revision FROM role WHERE id = ?", readerRoleID).Scan(&roleRevision).Error
	}))
	assert.Zero(t, refs)
	assert.Equal(t, int64(2), roleRevision, "受影响角色的 etag 随之变化")

	// 事件与审计与业务数据同事务写入 outbox：失败的调用不留记录；级联修改的角色单独一条审计。
	rows := deptOutbox(t, e, tenant)
	count := func(s string) int {
		n := 0
		for _, r := range rows {
			if r.Subject == s {
				n++
			}
		}
		return n
	}
	assert.Equal(t, 3, count("audit.iam.department.created"))
	assert.Equal(t, 2, count("audit.iam.department.updated"))
	assert.Equal(t, 1, count("audit.iam.department.moved"))
	assert.Equal(t, 1, count("audit.iam.department.deleted"))
	assert.Equal(t, 1, count("audit.iam.role.updated"))
	assert.Equal(t, 1, count("dom.iam.department.deleted"))
	assert.Equal(t, 6, count("dom.iam.permission.changed"),
		"创建、移动、删除各递增一次部门树版本，删除另因角色数据范围缩小递增一次权限版本")
	for _, r := range rows {
		if r.Subject != "audit.iam.role.updated" {
			continue
		}
		rec := &eventv1.AuditRecord{}
		require.NoError(t, proto.Unmarshal(r.Payload, rec))
		assert.Equal(t, "roles/"+readerRoleID.String(), rec.GetResourceName())
		assert.Equal(t, "iam.iot/Role", rec.GetResourceType())
		assert.Equal(t, []string{"custom_departments", "etag"}, rec.GetChangedFields())
		assert.Equal(t, []any{mv.GetName()}, rec.GetOldValue().AsMap()["custom_departments"])
		assert.NotContains(t, rec.GetNewValue().AsMap(), "custom_departments")
		assert.Equal(t, `"2"`, rec.GetNewValue().AsMap()["etag"])
	}
	assert.Empty(t, deptOutbox(t, e, other))
}
