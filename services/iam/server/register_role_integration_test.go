//go:build integration

package server

import (
	"context"
	"encoding/hex"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// roleITCode 返回 gRPC 错误的类别。
func roleITCode(err error) errorx.Code { return errorx.CodeOf(grpcx.FromError(err)) }

// roleITAssertErr 断言 gRPC 错误的 reason 与 metadata（want 为 biz 哨兵错误；md 只比较给出的键）。
func roleITAssertErr(t *testing.T, err, want error, md map[string]string) {
	t.Helper()
	require.Error(t, err)
	got := grpcx.FromError(err)
	assert.Equal(t, errorx.CodeOf(want), got.Code())
	assert.Equal(t, errorx.ReasonOf(want), got.Reason())
	for k, v := range md {
		assert.Equal(t, v, got.Metadata()[k], k)
	}
}

// roleITInsertBuiltin 直接写入一个引用平台模板的内置角色（租户开通流程由其他任务实现）。
func roleITInsertBuiltin(t *testing.T, e *testEnv, tenant uuid.UUID, template string) {
	t.Helper()
	ctx := db.WithTenant(context.Background(), tenant.String())
	err := e.db.App.InTx(ctx, func(ctx context.Context) error {
		return e.db.App.Conn(ctx).Exec(`INSERT INTO role (id, tenant_id, code, display_name, template_code, data_scope,
created_by, updated_by) VALUES (?, ?, ?, ?, ?, 'all', 'system:test', 'system:test')`,
			uuid.Must(uuid.NewV7()), tenant, template, template, template).Error
	})
	require.NoError(t, err)
}

// roleITPadm 返回平台超级管理员代租户的令牌（authz 旁路，用于准备数据）。
func roleITPadm(t *testing.T, e *testEnv, tenant uuid.UUID) context.Context {
	t.Helper()
	return withToken(e.apigw.token(t, &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: tenant.String(),
		HomeTenantID: biz.PlatformTenantID.String(), PlatformAdmin: true, DataScope: principal.ScopeAll,
	}))
}

// roleITToken 返回指定类型、持有角色 roles 的主体令牌（pv = 0，不做版本比较；应用的 scopes 为 *，不收窄）。
func roleITToken(t *testing.T, e *testEnv, typ principal.Type, tenant uuid.UUID, roles ...string) context.Context {
	t.Helper()
	p := &principal.Principal{
		Type: typ, ID: uuid.NewString(), TenantID: tenant.String(), Roles: roles, DataScope: principal.ScopeAll,
	}
	if typ == principal.TypeApp {
		p.Scopes = []string{"*"}
	}
	return withToken(e.apigw.token(t, p))
}

// roleITInsertDepartment 直接写入一个根部门（部门服务由其他任务实现）。
func roleITInsertDepartment(t *testing.T, e *testEnv, tenant uuid.UUID, name string) uuid.UUID {
	t.Helper()
	id := uuid.Must(uuid.NewV7())
	ctx := db.WithTenant(context.Background(), tenant.String())
	err := e.db.App.InTx(ctx, func(ctx context.Context) error {
		return e.db.App.Conn(ctx).Exec(`INSERT INTO department (id, tenant_id, display_name, path, depth, created_by,
updated_by) VALUES (?, ?, ?, ?, 1, 'system:test', 'system:test')`, id, tenant, name, "/"+hex.EncodeToString(id[:])+"/").
			Error
	})
	require.NoError(t, err)
	return id
}

// roleITBind 直接写入一条角色绑定（使角色处于使用中）。
func roleITBind(t *testing.T, e *testEnv, tenant, roleID uuid.UUID) {
	t.Helper()
	ctx := db.WithTenant(context.Background(), tenant.String())
	err := e.db.App.InTx(ctx, func(ctx context.Context) error {
		return e.db.App.Conn(ctx).Exec(`INSERT INTO role_binding (id, tenant_id, subject_type, subject_id, role_id,
created_by, updated_by) VALUES (?, ?, 'user', ?, ?, 'system:test', 'system:test')`,
			uuid.Must(uuid.NewV7()), tenant, uuid.Must(uuid.NewV7()), roleID).Error
	})
	require.NoError(t, err)
}

// roleITClearDepartments 删除角色的全部自定义部门行（模拟部门删除后 custom 角色的自定义部门变空）。
func roleITClearDepartments(t *testing.T, e *testEnv, tenant, roleID uuid.UUID) {
	t.Helper()
	ctx := db.WithTenant(context.Background(), tenant.String())
	err := e.db.App.InTx(ctx, func(ctx context.Context) error {
		return e.db.App.Conn(ctx).Exec(`DELETE FROM role_department WHERE tenant_id = ? AND role_id = ?`, tenant, roleID).
			Error
	})
	require.NoError(t, err)
}

// roleITSubjects 返回租户 outbox 中的全部 subject。
func roleITSubjects(t *testing.T, e *testEnv, tenant uuid.UUID) []string {
	t.Helper()
	var subjects []string
	err := e.db.App.Conn(context.Background()).Raw(`SELECT subject FROM mq_outbox WHERE tenant_id = ? ORDER BY created_at, id`,
		tenant).Scan(&subjects).Error
	require.NoError(t, err)
	return subjects
}

// roleITPermVersion 返回租户的权限版本。
func roleITPermVersion(t *testing.T, e *testEnv, tenant uuid.UUID) int64 {
	t.Helper()
	var v int64
	ctx := db.WithTenant(context.Background(), tenant.String())
	err := e.db.App.InTx(ctx, func(ctx context.Context) error {
		return e.db.App.Conn(ctx).Raw(`SELECT perm_version FROM tenant_setting WHERE tenant_id = ?`, tenant).
			Row().Scan(&v)
	})
	require.NoError(t, err)
	return v
}

func TestRegisterRoleService(t *testing.T) {
	e := startServer(t)
	tenant := e.db.CreateTenant(t, testutil.TenantSpec{})
	other := e.db.CreateTenant(t, testutil.TenantSpec{})
	client := iamv1.NewRoleServiceClient(e.conn)
	padm := roleITPadm(t, e, tenant)
	dept := roleITInsertDepartment(t, e, tenant, "研发")

	// 准备两个角色：mgr 持有 iam:role:*，reader 只能读。
	_, err := client.CreateRole(padm, &iamv1.CreateRoleRequest{Role: &iamv1.Role{
		Code: "role_mgr", DisplayName: "角色管理员", DataScope: iamv1.DataScope_DATA_SCOPE_ALL,
		Permissions: []string{"iam:role:*", "device:*:read"},
	}})
	require.NoError(t, err)
	_, err = client.CreateRole(padm, &iamv1.CreateRoleRequest{Role: &iamv1.Role{
		Code: "role_reader", DisplayName: "角色查看", DataScope: iamv1.DataScope_DATA_SCOPE_SELF,
		Permissions: []string{"iam:role:read"},
	}})
	require.NoError(t, err)
	mgr := roleITToken(t, e, principal.TypeUser, tenant, "role_mgr")
	reader := roleITToken(t, e, principal.TypeUser, tenant, "role_reader")
	app := roleITToken(t, e, principal.TypeApp, tenant, "role_mgr")
	service := withToken(e.apigw.token(t, &principal.Principal{Type: principal.TypeService, ID: "apigw"}))

	// CreateRole：有权限的用户创建自定义数据范围的角色；新建角色不递增权限版本。
	pv := roleITPermVersion(t, e, tenant)
	created, err := client.CreateRole(mgr, &iamv1.CreateRoleRequest{RequestId: uuid.NewString(), Role: &iamv1.Role{
		Code: "ops", DisplayName: "运维", Description: "设备只读", DataScope: iamv1.DataScope_DATA_SCOPE_CUSTOM,
		Permissions: []string{"device:*:read"}, CustomDepartments: []string{"departments/" + dept.String()},
	}})
	require.NoError(t, err)
	assert.Equal(t, `"1"`, created.GetEtag())
	assert.False(t, created.GetBuiltin())
	assert.Equal(t, []string{"departments/" + dept.String()}, created.GetCustomDepartments())
	assert.Equal(t, pv, roleITPermVersion(t, e, tenant))

	// 越权与校验：未覆盖的权限、保留编码、重复编码、另一租户的真实部门。
	foreignDept := roleITInsertDepartment(t, e, other, "外部部门").String()
	cases := []struct {
		role *iamv1.Role
		want error
		md   map[string]string
	}{
		{
			role: &iamv1.Role{
				Code: "x_pki", DisplayName: "x", DataScope: iamv1.DataScope_DATA_SCOPE_ALL, Permissions: []string{"pki:*:*"},
			},
			want: biz.ErrPermissionNotGrantable, md: map[string]string{"check": "permission", "permission": "pki:*:*"},
		},
		{
			role: &iamv1.Role{Code: "tenant_x", DisplayName: "x", DataScope: iamv1.DataScope_DATA_SCOPE_ALL},
			want: errorx.InvalidArgument(errorx.ReasonInvalidArgument, ""),
		},
		{
			role: &iamv1.Role{Code: "ops", DisplayName: "x", DataScope: iamv1.DataScope_DATA_SCOPE_ALL},
			want: biz.ErrRoleCodeDuplicated, md: map[string]string{"code": "ops"},
		},
		{
			role: &iamv1.Role{
				Code: "x_dept", DisplayName: "x", DataScope: iamv1.DataScope_DATA_SCOPE_CUSTOM,
				CustomDepartments: []string{"departments/" + foreignDept},
			},
			want: biz.ErrDepartmentNotFound, md: map[string]string{"department_id": foreignDept},
		},
	}
	for _, c := range cases {
		_, err := client.CreateRole(mgr, &iamv1.CreateRoleRequest{Role: c.role})
		roleITAssertErr(t, err, c.want, c.md)
	}

	// GetRole / ListRoles：用户与应用都可读取。
	name := created.GetName()
	for _, ctx := range []context.Context{mgr, reader, app} {
		got, err := client.GetRole(ctx, &iamv1.GetRoleRequest{Name: name})
		require.NoError(t, err)
		assert.Equal(t, "ops", got.GetCode())
	}
	list, err := client.ListRoles(app, &iamv1.ListRolesRequest{Filter: `builtin = false AND code = "ro*"`, OrderBy: "code"})
	require.NoError(t, err)
	assert.Equal(t, int32(2), list.GetTotalSize())
	require.Len(t, list.GetRoles(), 2)
	assert.Equal(t, "role_mgr", list.GetRoles()[0].GetCode())
	_, err = client.ListRoles(mgr, &iamv1.ListRolesRequest{Filter: "state = x"})
	assert.Equal(t, errorx.CodeInvalidArgument, roleITCode(err))

	// UpdateRole：只改显示名不递增版本；修改权限递增版本；etag 不匹配返回 ABORTED。
	updated, err := client.UpdateRole(mgr, &iamv1.UpdateRoleRequest{
		Role:       &iamv1.Role{Name: name, DisplayName: "运维组", Etag: created.GetEtag()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	})
	require.NoError(t, err)
	assert.Equal(t, "运维组", updated.GetDisplayName())
	assert.Equal(t, pv, roleITPermVersion(t, e, tenant))
	_, err = client.UpdateRole(mgr, &iamv1.UpdateRoleRequest{
		Role:       &iamv1.Role{Name: name, Permissions: []string{"device:thing:read"}, Etag: created.GetEtag()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"permissions"}},
	})
	assert.Equal(t, errorx.CodeAborted, roleITCode(err))
	updated, err = client.UpdateRole(mgr, &iamv1.UpdateRoleRequest{
		Role:       &iamv1.Role{Name: name, Permissions: []string{"device:thing:read"}, Etag: updated.GetEtag()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"permissions"}},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"device:thing:read"}, updated.GetPermissions())
	assert.Equal(t, pv+1, roleITPermVersion(t, e, tenant))
	_, err = client.UpdateRole(mgr, &iamv1.UpdateRoleRequest{
		Role:       &iamv1.Role{Name: name, Code: "renamed"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"code"}},
	})
	assert.Equal(t, errorx.CodeInvalidArgument, roleITCode(err))

	// 自定义部门已清空的 custom 角色：只改显示名照常成功，设置数据范围仍须提供部门。
	emptied, err := client.CreateRole(mgr, &iamv1.CreateRoleRequest{Role: &iamv1.Role{
		Code: "emptied", DisplayName: "部门已删", DataScope: iamv1.DataScope_DATA_SCOPE_CUSTOM,
		CustomDepartments: []string{"departments/" + dept.String()},
	}})
	require.NoError(t, err)
	emptiedID, err := uuid.Parse(emptied.GetName()[len("roles/"):])
	require.NoError(t, err)
	roleITClearDepartments(t, e, tenant, emptiedID)
	renamed, err := client.UpdateRole(mgr, &iamv1.UpdateRoleRequest{
		Role:       &iamv1.Role{Name: emptied.GetName(), DisplayName: "部门已删（改名）"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	})
	require.NoError(t, err)
	assert.Equal(t, "部门已删（改名）", renamed.GetDisplayName())
	assert.Empty(t, renamed.GetCustomDepartments())
	_, err = client.UpdateRole(mgr, &iamv1.UpdateRoleRequest{
		Role:       &iamv1.Role{Name: emptied.GetName(), DataScope: iamv1.DataScope_DATA_SCOPE_CUSTOM},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"data_scope"}},
	})
	assert.Equal(t, errorx.CodeInvalidArgument, roleITCode(err))

	// 鉴权：匿名、缺权限码、应用写入、服务主体都被拒绝。
	_, err = client.GetRole(context.Background(), &iamv1.GetRoleRequest{Name: name})
	assert.Equal(t, errorx.CodeUnauthenticated, roleITCode(err))
	ops := roleITToken(t, e, principal.TypeUser, tenant, "ops")
	deniedRole, err := client.GetRole(ops, &iamv1.GetRoleRequest{Name: name})
	assert.Equal(t, errorx.CodePermissionDenied, roleITCode(err))
	assert.Nil(t, deniedRole)
	deniedRoles, err := client.ListRoles(ops, &iamv1.ListRolesRequest{})
	assert.Equal(t, errorx.CodePermissionDenied, roleITCode(err))
	assert.Nil(t, deniedRoles)
	_, err = client.CreateRole(reader, &iamv1.CreateRoleRequest{Role: &iamv1.Role{
		Code: "x_reader", DisplayName: "x", DataScope: iamv1.DataScope_DATA_SCOPE_SELF,
	}})
	assert.Equal(t, errorx.CodePermissionDenied, roleITCode(err))
	_, err = client.UpdateRole(reader, &iamv1.UpdateRoleRequest{
		Role:       &iamv1.Role{Name: name, DisplayName: "x"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	})
	roleITAssertErr(t, err, errorx.PermissionDenied(errorx.ReasonPermissionDenied, ""), nil)
	_, err = client.DeleteRole(reader, &iamv1.DeleteRoleRequest{Name: name})
	roleITAssertErr(t, err, errorx.PermissionDenied(errorx.ReasonPermissionDenied, ""), nil)
	_, err = client.CreateRole(app, &iamv1.CreateRoleRequest{Role: &iamv1.Role{
		Code: "x_app", DisplayName: "x", DataScope: iamv1.DataScope_DATA_SCOPE_SELF,
	}})
	assert.Equal(t, errorx.CodePermissionDenied, roleITCode(err))
	_, err = client.UpdateRole(app, &iamv1.UpdateRoleRequest{Role: &iamv1.Role{Name: name, DisplayName: "x"}})
	assert.Equal(t, errorx.CodePermissionDenied, roleITCode(err))
	_, err = client.DeleteRole(app, &iamv1.DeleteRoleRequest{Name: name})
	assert.Equal(t, errorx.CodePermissionDenied, roleITCode(err))
	_, err = client.ListRoles(service, &iamv1.ListRolesRequest{})
	assert.Equal(t, errorx.CodePermissionDenied, roleITCode(err))

	// BOLA：另一租户访问本租户的角色一律 NOT_FOUND。
	foreign := roleITPadm(t, e, other)
	_, err = client.GetRole(foreign, &iamv1.GetRoleRequest{Name: name})
	assert.Equal(t, errorx.CodeNotFound, roleITCode(err))
	_, err = client.UpdateRole(foreign, &iamv1.UpdateRoleRequest{Role: &iamv1.Role{Name: name, DisplayName: "x"}})
	assert.Equal(t, errorx.CodeNotFound, roleITCode(err))
	_, err = client.DeleteRole(foreign, &iamv1.DeleteRoleRequest{Name: name})
	assert.Equal(t, errorx.CodeNotFound, roleITCode(err))
	foreignList, err := client.ListRoles(foreign, &iamv1.ListRolesRequest{Filter: "builtin = false"})
	require.NoError(t, err)
	assert.Zero(t, foreignList.GetTotalSize())

	// 内置角色：按 builtin 过滤可查到，修改与删除都返回 ROLE_BUILTIN_IMMUTABLE。
	roleITInsertBuiltin(t, e, tenant, biz.TemplateTenantAuditor)
	builtins, err := client.ListRoles(mgr, &iamv1.ListRolesRequest{Filter: "builtin = true"})
	require.NoError(t, err)
	require.Len(t, builtins.GetRoles(), 1)
	builtin := builtins.GetRoles()[0]
	assert.True(t, builtin.GetBuiltin())
	_, err = client.UpdateRole(mgr, &iamv1.UpdateRoleRequest{
		Role:       &iamv1.Role{Name: builtin.GetName(), DisplayName: "x"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	})
	roleITAssertErr(t, err, biz.ErrRoleBuiltinImmutable, nil)
	_, err = client.DeleteRole(mgr, &iamv1.DeleteRoleRequest{Name: builtin.GetName()})
	roleITAssertErr(t, err, biz.ErrRoleBuiltinImmutable, nil)

	// 角色可管理性：调用方未覆盖角色原有的权限时不能修改或删除该角色。
	high, err := client.CreateRole(padm, &iamv1.CreateRoleRequest{Role: &iamv1.Role{
		Code: "user_admin", DisplayName: "用户管理", DataScope: iamv1.DataScope_DATA_SCOPE_ALL,
		Permissions: []string{"iam:user:*"},
	}})
	require.NoError(t, err)
	notManaged := map[string]string{"check": "target", "permission": "iam:user:*"}
	_, err = client.UpdateRole(mgr, &iamv1.UpdateRoleRequest{
		Role:       &iamv1.Role{Name: high.GetName(), Permissions: []string{"device:*:read"}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"permissions"}},
	})
	roleITAssertErr(t, err, biz.ErrPermissionNotGrantable, notManaged)
	_, err = client.DeleteRole(mgr, &iamv1.DeleteRoleRequest{Name: high.GetName()})
	roleITAssertErr(t, err, biz.ErrPermissionNotGrantable, notManaged)

	// DeleteRole：仍被绑定返回 ROLE_IN_USE；etag 不匹配返回 ABORTED；删除后递增版本。
	inUseRole, err := client.CreateRole(mgr, &iamv1.CreateRoleRequest{Role: &iamv1.Role{
		Code: "bound", DisplayName: "已绑定", DataScope: iamv1.DataScope_DATA_SCOPE_SELF,
	}})
	require.NoError(t, err)
	boundID, err := uuid.Parse(inUseRole.GetName()[len("roles/"):])
	require.NoError(t, err)
	roleITBind(t, e, tenant, boundID)
	_, err = client.DeleteRole(mgr, &iamv1.DeleteRoleRequest{Name: inUseRole.GetName()})
	roleITAssertErr(t, err, biz.ErrRoleInUse, nil)
	_, err = client.DeleteRole(mgr, &iamv1.DeleteRoleRequest{Name: name, Etag: `"1"`})
	assert.Equal(t, errorx.CodeAborted, roleITCode(err))
	_, err = client.DeleteRole(mgr, &iamv1.DeleteRoleRequest{Name: name, Etag: updated.GetEtag()})
	require.NoError(t, err)
	assert.Equal(t, pv+2, roleITPermVersion(t, e, tenant))
	_, err = client.GetRole(mgr, &iamv1.GetRoleRequest{Name: name})
	assert.Equal(t, errorx.CodeNotFound, roleITCode(err))

	// 审计与事件与业务数据同事务写入 outbox。
	subjects := roleITSubjects(t, e, tenant)
	for _, want := range []string{
		"audit.iam.role.created", "audit.iam.role.updated", "audit.iam.role.deleted", "dom.iam.permission.changed",
	} {
		assert.Contains(t, subjects, want)
	}
	assert.NotContains(t, roleITSubjects(t, e, other), "audit.iam.role.created")
}
