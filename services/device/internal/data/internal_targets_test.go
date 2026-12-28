package data

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// TestTargetsSQL 覆盖设备集合解析的 SQL 组装：条件总是含租户、未删除与数据范围，键集升序；占位符与参数个数一致。
func TestTargetsSQL(t *testing.T) {
	t.Parallel()
	f, err := biz.ParseDeviceFilter(`tags.region="sh"`)
	require.NoError(t, err)
	scope := authz.ScopeFilter{TenantID: testTenant.String(), CreatorID: "user:u"}
	cursor := &biz.DeviceCursor{CreatedAt: testStart, ID: uuid.New()}

	query, args, err := targetsSQL(testTenant, &biz.DeviceFilter{Expr: f}, scope, cursor, 11)
	require.NoError(t, err)
	assert.Contains(t, query, "SELECT d.id, d.product_id, d.created_at, d.name, NOT d.enabled AS disabled FROM device d WHERE d.tenant_id = ? AND "+
		"d.deleted_at IS NULL AND (d.created_by = ?) AND (")
	assert.Contains(t, query, "AND (d.created_at, d.id) > (?, ?) ORDER BY d.created_at, d.id LIMIT ?")
	_, n := rebind(query)
	assert.Equal(t, len(args), n)
	assert.Equal(t, []any{testStart, cursor.ID, int32(11)}, args[len(args)-3:])
	first, _, err := targetsSQL(testTenant, &biz.DeviceFilter{}, scope, nil, 11)
	require.NoError(t, err)
	assert.NotContains(t, first, "(d.created_at, d.id) >", "首页没有游标")

	orgs := authz.ScopeFilter{TenantID: testTenant.String(), OrgIDs: []string{testTenant.String()}}
	member, margs, err := memberTargetsSQL(testTenant, testTenant, orgs, uuid.Nil, 5)
	require.NoError(t, err)
	assert.Contains(t, member, "FROM device_group_member m JOIN device d ON d.tenant_id = m.tenant_id AND "+
		"d.id = m.device_id WHERE m.tenant_id = ? AND m.group_id = ? AND m.device_id > ? AND d.deleted_at IS NULL "+
		"AND (d.org_id = ANY(?)) ORDER BY m.device_id LIMIT ?")
	_, n = rebind(member)
	assert.Equal(t, len(margs), n)

	ids, iargs, err := idTargetsSQL(testTenant, []uuid.UUID{cursor.ID}, scope)
	require.NoError(t, err)
	assert.Contains(t, ids, "d.tenant_id = ? AND d.id = ANY(?) AND d.deleted_at IS NULL AND (d.created_by = ?)")
	assert.Equal(t, []any{testTenant, db.Array([]uuid.UUID{cursor.ID}), "user:u"}, iargs)
	names, nargs, err := nameTargetsSQL(testTenant, testTenant, []string{"dev-0001"}, scope)
	require.NoError(t, err)
	assert.Contains(t, names, "d.product_id = ? AND d.name = ANY(?) AND d.deleted_at IS NULL")
	_, n = rebind(names)
	assert.Equal(t, len(nargs), n)

	unresolved := authz.ScopeFilter{OrgIDs: []string{"x"}, IncludeSubOrgs: true}
	_, _, err = targetsSQL(testTenant, &biz.DeviceFilter{}, unresolved, nil, 1)
	require.Error(t, err, "未展开的范围")
	_, _, err = memberTargetsSQL(testTenant, testTenant, unresolved, uuid.Nil, 1)
	require.Error(t, err)
	_, _, err = idTargetsSQL(testTenant, nil, unresolved)
	require.Error(t, err)
	_, _, err = nameTargetsSQL(testTenant, testTenant, nil, unresolved)
	require.Error(t, err)
}

// TestTargetRepoOutsideTx 覆盖仓储在事务外调用时报错（SQL 组装失败同样先于执行返回）。
func TestTargetRepoOutsideTx(t *testing.T) {
	t.Parallel()
	d, _ := newFakeData(t)
	r := NewTargetRepo(d)
	ctx := context.Background()
	all := authz.ScopeFilter{TenantID: testTenant.String(), Unrestricted: true}
	unresolved := authz.ScopeFilter{OrgIDs: []string{"x"}, IncludeSubOrgs: true}
	_, err := r.ListTargets(ctx, testTenant, &biz.DeviceFilter{}, all, nil, 1)
	require.Error(t, err)
	_, err = r.ListTargets(ctx, testTenant, &biz.DeviceFilter{}, unresolved, nil, 1)
	require.Error(t, err)
	_, err = r.ListGroupMembers(ctx, testTenant, testTenant, all, uuid.Nil, 1)
	require.Error(t, err)
	_, err = r.ListGroupMembers(ctx, testTenant, testTenant, unresolved, uuid.Nil, 1)
	require.Error(t, err)
	_, err = r.DevicesByIDs(ctx, testTenant, nil, all)
	require.Error(t, err)
	_, err = r.DevicesByIDs(ctx, testTenant, nil, unresolved)
	require.Error(t, err)
	_, err = r.DevicesByNames(ctx, testTenant, testTenant, nil, all)
	require.Error(t, err)
	_, err = r.DevicesByNames(ctx, testTenant, testTenant, nil, unresolved)
	require.Error(t, err)
}

func TestConnectivityProofRejectsPartialState(t *testing.T) {
	t.Parallel()
	empty, err := proofState(nil, nil, nil)
	require.NoError(t, err)
	require.Equal(t, &biz.Connectivity{}, empty)
	_, err = proofState(nil, new(int64(1)), &testStart)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, err = proofState(new("unknown"), new(int64(1)), &testStart)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, err = proofState(new("offline"), new(int64(0)), &testStart)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	d, _ := newFakeData(t)
	r := NewTargetRepo(d)
	_, err = r.ConnectedTargets(t.Context(), testTenant, nil, authz.ScopeFilter{IncludeSubOrgs: true, OrgIDs: []string{"x"}})
	require.ErrorIs(t, err, errScopeNotResolved)
	_, err = r.ConnectedTargets(t.Context(), testTenant, nil, authz.ScopeFilter{Unrestricted: true})
	require.ErrorIs(t, err, errNotInTx)
}
