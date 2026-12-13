package data

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 分组仓储的 SQL 由集成测试在真实库上验证；这里用假驱动覆盖事务外调用、驱动错误与模型转换的分支。

// groupCalls 返回分组仓储与分组数用量的全部方法调用（参数取合法值）。
func groupCalls(r *GroupRepo, u *UsageRepo) map[string]func(ctx context.Context) error {
	g := &biz.DeviceGroup{ID: uuid.New(), TenantID: testTenant, DisplayName: "g", Type: biz.GroupTypeStatic, Revision: 1}
	ids := []uuid.UUID{uuid.New()}
	return map[string]func(ctx context.Context) error{
		"get": func(ctx context.Context) error {
			_, err := r.GetGroup(ctx, testTenant, g.ID, biz.LockUpdate)
			return err
		},
		"list": func(ctx context.Context) error {
			_, err := r.ListGroups(ctx, testTenant, biz.GroupQuery{DeviceIDs: ids})
			return err
		},
		"count": func(ctx context.Context) error {
			_, err := r.CountGroups(ctx, testTenant, biz.GroupQuery{})
			return err
		},
		"insert": func(ctx context.Context) error {
			_, err := r.InsertGroup(ctx, g)
			return err
		},
		"update": func(ctx context.Context) error {
			_, err := r.UpdateGroup(ctx, g)
			return err
		},
		"delete": func(ctx context.Context) error {
			_, err := r.DeleteGroup(ctx, testTenant, g.ID)
			return err
		},
		"owners": func(ctx context.Context) error {
			_, err := r.DeviceOwners(ctx, testTenant, ids, true)
			return err
		},
		"add": func(ctx context.Context) error {
			_, _, err := r.AddMembers(ctx, testTenant, g.ID, ids, 10)
			return err
		},
		"remove": func(ctx context.Context) error {
			_, _, err := r.RemoveMembers(ctx, testTenant, g.ID, ids)
			return err
		},
		"add_groups":    func(ctx context.Context) error { return u.AddGroups(ctx, testTenant, 1, 10) },
		"remove_groups": func(ctx context.Context) error { return u.RemoveGroups(ctx, testTenant, 1) },
	}
}

func TestGroupRepoOutsideTx(t *testing.T) {
	t.Parallel()
	d, _ := newFakeData(t)
	for name, call := range groupCalls(NewGroupRepo(d, nil), NewUsageRepo(d, nil)) {
		require.ErrorIs(t, call(context.Background()), errNotInTx, name)
	}
}

func TestGroupRepoDriverErrors(t *testing.T) {
	t.Parallel()
	d, fake := newFakeData(t)
	boom := errors.New("boom")
	fake.On(`device_group|device_tenant_usage|FROM device`).Fail(boom)
	tx := NewTransactor(d)
	for name, call := range groupCalls(NewGroupRepo(d, nil), NewUsageRepo(d, nil)) {
		err := tx.InTx(context.Background(), testTenant, call)
		require.ErrorIs(t, err, boom, name)
	}
	_, err := (&GroupRepo{d: d}).GetGroup(context.Background(), testTenant, uuid.New(), biz.LockMode(9))
	require.ErrorIs(t, err, errNotInTx, "事务外先报告")
	err = tx.InTx(context.Background(), testTenant, func(ctx context.Context) error {
		_, err := NewGroupRepo(d, nil).GetGroup(ctx, testTenant, uuid.New(), biz.LockMode(9))
		return err
	})
	require.ErrorContains(t, err, "未知的行锁模式")
}

func TestGroupModelConversion(t *testing.T) {
	t.Parallel()
	dynamic := &biz.DeviceGroup{
		ID: uuid.New(), TenantID: testTenant, DisplayName: "d", Type: biz.GroupTypeDynamic, Filter: "state = STATE_ONLINE",
		Revision: 3, CreatedAt: testStart, UpdatedAt: testStart,
	}
	row, err := groupToModel(dynamic)
	require.NoError(t, err)
	assert.Equal(t, groupTypeDynamic, row.Type)
	require.NotNil(t, row.Filter)
	row.CreatedAt, row.UpdatedAt = testStart, testStart
	back, err := groupFromModel(&row)
	require.NoError(t, err)
	assert.Equal(t, dynamic, back)

	static, err := groupToModel(&biz.DeviceGroup{ID: uuid.New(), Type: biz.GroupTypeStatic, Filter: "ignored"})
	require.NoError(t, err)
	assert.Nil(t, static.Filter, "静态分组不写条件")

	_, err = groupToModel(&biz.DeviceGroup{ID: uuid.New()})
	require.ErrorContains(t, err, "类型")
	_, err = groupFromModel(&groupModel{ID: uuid.New(), Type: "other"})
	require.ErrorContains(t, err, "类型")
}
