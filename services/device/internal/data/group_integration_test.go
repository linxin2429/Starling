//go:build integration

package data_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/protocol/dsl"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/testutil"
)

// 分组仓储的集成测试（设计第 5.6、6.1、8.2 节）：建分组的同名判定、改名冲突、列表过滤、成员增删与上限、分批删除成员、
// 分组数用量，以及「添加成员 / 删除设备」「添加成员 / 删除分组」的并发（按第 6.1 节的顺序加锁，不产生孤儿成员、不死锁）。

// groupEnv 是分组仓储集成测试的环境：设备仓储环境之上的分组仓储与用量。
type groupEnv struct {
	*deviceEnv
	groups *data.GroupRepo
	tenant uuid.UUID
}

func newGroupEnv(t *testing.T) *groupEnv {
	t.Helper()
	e := newDeviceEnv(t)
	return &groupEnv{deviceEnv: e, groups: data.NewGroupRepo(e.data, nil), tenant: idgen.New()}
}

// newGroup 返回待写入的分组。
func newGroup(tenant uuid.UUID, name string, typ biz.GroupType, filter string) *biz.DeviceGroup {
	return &biz.DeviceGroup{
		ID: idgen.New(), TenantID: tenant, DisplayName: name, Type: typ, Filter: filter, Revision: 1,
		CreatedBy: "user:u", UpdatedBy: "user:u",
	}
}

// createGroup 在一个事务内写入分组并增加分组数（上限 limit）。
func (e *groupEnv) createGroup(ctx context.Context, g *biz.DeviceGroup, limit int) (*biz.DeviceGroup, error) {
	var out *biz.DeviceGroup
	err := e.tx.InTx(ctx, g.TenantID, func(ctx context.Context) error {
		var err error
		if out, err = e.groups.InsertGroup(ctx, g); err != nil {
			return err
		}
		return e.usage.AddGroups(ctx, g.TenantID, 1, limit)
	})
	return out, err
}

// devices 写入 n 台设备（同一产品），返回设备 ID（按写入顺序）。
func (e *groupEnv) devices(t *testing.T, tenant uuid.UUID, prefix string, n int) []uuid.UUID {
	t.Helper()
	product := idgen.New()
	key := strings.ReplaceAll(product.String(), "-", "")[:20] // 每次一个新产品，productKey 不与其他产品冲突
	ds := make([]*biz.Device, n)
	for i := range ds {
		ds[i] = newDevice(tenant, product, key, fmt.Sprintf("%s-%04d", prefix, i))
	}
	out := e.insert(t, ds...)
	ids := make([]uuid.UUID, len(out))
	for i, d := range out {
		ids[i] = d.ID
	}
	return ids
}

// addMembers 在一个事务内按第 6.1 节的顺序加入成员（见 addMembersTx），返回实际加入的设备数。
func addMembers(ctx context.Context, tx biz.Transactor, groups *data.GroupRepo, tenant, group uuid.UUID,
	ids []uuid.UUID, limit int,
) (int, error) {
	var added []uuid.UUID
	err := tx.InTx(ctx, tenant, func(ctx context.Context) error {
		var err error
		added, err = addMembersTx(ctx, groups, tenant, group, ids, limit)
		return err
	})
	return len(added), err
}

// addMembersTx 是加入成员的事务体：设备 FOR KEY SHARE（复核未删除）→ 分组 FOR UPDATE（复核未删除、静态）→ 成员行与
// member_count。
func addMembersTx(ctx context.Context, groups *data.GroupRepo, tenant, group uuid.UUID, ids []uuid.UUID, limit int,
) ([]uuid.UUID, error) {
	owners, err := groups.DeviceOwners(ctx, tenant, ids, true)
	if err != nil {
		return nil, err
	}
	for _, id := range ids {
		if _, ok := owners[id]; !ok {
			return nil, biz.ErrDeviceNotFound
		}
	}
	g, err := groups.GetGroup(ctx, tenant, group, biz.LockUpdate)
	if err != nil {
		return nil, err
	}
	if g.Type != biz.GroupTypeStatic {
		return nil, biz.ErrDeviceGroupTypeMismatch
	}
	added, _, err := groups.AddMembers(ctx, tenant, group, ids, limit)
	return added, err
}

// deleteDeviceTx 返回删除设备的事务体：设备 FOR UPDATE → 所在分组 FOR UPDATE → 删除成员行并扣减 member_count → 软删除。
func deleteDeviceTx(devices *data.DeviceRepo, tenant, id uuid.UUID) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		if _, err := devices.GetDevice(ctx, tenant, id, biz.LockUpdate); err != nil {
			return err
		}
		_, err := devices.SoftDeleteDevice(ctx, tenant, id)
		return err
	}
}

// deleteGroupTx 返回删除分组的事务体：分组 FOR UPDATE → 分批删除成员 → 软删除 → 分组数 − 1。
func deleteGroupTx(groups *data.GroupRepo, usage *data.UsageRepo, tenant, id uuid.UUID,
) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		if _, err := groups.GetGroup(ctx, tenant, id, biz.LockUpdate); err != nil {
			return err
		}
		if _, err := groups.DeleteGroup(ctx, tenant, id); err != nil {
			return err
		}
		return usage.RemoveGroups(ctx, tenant, 1)
	}
}

// counts 核对分组两列计数一致，返回原列计数与成员行数。
func (e *groupEnv) counts(t *testing.T, group uuid.UUID) (memberCount, rows int) {
	t.Helper()
	var expanded int64
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT member_count, member_count_v2,
(SELECT count(*) FROM device_group_member m WHERE m.group_id = g.id) FROM device_group g WHERE id = $1`,
		group).Scan(&memberCount, &expanded, &rows))
	require.EqualValues(t, memberCount, expanded)
	return memberCount, rows
}

func TestGroupRepoLifecycle(t *testing.T) {
	e := newGroupEnv(t)
	ctx := t.Context()
	static, err := e.createGroup(ctx, newGroup(e.tenant, "楼层一", biz.GroupTypeStatic, ""), 10)
	require.NoError(t, err)
	assert.False(t, static.CreatedAt.IsZero())
	dynamic, err := e.createGroup(ctx, newGroup(e.tenant, "上海", biz.GroupTypeDynamic, `tags.region = "sh"`), 10)
	require.NoError(t, err)

	// 同名：ON CONFLICT 不中止事务，同一事务内仍可继续写入
	err = e.tx.InTx(ctx, e.tenant, func(ctx context.Context) error {
		_, err := e.groups.InsertGroup(ctx, newGroup(e.tenant, "楼层一", biz.GroupTypeStatic, ""))
		assert.Equal(t, "DEVICE_GROUP_NAME_DUPLICATED", errorx.ReasonOf(err))
		_, err = e.groups.InsertGroup(ctx, newGroup(e.tenant, "楼层二", biz.GroupTypeStatic, ""))
		return err
	})
	require.NoError(t, err)
	_, err = e.createGroup(ctx, newGroup(idgen.New(), "楼层一", biz.GroupTypeStatic, ""), 10)
	require.NoError(t, err, "名称只在租户内唯一")

	var got *biz.DeviceGroup
	require.NoError(t, e.tx.InReadOnly(ctx, e.tenant, func(ctx context.Context) error {
		got, err = e.groups.GetGroup(ctx, e.tenant, dynamic.ID, biz.LockNone)
		return err
	}))
	assert.Equal(t, dynamic, got, "读回与写入相同")
	require.NoError(t, e.tx.InReadOnly(ctx, idgen.New(), func(ctx context.Context) error {
		_, err := e.groups.GetGroup(ctx, e.tenant, dynamic.ID, biz.LockNone)
		assert.Equal(t, "DEVICE_GROUP_NOT_FOUND", errorx.ReasonOf(err), "他租户不可见")
		return nil
	}))

	// 改名：与已有分组重名返回 DEVICE_GROUP_NAME_DUPLICATED；成功时 revision + 1
	err = e.tx.InTx(ctx, e.tenant, func(ctx context.Context) error {
		next := static.Clone()
		next.DisplayName = "上海"
		_, err := e.groups.UpdateGroup(ctx, next)
		return err
	})
	assert.Equal(t, "DEVICE_GROUP_NAME_DUPLICATED", errorx.ReasonOf(err))
	var renamed *biz.DeviceGroup
	require.NoError(t, e.tx.InTx(ctx, e.tenant, func(ctx context.Context) error {
		next := static.Clone()
		next.DisplayName, next.Description = "楼层甲", "说明"
		renamed, err = e.groups.UpdateGroup(ctx, next)
		return err
	}))
	assert.Equal(t, int64(2), renamed.Revision)
	assert.Equal(t, "说明", renamed.Description)

	// 删除：成员按批物理删除（2500 行），分组软删除、成员数归零，名称可以复用
	ids := e.devices(t, e.tenant, "dev", 3)
	_, err = addMembers(ctx, e.tx, e.groups, e.tenant, static.ID, ids, 100)
	require.NoError(t, err)
	e.exec(t, `INSERT INTO device_group_member (id, tenant_id, group_id, device_id, created_by, updated_by)
SELECT gen_random_uuid(), $1, $2, gen_random_uuid(), 's', 's' FROM generate_series(1, 2500)`, e.tenant, static.ID)
	var deleted *biz.DeviceGroup
	require.NoError(t, e.tx.InTx(ctx, e.tenant, func(ctx context.Context) error {
		if _, err := e.groups.GetGroup(ctx, e.tenant, static.ID, biz.LockUpdate); err != nil {
			return err
		}
		if deleted, err = e.groups.DeleteGroup(ctx, e.tenant, static.ID); err != nil {
			return err
		}
		return e.usage.RemoveGroups(ctx, e.tenant, 1)
	}))
	assert.Zero(t, deleted.MemberCount)
	memberCount, rows := e.counts(t, static.ID)
	assert.Zero(t, memberCount)
	assert.Zero(t, rows, "成员行全部删除")
	require.NoError(t, e.tx.InReadOnly(ctx, e.tenant, func(ctx context.Context) error {
		_, err := e.groups.GetGroup(ctx, e.tenant, static.ID, biz.LockNone)
		assert.Equal(t, "DEVICE_GROUP_NOT_FOUND", errorx.ReasonOf(err))
		return nil
	}))
	_, err = e.createGroup(ctx, newGroup(e.tenant, "楼层甲", biz.GroupTypeStatic, ""), 10)
	require.NoError(t, err, "删除后名称可以复用")
	var groupCount int
	require.NoError(t, e.admin.QueryRow(ctx, `SELECT group_count FROM device_tenant_usage WHERE tenant_id = $1`,
		e.tenant).Scan(&groupCount))
	assert.Equal(t, 2, groupCount, "楼层一、上海、楼层甲各加 1，删除楼层一减 1（楼层二未经用量写入）")
}

func TestGroupRepoList(t *testing.T) {
	e := newGroupEnv(t)
	ctx := t.Context()
	static := make([]*biz.DeviceGroup, 0, 3)
	for _, name := range []string{"b-楼层", "a-楼层", "c-园区"} {
		g, err := e.createGroup(ctx, newGroup(e.tenant, name, biz.GroupTypeStatic, ""), 10)
		require.NoError(t, err)
		static = append(static, g)
	}
	_, err := e.createGroup(ctx, newGroup(e.tenant, "a-动态", biz.GroupTypeDynamic, "state = STATE_ONLINE"), 10)
	require.NoError(t, err)
	_, err = e.createGroup(ctx, newGroup(idgen.New(), "a-他租户", biz.GroupTypeStatic, ""), 10)
	require.NoError(t, err)
	ids := e.devices(t, e.tenant, "dev", 2)
	for _, g := range static[:2] {
		_, err := addMembers(ctx, e.tx, e.groups, e.tenant, g.ID, ids[:1], 100)
		require.NoError(t, err)
	}
	_, err = addMembers(ctx, e.tx, e.groups, e.tenant, static[1].ID, ids[1:], 100)
	require.NoError(t, err)

	list := func(q biz.GroupQuery) ([]string, int64) {
		t.Helper()
		var gs []*biz.DeviceGroup
		var n int64
		require.NoError(t, e.tx.InSnapshot(ctx, e.tenant, func(ctx context.Context) error {
			var err error
			if gs, err = e.groups.ListGroups(ctx, e.tenant, q); err != nil {
				return err
			}
			n, err = e.groups.CountGroups(ctx, e.tenant, q)
			return err
		}))
		out := make([]string, 0, len(gs))
		for _, g := range gs {
			out = append(out, g.DisplayName)
		}
		return out, n
	}
	byName := []listing.OrderField{{Field: "display_name"}}
	tests := []struct {
		name  string
		q     biz.GroupQuery
		want  []string
		total int64
	}{
		{"default_create_time_desc", biz.GroupQuery{}, []string{"a-动态", "c-园区", "a-楼层", "b-楼层"}, 4},
		{"by_name", biz.GroupQuery{OrderBy: byName}, []string{"a-动态", "a-楼层", "b-楼层", "c-园区"}, 4},
		{"prefix", biz.GroupQuery{
			Filter:  []listing.FilterCondition{{Field: "display_name", Op: listing.OpEq, Value: "a-", Prefix: true}},
			OrderBy: byName,
		}, []string{"a-动态", "a-楼层"}, 2},
		{"type_dynamic", biz.GroupQuery{
			Filter: []listing.FilterCondition{{Field: "type", Op: listing.OpEq, Value: "TYPE_DYNAMIC"}},
		}, []string{"a-动态"}, 1},
		{"device", biz.GroupQuery{DeviceIDs: ids[:1], OrderBy: byName}, []string{"a-楼层", "b-楼层"}, 2},
		{"two_devices", biz.GroupQuery{DeviceIDs: ids, OrderBy: byName}, []string{"a-楼层"}, 1},
		{"page", biz.GroupQuery{OrderBy: byName, Page: listing.Page{Offset: 1, Limit: 2}}, []string{"a-楼层", "b-楼层"}, 4},
	}
	for _, tc := range tests {
		got, n := list(tc.q)
		assert.Equal(t, tc.want, got, tc.name)
		assert.Equal(t, tc.total, n, tc.name)
	}
	err = e.tx.InSnapshot(ctx, e.tenant, func(ctx context.Context) error {
		_, err := e.groups.ListGroups(ctx, e.tenant, biz.GroupQuery{
			Filter: []listing.FilterCondition{{Field: "type", Op: listing.OpEq, Value: "static"}},
		})
		return err
	})
	assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err), "type 只接受枚举名")
}

func TestGroupMembers(t *testing.T) {
	e := newGroupEnv(t)
	ctx := t.Context()
	g, err := e.createGroup(ctx, newGroup(e.tenant, "g", biz.GroupTypeStatic, ""), 10)
	require.NoError(t, err)
	dyn, err := e.createGroup(ctx, newGroup(e.tenant, "d", biz.GroupTypeDynamic, "state = STATE_ONLINE"), 10)
	require.NoError(t, err)
	ids := e.devices(t, e.tenant, "dev", 4)
	other := e.devices(t, idgen.New(), "oth", 1)
	e.exec(t, `UPDATE device SET deleted_at = now(), secret_cipher = NULL, key_version = NULL WHERE id = $1`, ids[3])

	// 归属：已删除与他租户的设备不在结果中
	require.NoError(t, e.tx.InReadOnly(ctx, e.tenant, func(ctx context.Context) error {
		owners, err := e.groups.DeviceOwners(ctx, e.tenant, append(slices.Clone(ids), other...), false)
		require.NoError(t, err)
		assert.Len(t, owners, 3)
		assert.Equal(t, e.tenant, owners[ids[0]].TenantID)
		assert.True(t, strings.HasPrefix(owners[ids[0]].CreatedBy, "user:"), "归属含创建者")
		assert.Equal(t, uuid.Nil, owners[ids[0]].OrgID)
		return nil
	}))

	n, err := addMembers(ctx, e.tx, e.groups, e.tenant, g.ID, ids[:2], 10)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	n, err = addMembers(ctx, e.tx, e.groups, e.tenant, g.ID, ids[:3], 10)
	require.NoError(t, err)
	assert.Equal(t, 1, n, "已是成员的跳过")
	memberCount, rows := e.counts(t, g.ID)
	assert.Equal(t, 3, memberCount)
	assert.Equal(t, 3, rows)
	_, err = addMembers(ctx, e.tx, e.groups, e.tenant, g.ID, ids[3:], 10)
	assert.ErrorIs(t, err, biz.ErrDeviceNotFound, "已删除的设备")
	_, err = addMembers(ctx, e.tx, e.groups, e.tenant, dyn.ID, ids[:1], 10)
	assert.ErrorIs(t, err, biz.ErrDeviceGroupTypeMismatch)

	// 上限：超出时整次回滚
	g2, err := e.createGroup(ctx, newGroup(e.tenant, "g2", biz.GroupTypeStatic, ""), 10)
	require.NoError(t, err)
	_, err = addMembers(ctx, e.tx, e.groups, e.tenant, g2.ID, ids[:3], 2)
	assert.Equal(t, errorx.ReasonQuotaExceeded, errorx.ReasonOf(err))
	assert.Equal(t, biz.QuotaDevicesPerStaticGroup, quotaOf(err))
	memberCount, rows = e.counts(t, g2.ID)
	assert.Zero(t, memberCount)
	assert.Zero(t, rows, "超出上限时不留下成员行")

	// 移除：不是成员的跳过
	var removed []uuid.UUID
	var count int64
	require.NoError(t, e.tx.InTx(ctx, e.tenant, func(ctx context.Context) error {
		removed, count, err = e.groups.RemoveMembers(ctx, e.tenant, g.ID, []uuid.UUID{ids[0], idgen.New()})
		return err
	}))
	assert.Equal(t, []uuid.UUID{ids[0]}, removed)
	assert.Equal(t, int64(2), count)
	memberCount, rows = e.counts(t, g.ID)
	assert.Equal(t, 2, memberCount)
	assert.Equal(t, 2, rows)
	require.NoError(t, e.tx.InTx(ctx, e.tenant, func(ctx context.Context) error {
		removed, count, err = e.groups.RemoveMembers(ctx, e.tenant, g.ID, []uuid.UUID{ids[0]})
		return err
	}))
	assert.Empty(t, removed)
	assert.Equal(t, int64(2), count, "没有变化时返回当前成员数")

	// member_count 与成员行不一致时移除失败（INTERNAL），不静默归零
	e.exec(t, `UPDATE device_group SET member_count = 0 WHERE id = $1`, g.ID)
	err = e.tx.InTx(ctx, e.tenant, func(ctx context.Context) error {
		_, _, err := e.groups.RemoveMembers(ctx, e.tenant, g.ID, ids[1:2])
		return err
	})
	assert.Equal(t, errorx.ReasonInternal, errorx.ReasonOf(err))

	// 在事务外调用与对已删除分组的读取
	_, err = e.groups.GetGroup(ctx, e.tenant, g.ID, biz.LockNone)
	require.Error(t, err, "必须在事务内调用")
	require.NoError(t, e.tx.InTx(ctx, e.tenant, func(ctx context.Context) error {
		_, count, err := e.groups.AddMembers(ctx, e.tenant, idgen.New(), nil, 10)
		assert.Equal(t, "DEVICE_GROUP_NOT_FOUND", errorx.ReasonOf(err))
		assert.Zero(t, count)
		return nil
	}))
}

// quotaOf 返回 QUOTA_EXCEEDED 的 metadata quota。
func quotaOf(err error) string {
	var xe *errorx.Error
	if !errors.As(err, &xe) {
		return ""
	}
	return xe.Metadata()["quota"]
}

func TestUsageGroups(t *testing.T) {
	e := newGroupEnv(t)
	ctx := t.Context()
	add := func(n, limit int) error {
		return e.tx.InTx(ctx, e.tenant, func(ctx context.Context) error { return e.usage.AddGroups(ctx, e.tenant, n, limit) })
	}
	remove := func(n int) error {
		return e.tx.InTx(ctx, e.tenant, func(ctx context.Context) error { return e.usage.RemoveGroups(ctx, e.tenant, n) })
	}
	assert.Equal(t, errorx.ReasonInternal, errorx.ReasonOf(remove(1)), "用量行缺失")
	require.NoError(t, add(2, 2))
	checkUsage(t, e.admin, e.tenant, []int64{0, 2, 0, 0, 0})
	err := add(1, 2)
	assert.Equal(t, errorx.ReasonQuotaExceeded, errorx.ReasonOf(err))
	assert.Equal(t, biz.QuotaDeviceGroupsPerTenant, quotaOf(err))
	require.NoError(t, remove(2))
	checkUsage(t, e.admin, e.tenant, []int64{0, 0, 0, 0, 0})
	assert.Equal(t, errorx.ReasonInternal, errorx.ReasonOf(remove(1)), "分组数不足")
	require.NoError(t, add(1, 2))
}

// TestGroupMemberLimitConcurrent 覆盖「成员上限并发不超额」：上限 10，8 个事务同时各加入 3 台不同的设备，恰好 3 个成功，
// member_count 与成员行一致。
func TestGroupMemberLimitConcurrent(t *testing.T) {
	e := newGroupEnv(t)
	ctx := t.Context()
	g, err := e.createGroup(ctx, newGroup(e.tenant, "g", biz.GroupTypeStatic, ""), 10)
	require.NoError(t, err)
	ids := e.devices(t, e.tenant, "dev", 24)
	errs := make([]error, 8)
	var wg sync.WaitGroup
	for i := range errs {
		wg.Go(func() {
			_, errs[i] = addMembers(ctx, e.tx, e.groups, e.tenant, g.ID, ids[i*3:i*3+3], 10)
		})
	}
	wg.Wait()
	ok := 0
	for _, err := range errs {
		if err == nil {
			ok++
			continue
		}
		assert.Equal(t, errorx.ReasonQuotaExceeded, errorx.ReasonOf(err))
	}
	assert.Equal(t, 3, ok)
	memberCount, rows := e.counts(t, g.ID)
	assert.Equal(t, 9, memberCount)
	assert.Equal(t, 9, rows)
}

// noRetryTx 返回不重试死锁的业务池 Transactor 与其上的仓储：并发用例中任何死锁（40P01）都会作为错误暴露。
func noRetryTx(t *testing.T, d *testutil.DB) (*data.Transactor, *data.Data) {
	t.Helper()
	pool, err := db.Open(t.Context(), testutil.Config(d.Database.AppDSN, d.Database.Password, func(c *db.Config) {
		c.TxMaxRetries, c.MaxConns = 0, 16
	}), db.WithName("noretry"))
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	dt := data.New(pool, clock.Real(), idgen.V7{})
	return data.NewTransactor(dt), dt
}

// TestGroupAddMembersVsDeleteDevice 覆盖并发「添加成员 / 删除设备」：每轮一个事务把 5 台设备加入分组，另一个事务删除其中
// 一台（设备 FOR UPDATE → 所在分组 FOR UPDATE → 删除成员行与扣减 member_count），两者都按第 6.1 节的方向取锁；
// 断言没有死锁、没有已删除设备的成员行、member_count 等于成员行数。这是死锁冒烟用例（先后顺序不受控）；两种先后顺序的
// 交错由 TestGroupAddMembersWaitsForDeleteDevice、TestGroupDeleteDeviceWaitsForAddMembers 确定性覆盖。
func TestGroupAddMembersVsDeleteDevice(t *testing.T) {
	e := newGroupEnv(t)
	ctx := t.Context()
	tx, dt := noRetryTx(t, e.db)
	groups, devices := data.NewGroupRepo(dt, nil), data.NewDeviceRepo(dt)
	g, err := e.createGroup(ctx, newGroup(e.tenant, "g", biz.GroupTypeStatic, ""), 10)
	require.NoError(t, err)
	other, err := e.createGroup(ctx, newGroup(e.tenant, "other", biz.GroupTypeStatic, ""), 10)
	require.NoError(t, err)
	for round := range 20 {
		ids := e.devices(t, e.tenant, fmt.Sprintf("r%02d", round), 5)
		// 被删除的设备事先已在另一个分组中，删除时要锁两个分组
		_, err := addMembers(ctx, tx, groups, e.tenant, other.ID, ids[2:3], 1000)
		require.NoError(t, err)
		var addErr, delErr error
		var wg sync.WaitGroup
		wg.Go(func() { _, addErr = addMembers(ctx, tx, groups, e.tenant, g.ID, ids, 1000) })
		wg.Go(func() { delErr = tx.InTx(ctx, e.tenant, deleteDeviceTx(devices, e.tenant, ids[2])) })
		wg.Wait()
		require.NoError(t, delErr, "删除设备不应失败（含死锁）")
		if addErr != nil {
			require.ErrorIs(t, addErr, biz.ErrDeviceNotFound, "删除先提交时添加因设备不存在失败")
		}
	}
	var orphans int
	require.NoError(t, e.admin.QueryRow(ctx, `SELECT count(*) FROM device_group_member m JOIN device d ON d.id = m.device_id
WHERE d.deleted_at IS NOT NULL`).Scan(&orphans))
	assert.Zero(t, orphans, "没有已删除设备的成员行")
	for _, id := range []uuid.UUID{g.ID, other.ID} {
		memberCount, rows := e.counts(t, id)
		assert.Equal(t, rows, memberCount, "member_count 等于成员行数")
	}
	memberCount, _ := e.counts(t, other.ID)
	assert.Zero(t, memberCount, "删除设备后所在分组的 member_count 正确")
}

// TestGroupAddMembersVsDeleteGroup 覆盖并发「添加成员 / 删除分组」：删除分组（分组 FOR UPDATE → 分批删除成员 → 软删除 →
// 分组数 − 1）与添加成员并发；断言没有死锁、已删除的分组没有成员行，添加要么成功（随后被删除）要么返回分组不存在。这是
// 死锁冒烟用例；两种先后顺序的交错由 TestGroupAddMembersWaitsForDeleteGroup、TestGroupDeleteGroupWaitsForAddMembers
// 确定性覆盖。
func TestGroupAddMembersVsDeleteGroup(t *testing.T) {
	e := newGroupEnv(t)
	ctx := t.Context()
	tx, dt := noRetryTx(t, e.db)
	groups, usage := data.NewGroupRepo(dt, nil), data.NewUsageRepo(dt, nil)
	ids := e.devices(t, e.tenant, "dev", 5)
	for round := range 20 {
		g, err := e.createGroup(ctx, newGroup(e.tenant, fmt.Sprintf("g%02d", round), biz.GroupTypeStatic, ""), 100)
		require.NoError(t, err)
		_, err = addMembers(ctx, tx, groups, e.tenant, g.ID, ids[:1], 1000)
		require.NoError(t, err)
		var addErr, delErr error
		var wg sync.WaitGroup
		wg.Go(func() { _, addErr = addMembers(ctx, tx, groups, e.tenant, g.ID, ids, 1000) })
		wg.Go(func() { delErr = tx.InTx(ctx, e.tenant, deleteGroupTx(groups, usage, e.tenant, g.ID)) })
		wg.Wait()
		require.NoError(t, delErr, "删除分组不应失败（含死锁）")
		if addErr != nil {
			assert.Equal(t, "DEVICE_GROUP_NOT_FOUND", errorx.ReasonOf(addErr), "删除先提交时添加因分组不存在失败")
		}
		memberCount, rows := e.counts(t, g.ID)
		assert.Zero(t, rows, "已删除的分组没有成员行")
		assert.Zero(t, memberCount)
	}
}

// heldTx 是已完成写入、尚未提交的事务（确定性并发用例的持锁一方）：事务体返回后保持事务打开，直到 commit。
type heldTx struct {
	ready   chan struct{}
	release chan struct{}
	done    chan error
	once    sync.Once
}

// holdTx 在后台事务中执行 fn，等到 fn 成功返回（锁已取得、写入已完成）后返回，事务保持未提交。tx 必须不重试
// （noRetryTx），否则重试会再次执行 fn。
func holdTx(t *testing.T, tx biz.Transactor, tenant uuid.UUID, fn func(ctx context.Context) error) *heldTx {
	t.Helper()
	h := &heldTx{ready: make(chan struct{}), release: make(chan struct{}), done: make(chan error, 1)}
	go func() {
		h.done <- tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
			if err := fn(ctx); err != nil {
				return err
			}
			close(h.ready)
			<-h.release
			return nil
		})
	}()
	t.Cleanup(h.unblock)
	select {
	case <-h.ready:
	case err := <-h.done:
		t.Fatalf("持锁事务失败：%v", err)
	}
	return h
}

func (h *heldTx) unblock() { h.once.Do(func() { close(h.release) }) }

// commit 放行持锁事务并等待其提交。
func (h *heldTx) commit(t *testing.T) {
	t.Helper()
	h.unblock()
	require.NoError(t, <-h.done, "持锁事务提交")
}

// async 在后台执行 fn，返回其结果。
func async(fn func() error) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- fn() }()
	return ch
}

// waitLockWait 等到库中恰有一个会话处于行锁等待（另一方已阻塞在持锁事务上）。
func (e *groupEnv) waitLockWait(t *testing.T, msg string) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting int
		err := e.admin.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity WHERE datname = $1 AND
wait_event_type = 'Lock'`, e.db.Database.Name).Scan(&waiting)
		return err == nil && waiting == 1
	}, 10*time.Second, 20*time.Millisecond, msg)
}

// groupCount 返回租户用量中的分组数。
func (e *groupEnv) groupCount(t *testing.T) int {
	t.Helper()
	var n int
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT group_count FROM device_tenant_usage WHERE tenant_id = $1`,
		e.tenant).Scan(&n))
	return n
}

// TestGroupAddMembersWaitsForDeleteDevice 确定性覆盖交错：删除设备的事务已持有设备 FOR UPDATE、删除了它在另一分组的成员行
// 并软删除设备，但未提交；添加成员的 FOR KEY SHARE 进入锁等待，删除提交后按最新行复核 deleted_at IS NULL，返回
// DEVICE_NOT_FOUND，整次回滚，不留成员行。
func TestGroupAddMembersWaitsForDeleteDevice(t *testing.T) {
	e := newGroupEnv(t)
	ctx := t.Context()
	tx, dt := noRetryTx(t, e.db)
	groups, devices := data.NewGroupRepo(dt, nil), data.NewDeviceRepo(dt)
	g, err := e.createGroup(ctx, newGroup(e.tenant, "g", biz.GroupTypeStatic, ""), 10)
	require.NoError(t, err)
	other, err := e.createGroup(ctx, newGroup(e.tenant, "other", biz.GroupTypeStatic, ""), 10)
	require.NoError(t, err)
	ids := e.devices(t, e.tenant, "dev", 3)
	_, err = addMembers(ctx, tx, groups, e.tenant, other.ID, ids[1:2], 10)
	require.NoError(t, err)

	del := holdTx(t, tx, e.tenant, deleteDeviceTx(devices, e.tenant, ids[1]))
	added := async(func() error {
		_, err := addMembers(ctx, tx, groups, e.tenant, g.ID, ids, 10)
		return err
	})
	e.waitLockWait(t, "添加成员等待删除设备的事务")
	del.commit(t)
	require.ErrorIs(t, <-added, biz.ErrDeviceNotFound, "提交后复核到设备已删除")
	for _, id := range []uuid.UUID{g.ID, other.ID} {
		memberCount, rows := e.counts(t, id)
		assert.Zero(t, rows, "没有成员行")
		assert.Zero(t, memberCount)
	}
}

// TestGroupDeleteDeviceWaitsForAddMembers 确定性覆盖交错：添加成员的事务已持有设备 FOR KEY SHARE 与分组 FOR UPDATE、写入
// 成员行与 member_count，但未提交；删除设备的 FOR UPDATE 进入锁等待，添加提交后删除的后续语句看到新成员行，删除它并扣减
// member_count。
func TestGroupDeleteDeviceWaitsForAddMembers(t *testing.T) {
	e := newGroupEnv(t)
	ctx := t.Context()
	tx, dt := noRetryTx(t, e.db)
	groups, devices := data.NewGroupRepo(dt, nil), data.NewDeviceRepo(dt)
	g, err := e.createGroup(ctx, newGroup(e.tenant, "g", biz.GroupTypeStatic, ""), 10)
	require.NoError(t, err)
	ids := e.devices(t, e.tenant, "dev", 3)

	add := holdTx(t, tx, e.tenant, func(ctx context.Context) error {
		_, err := addMembersTx(ctx, groups, e.tenant, g.ID, ids, 10)
		return err
	})
	deleted := async(func() error { return tx.InTx(ctx, e.tenant, deleteDeviceTx(devices, e.tenant, ids[1])) })
	e.waitLockWait(t, "删除设备等待添加成员的事务")
	add.commit(t)
	require.NoError(t, <-deleted)
	memberCount, rows := e.counts(t, g.ID)
	assert.Equal(t, 2, rows, "被删设备的成员行已删除")
	assert.Equal(t, 2, memberCount, "member_count 扣减了被删设备")
	var orphans int
	require.NoError(t, e.admin.QueryRow(ctx, `SELECT count(*) FROM device_group_member WHERE device_id = $1`, ids[1]).
		Scan(&orphans))
	assert.Zero(t, orphans)
}

// TestGroupAddMembersWaitsForDeleteGroup 确定性覆盖交错：删除分组的事务已持有分组 FOR UPDATE、删除成员、软删除并扣减分组数，
// 但未提交；添加成员在分组 FOR UPDATE 上进入锁等待，删除提交后按最新行复核，返回 DEVICE_GROUP_NOT_FOUND，不留成员行。
func TestGroupAddMembersWaitsForDeleteGroup(t *testing.T) {
	e := newGroupEnv(t)
	ctx := t.Context()
	tx, dt := noRetryTx(t, e.db)
	groups, usage := data.NewGroupRepo(dt, nil), data.NewUsageRepo(dt, nil)
	g, err := e.createGroup(ctx, newGroup(e.tenant, "g", biz.GroupTypeStatic, ""), 10)
	require.NoError(t, err)
	ids := e.devices(t, e.tenant, "dev", 3)
	_, err = addMembers(ctx, tx, groups, e.tenant, g.ID, ids[:1], 10)
	require.NoError(t, err)

	del := holdTx(t, tx, e.tenant, deleteGroupTx(groups, usage, e.tenant, g.ID))
	added := async(func() error {
		_, err := addMembers(ctx, tx, groups, e.tenant, g.ID, ids, 10)
		return err
	})
	e.waitLockWait(t, "添加成员等待删除分组的事务")
	del.commit(t)
	assert.Equal(t, "DEVICE_GROUP_NOT_FOUND", errorx.ReasonOf(<-added), "提交后复核到分组已删除")
	memberCount, rows := e.counts(t, g.ID)
	assert.Zero(t, rows, "已删除的分组没有成员行")
	assert.Zero(t, memberCount)
	assert.Zero(t, e.groupCount(t), "分组数已扣减")
}

// TestGroupDeleteGroupWaitsForAddMembers 确定性覆盖交错：添加成员的事务已持有分组 FOR UPDATE 并写入成员行，但未提交；删除
// 分组在分组 FOR UPDATE 上进入锁等待，添加提交后分批删除清掉新成员。
func TestGroupDeleteGroupWaitsForAddMembers(t *testing.T) {
	e := newGroupEnv(t)
	ctx := t.Context()
	tx, dt := noRetryTx(t, e.db)
	groups, usage := data.NewGroupRepo(dt, nil), data.NewUsageRepo(dt, nil)
	g, err := e.createGroup(ctx, newGroup(e.tenant, "g", biz.GroupTypeStatic, ""), 10)
	require.NoError(t, err)
	ids := e.devices(t, e.tenant, "dev", 3)

	add := holdTx(t, tx, e.tenant, func(ctx context.Context) error {
		_, err := addMembersTx(ctx, groups, e.tenant, g.ID, ids, 10)
		return err
	})
	deleted := async(func() error { return tx.InTx(ctx, e.tenant, deleteGroupTx(groups, usage, e.tenant, g.ID)) })
	e.waitLockWait(t, "删除分组等待添加成员的事务")
	add.commit(t)
	require.NoError(t, <-deleted)
	memberCount, rows := e.counts(t, g.ID)
	assert.Zero(t, rows, "新提交的成员行已被删除")
	assert.Zero(t, memberCount)
	assert.Zero(t, e.groupCount(t), "分组数已扣减")
}

// TestGroupFilterListing 覆盖 group="deviceGroups/<ID>" 对经仓储创建的静态与动态分组的列表结果（使用 T2 的编译器），
// 以及与数据范围取交集、分组删除后的 group_not_found。
func TestGroupFilterListing(t *testing.T) {
	e := newGroupEnv(t)
	ctx := t.Context()
	product := idgen.New()
	orgA := idgen.New()
	mk := func(name, region string, org uuid.UUID) *biz.Device {
		d := newDevice(e.tenant, product, "a1B2c3D4e5F", name)
		if region != "" {
			d.Tags = map[string]string{"region": region}
		}
		d.OrgID = org
		return e.insert(t, d)[0]
	}
	sh1, bj := mk("sh-0001", "sh", orgA), mk("bj-0001", "bj", orgA)
	mk("sh-0002", "sh", uuid.Nil)
	static, err := e.createGroup(ctx, newGroup(e.tenant, "s", biz.GroupTypeStatic, ""), 10)
	require.NoError(t, err)
	_, err = addMembers(ctx, e.tx, e.groups, e.tenant, static.ID, []uuid.UUID{sh1.ID, bj.ID}, 10)
	require.NoError(t, err)
	parsed, err := biz.ParseGroupFilter(`tags.region="sh"`)
	require.NoError(t, err)
	dynamic, err := e.createGroup(ctx, newGroup(e.tenant, "d", biz.GroupTypeDynamic, parsed.String()), 10)
	require.NoError(t, err)

	all := authz.ScopeFilter{TenantID: e.tenant.String(), Unrestricted: true}
	orgOnly := authz.ScopeFilter{TenantID: e.tenant.String(), OrgIDs: []string{orgA.String()}}
	ref := func(g *biz.DeviceGroup) string { return `group="` + biz.DeviceGroupResourceName(g.ID) + `"` }
	tests := []struct {
		filter string
		scope  authz.ScopeFilter
		want   []string
	}{
		{ref(static), all, []string{"bj-0001", "sh-0001"}},
		{ref(dynamic), all, []string{"sh-0001", "sh-0002"}},
		{ref(static) + " AND " + ref(dynamic), all, []string{"sh-0001"}},
		{"NOT " + ref(static), all, []string{"sh-0002"}},
		{ref(dynamic), orgOnly, []string{"sh-0001"}},
	}
	for _, tc := range tests {
		got, err := e.list(t, e.tenant, tc.filter, tc.scope)
		require.NoError(t, err, tc.filter)
		assert.Equal(t, tc.want, got, tc.filter)
	}

	require.NoError(t, e.tx.InTx(ctx, e.tenant, func(ctx context.Context) error {
		if _, err := e.groups.GetGroup(ctx, e.tenant, static.ID, biz.LockUpdate); err != nil {
			return err
		}
		_, err := e.groups.DeleteGroup(ctx, e.tenant, static.ID)
		return err
	}))
	_, err = e.list(t, e.tenant, ref(static), all)
	var de *dsl.Error
	require.ErrorAs(t, err, &de)
	assert.Equal(t, biz.RuleGroupNotFound, de.Rule, "删除后引用该分组的 DSL 报 group_not_found")
}
