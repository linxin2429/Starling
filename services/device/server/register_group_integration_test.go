//go:build integration

package server

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/device/conf"
)

// 本文件是分组服务（T4）的模块内装配集成测试：经 gRPC 走通 DeviceGroupService 全部方法并核对库与 outbox（审计）；
// group="deviceGroups/<ID>" 的设备列表（T2 的编译器）；配额；数据范围与 BOLA 矩阵（G9 的分组与成员可见性部分）；
// 并发「添加成员 / 删除设备」。

// groupEnv 是分组服务集成测试的环境。
type groupEnv struct {
	*devEnv
	groups devicev1.DeviceGroupServiceClient
}

func newGroupEnv(t *testing.T, mutate ...func(c *conf.Config)) *groupEnv {
	t.Helper()
	e := newDevEnv(t, mutate...)
	return &groupEnv{devEnv: e, groups: devicev1.NewDeviceGroupServiceClient(e.conn)}
}

// createGroup 以 ctx 创建分组（filter 非空时为动态分组）。
//
//nolint:revive // 测试辅助的惯例是 t 在前
func (e *groupEnv) createGroup(t *testing.T, ctx context.Context, name, filter string) *devicev1.DeviceGroup {
	t.Helper()
	g := &devicev1.DeviceGroup{DisplayName: name, Type: devicev1.DeviceGroup_TYPE_STATIC}
	if filter != "" {
		g.Type, g.Filter = devicev1.DeviceGroup_TYPE_DYNAMIC, filter
	}
	out, err := e.groups.CreateDeviceGroup(ctx, &devicev1.CreateDeviceGroupRequest{DeviceGroup: g})
	require.NoError(t, err)
	return out
}

// groupState 是超级用户读取的分组行与成员（核对 BOLA 不变量）。
type groupState struct {
	Revision, MemberCount int64
	Deleted               bool
	DisplayName, Filter   string
	Members               []string
}

func (e *groupEnv) groupState(t *testing.T, name string) groupState {
	t.Helper()
	id := strings.TrimPrefix(name, "deviceGroups/")
	var s groupState
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT revision, member_count, deleted_at IS NOT NULL, display_name,
COALESCE(filter, '') FROM device_group WHERE id = $1`, id).
		Scan(&s.Revision, &s.MemberCount, &s.Deleted, &s.DisplayName, &s.Filter))
	rows, err := e.admin.Query(t.Context(), `SELECT device_id::text FROM device_group_member WHERE group_id = $1
ORDER BY device_id`, id)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var d string
		require.NoError(t, rows.Scan(&d))
		s.Members = append(s.Members, d)
	}
	require.NoError(t, rows.Err())
	return s
}

// listNames 以 ctx 列出满足 filter 的设备名（排序）。
//
//nolint:revive // 测试辅助的惯例是 t 在前
func (e *groupEnv) listNames(t *testing.T, ctx context.Context, filter string) ([]string, error) {
	t.Helper()
	resp, err := e.devices.ListDevices(ctx, &devicev1.ListDevicesRequest{PageSize: 100, Filter: filter})
	if err != nil {
		return nil, err
	}
	var out []string
	for _, d := range resp.GetDevices() {
		out = append(out, d.GetDeviceName())
	}
	slices.Sort(out)
	return out, nil
}

// groupNames 返回分组列表中的显示名（按列表顺序）。
func groupNames(resp *devicev1.ListDeviceGroupsResponse) []string {
	out := make([]string, 0, len(resp.GetDeviceGroups()))
	for _, g := range resp.GetDeviceGroups() {
		out = append(out, g.GetDisplayName())
	}
	return out
}

func groupFilter(name string) string { return `group="` + name + `"` }

// TestDeviceGroupServiceFlow 经 gRPC 走通 DeviceGroupService 的全部方法（G5 的分组部分），核对每类写操作的审计（无变化时
// 没有审计、不发布领域事件）、group= 的设备列表、删除设备后的 member_count 与删除分组后的 group_not_found。
func TestDeviceGroupServiceFlow(t *testing.T) {
	e := newGroupEnv(t)
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	steps := &outboxSteps{e: e.devEnv, tenant: tenant}
	devs := make([]*devicev1.Device, 0, 3)
	for i, region := range []string{"sh", "sh", "bj"} {
		devs = append(devs, e.create(t, ctx, product, fmt.Sprintf("dev-%04d", i), func(d *devicev1.Device) {
			d.Tags = map[string]string{"region": region}
		}).GetDevice())
	}
	steps.seen = len(e.outbox(t, tenant))

	static := e.createGroup(t, ctx, "楼层一", "")
	assert.Equal(t, devicev1.DeviceGroup_TYPE_STATIC, static.GetType())
	dynamic := e.createGroup(t, ctx, "上海设备", `tags.region="sh"`)
	assert.Equal(t, `tags.region = "sh"`, dynamic.GetFilter(), "保存并输出规范形式")
	steps.expect(t, "create", "audit.device.device_group.created", "audit.device.device_group.created",
		"dom.device.group.members_changed", "dom.device.group.members_changed")
	_, err := e.groups.CreateDeviceGroup(ctx, &devicev1.CreateDeviceGroupRequest{DeviceGroup: &devicev1.DeviceGroup{
		DisplayName: "楼层一", Type: devicev1.DeviceGroup_TYPE_STATIC,
	}})
	_, reason, md := errInfo(err)
	assert.Equal(t, "DEVICE_GROUP_NAME_DUPLICATED", reason)
	assert.Equal(t, "楼层一", md["display_name"])
	_, err = e.groups.CreateDeviceGroup(ctx, &devicev1.CreateDeviceGroupRequest{DeviceGroup: &devicev1.DeviceGroup{
		DisplayName: "x", Type: devicev1.DeviceGroup_TYPE_DYNAMIC, Filter: groupFilter(static.GetName()),
	}})
	_, _, md = errInfo(err)
	assert.Equal(t, "group_in_group_filter at 0", md["field.filter"])
	_, err = e.groups.CreateDeviceGroup(ctx, &devicev1.CreateDeviceGroupRequest{DeviceGroup: &devicev1.DeviceGroup{
		DisplayName: "x", Type: devicev1.DeviceGroup_TYPE_STATIC, Filter: "state=STATE_ONLINE",
	}})
	assert.Equal(t, "DEVICE_GROUP_TYPE_MISMATCH", reasonOfErr(err))
	steps.expect(t, "被拒的创建没有审计")

	// 成员：加入（已是成员的跳过）、移除；成员增删不改变 etag
	added, err := e.groups.AddDeviceGroupDevices(ctx, &devicev1.AddDeviceGroupDevicesRequest{
		Name: static.GetName(), Devices: []string{devs[0].GetName(), devs[2].GetName()},
	})
	require.NoError(t, err)
	assert.Equal(t, int32(2), added.GetAddedCount())
	assert.Equal(t, int32(2), added.GetMemberCount())
	again, err := e.groups.AddDeviceGroupDevices(ctx, &devicev1.AddDeviceGroupDevicesRequest{
		Name: static.GetName(), Devices: []string{devs[0].GetName(), devs[1].GetName()},
	})
	require.NoError(t, err)
	assert.Equal(t, int32(1), again.GetAddedCount(), "已是成员的跳过")
	assert.Equal(t, int32(3), again.GetMemberCount())
	removed, err := e.groups.RemoveDeviceGroupDevices(ctx, &devicev1.RemoveDeviceGroupDevicesRequest{
		Name: static.GetName(), Devices: []string{devs[1].GetName()},
	})
	require.NoError(t, err)
	assert.Equal(t, int32(1), removed.GetRemovedCount())
	noop, err := e.groups.RemoveDeviceGroupDevices(ctx, &devicev1.RemoveDeviceGroupDevicesRequest{
		Name: static.GetName(), Devices: []string{devs[1].GetName()},
	})
	require.NoError(t, err)
	assert.Zero(t, noop.GetRemovedCount())
	steps.expect(t, "成员增删（无变化的调用没有审计）", "audit.device.device_group.devices_added",
		"audit.device.device_group.devices_added", "audit.device.device_group.devices_removed",
		"dom.device.group.members_changed", "dom.device.group.members_changed", "dom.device.group.members_changed")
	_, err = e.groups.AddDeviceGroupDevices(ctx, &devicev1.AddDeviceGroupDevicesRequest{
		Name: dynamic.GetName(), Devices: []string{devs[0].GetName()},
	})
	assert.Equal(t, "DEVICE_GROUP_TYPE_MISMATCH", reasonOfErr(err), "动态分组没有成员")
	got, err := e.groups.GetDeviceGroup(ctx, &devicev1.GetDeviceGroupRequest{Name: static.GetName()})
	require.NoError(t, err)
	assert.Equal(t, static.GetEtag(), got.GetEtag(), "成员增删不改变 etag")
	assert.Equal(t, int32(2), got.GetMemberCount())

	// group= 的设备列表：静态为成员，动态为条件求值
	names, err := e.listNames(t, ctx, groupFilter(static.GetName()))
	require.NoError(t, err)
	assert.Equal(t, []string{"dev-0000", "dev-0002"}, names)
	names, err = e.listNames(t, ctx, groupFilter(dynamic.GetName()))
	require.NoError(t, err)
	assert.Equal(t, []string{"dev-0000", "dev-0001"}, names)

	// 列表：过滤与排序
	list, err := e.groups.ListDeviceGroups(ctx, &devicev1.ListDeviceGroupsRequest{OrderBy: "display_name"})
	require.NoError(t, err)
	assert.Equal(t, []string{"上海设备", "楼层一"}, groupNames(list))
	assert.Equal(t, int32(2), list.GetTotalSize())
	list, err = e.groups.ListDeviceGroups(ctx, &devicev1.ListDeviceGroupsRequest{Filter: "type=TYPE_DYNAMIC"})
	require.NoError(t, err)
	assert.Equal(t, []string{"上海设备"}, groupNames(list))
	list, err = e.groups.ListDeviceGroups(ctx, &devicev1.ListDeviceGroupsRequest{
		Filter: `device="` + devs[2].GetName() + `"`,
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"楼层一"}, groupNames(list), "device 只匹配静态分组的成员")

	// 更新：改名、etag、动态条件
	renamed, err := e.groups.UpdateDeviceGroup(ctx, &devicev1.UpdateDeviceGroupRequest{
		DeviceGroup: &devicev1.DeviceGroup{Name: static.GetName(), DisplayName: "楼层甲", Etag: static.GetEtag()},
	})
	require.NoError(t, err)
	assert.NotEqual(t, static.GetEtag(), renamed.GetEtag())
	_, err = e.groups.UpdateDeviceGroup(ctx, &devicev1.UpdateDeviceGroupRequest{
		DeviceGroup: &devicev1.DeviceGroup{Name: static.GetName(), Description: "x", Etag: static.GetEtag()},
	})
	assert.Equal(t, errorx.ReasonConflict, reasonOfErr(err), "旧 etag")
	_, err = e.groups.UpdateDeviceGroup(ctx, &devicev1.UpdateDeviceGroupRequest{
		DeviceGroup: &devicev1.DeviceGroup{Name: static.GetName(), DisplayName: "上海设备"},
	})
	assert.Equal(t, "DEVICE_GROUP_NAME_DUPLICATED", reasonOfErr(err))
	same, err := e.groups.UpdateDeviceGroup(ctx, &devicev1.UpdateDeviceGroupRequest{
		DeviceGroup: &devicev1.DeviceGroup{Name: dynamic.GetName(), Filter: `tags.region = "sh"`},
	})
	require.NoError(t, err)
	assert.Equal(t, dynamic.GetEtag(), same.GetEtag(), "规范形式相同即无变化")
	changed, err := e.groups.UpdateDeviceGroup(ctx, &devicev1.UpdateDeviceGroupRequest{
		DeviceGroup: &devicev1.DeviceGroup{Name: dynamic.GetName(), Filter: `tags.region="bj"`},
		UpdateMask:  &fieldmaskpb.FieldMask{Paths: []string{"filter"}},
	})
	require.NoError(t, err)
	assert.Equal(t, `tags.region = "bj"`, changed.GetFilter())
	steps.expect(t, "update（冲突、重名与无变化没有审计）", "audit.device.device_group.updated",
		"audit.device.device_group.updated",
		"dom.device.group.members_changed")
	names, err = e.listNames(t, ctx, groupFilter(dynamic.GetName()))
	require.NoError(t, err)
	assert.Equal(t, []string{"dev-0002"}, names, "修改条件即时生效")

	// 删除设备：所在静态分组的成员行与 member_count 随之减少
	_, err = e.devices.DeleteDevice(ctx, &devicev1.DeleteDeviceRequest{Name: devs[0].GetName()})
	require.NoError(t, err)
	st := e.groupState(t, static.GetName())
	assert.Equal(t, int64(1), st.MemberCount)
	assert.Equal(t, []string{strings.TrimPrefix(devs[2].GetName(), "devices/")}, st.Members)
	steps.seen = len(e.outbox(t, tenant))

	// 删除分组：成员行删除、用量减少，之后引用它的 DSL 报 group_not_found
	_, err = e.groups.DeleteDeviceGroup(ctx, &devicev1.DeleteDeviceGroupRequest{
		Name: static.GetName(), Etag: renamed.GetEtag(),
	})
	require.NoError(t, err)
	steps.expect(t, "delete", "audit.device.device_group.deleted",
		"dom.device.group.members_changed")
	st = e.groupState(t, static.GetName())
	assert.True(t, st.Deleted)
	assert.Empty(t, st.Members)
	_, err = e.groups.GetDeviceGroup(ctx, &devicev1.GetDeviceGroupRequest{Name: static.GetName()})
	assert.Equal(t, "DEVICE_GROUP_NOT_FOUND", reasonOfErr(err))
	_, err = e.listNames(t, ctx, groupFilter(static.GetName()))
	_, _, md = errInfo(err)
	assert.Equal(t, "group_not_found at 0", md["field.filter"])
	var groupCount int
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT group_count FROM device_tenant_usage WHERE tenant_id = $1`,
		tenant).Scan(&groupCount))
	assert.Equal(t, 1, groupCount)
	assert.Empty(t, slices.DeleteFunc(e.outbox(t, tenant), func(s string) bool {
		return !strings.HasPrefix(s, "dom.device.device_group")
	}), "分组提示只使用 dom.device.group.members_changed")
}

// TestDeviceGroupQuota 核对分组数与静态分组成员数的配额（D16）：超出时返回 QUOTA_EXCEEDED（metadata quota），同一事务的
// 写入与审计回滚。
func TestDeviceGroupQuota(t *testing.T) {
	e := newGroupEnv(t, func(c *conf.Config) {
		c.Quota.DeviceGroupsPerTenant, c.Quota.DevicesPerStaticGroup = 2, 2
	})
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	g := e.createGroup(t, ctx, "g1", "")
	e.createGroup(t, ctx, "g2", "state=STATE_ONLINE")
	before := len(e.outbox(t, tenant))
	_, err := e.groups.CreateDeviceGroup(ctx, &devicev1.CreateDeviceGroupRequest{DeviceGroup: &devicev1.DeviceGroup{
		DisplayName: "g3", Type: devicev1.DeviceGroup_TYPE_STATIC,
	}})
	_, reason, md := errInfo(err)
	assert.Equal(t, errorx.ReasonQuotaExceeded, reason)
	assert.Equal(t, "device_groups_per_tenant", md["quota"])
	var groups int
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT count(*) FROM device_group WHERE tenant_id = $1`, tenant).
		Scan(&groups))
	assert.Equal(t, 2, groups, "超额的分组回滚")
	assert.Len(t, e.outbox(t, tenant), before, "超额的分组没有审计")

	names := make([]string, 0, 3)
	for i := range 3 {
		names = append(names, e.create(t, ctx, product, fmt.Sprintf("dev-%04d", i)).GetDevice().GetName())
	}
	before = len(e.outbox(t, tenant))
	_, err = e.groups.AddDeviceGroupDevices(ctx, &devicev1.AddDeviceGroupDevicesRequest{Name: g.GetName(), Devices: names})
	_, reason, md = errInfo(err)
	assert.Equal(t, errorx.ReasonQuotaExceeded, reason)
	assert.Equal(t, "devices_per_static_group", md["quota"])
	st := e.groupState(t, g.GetName())
	assert.Zero(t, st.MemberCount)
	assert.Empty(t, st.Members, "超出成员上限时整次回滚")
	assert.Len(t, e.outbox(t, tenant), before, "没有审计")
	_, err = e.groups.AddDeviceGroupDevices(ctx, &devicev1.AddDeviceGroupDevicesRequest{
		Name: g.GetName(), Devices: names[:2],
	})
	require.NoError(t, err)

	_, body := e.adminGet(t, "/metrics")
	assert.Contains(t, body, `iot_device_quota_rejections_total{quota="device_groups_per_tenant"} 1`)
	assert.Contains(t, body, `iot_device_quota_rejections_total{quota="devices_per_static_group"} 1`)
}

// TestDeviceGroupDataScopeMatrix 覆盖 G9 的分组与成员可见性：分组租户内共享（五种范围都能读取），他租户不可见；成员增删
// 的设备须对调用方可见，否则 DEVICE_NOT_FOUND；他租户用自己的设备增删本租户分组的成员返回 DEVICE_GROUP_NOT_FOUND；越权的
// 写操作之后分组行、成员与双方租户的 outbox 都不变；ListDeviceGroups(device=…) 对不可见设备返回空；
// group= 的设备列表与调用方范围取交集；修改动态条件与删除分组只允许全部范围。
func TestDeviceGroupDataScopeMatrix(t *testing.T) {
	// 矩阵在一个租户内发出大量成员增删，放宽批量限流（限流本身由 TestDeviceGroupRateLimited 覆盖）
	e := newGroupEnv(t, func(c *conf.Config) {
		c.RateLimit.Batch = ratelimit.Limit{Rate: 1000, Burst: 1000, Period: time.Second}
	})
	tenant := idgen.New()
	deptA, deptA1, deptB := idgen.New(), idgen.New(), idgen.New()
	e.iam.setChildren(deptA.String(), deptA1.String())
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	admin := e.user(t, tenant, "", principal.ScopeAll)
	selfID := idgen.New().String()
	self := e.user(t, tenant, selfID, principal.ScopeSelf)
	devices := []*scopeDevice{
		{name: "dev-a", org: deptA, creator: admin},
		{name: "dev-a1", org: deptA1, creator: admin},
		{name: "dev-b", org: deptB, creator: admin},
		{name: "dev-none", creator: admin},
		{name: "dev-self", creator: self},
	}
	all := make([]string, 0, len(devices))
	for _, d := range devices {
		resp := e.create(t, d.creator, product, d.name, func(pb *devicev1.Device) {
			if d.org != uuid.Nil {
				pb.Department = "departments/" + d.org.String()
			}
		})
		d.ref = resp.GetDevice().GetName()
		all = append(all, d.ref)
	}
	static := e.createGroup(t, admin, "全部设备", "")
	_, err := e.groups.AddDeviceGroupDevices(admin, &devicev1.AddDeviceGroupDevicesRequest{
		Name: static.GetName(), Devices: all,
	})
	require.NoError(t, err)
	dynamic := e.createGroup(t, admin, "带 dev 前缀", `device_name="dev*"`)
	// 他租户的攻击者在自己租户内有一台可见的设备，用它增删受害租户分组的成员
	attacker := idgen.New()
	attackerCtx := e.user(t, attacker, "", principal.ScopeAll)
	attackerProduct := e.putProduct(attacker, "b2C3d4E5f6G", productv1.NodeType_NODE_TYPE_DIRECT)
	attackerDev := e.create(t, attackerCtx, attackerProduct, "dev-attacker").GetDevice().GetName()

	users := []struct {
		name    string
		ctx     context.Context
		visible []string
	}{
		{"all", admin, []string{"dev-a", "dev-a1", "dev-b", "dev-none", "dev-self"}},
		{"org_and_below", e.user(t, tenant, "", principal.ScopeOrgAndBelow, deptA), []string{"dev-a", "dev-a1"}},
		{"org", e.user(t, tenant, "", principal.ScopeOrg, deptA), []string{"dev-a"}},
		{"custom", e.user(t, tenant, "", principal.ScopeCustom, deptB, deptA1), []string{"dev-a1", "dev-b"}},
		{"self", self, []string{"dev-self"}},
		{"unspecified", e.user(t, tenant, "", principal.ScopeUnspecified), nil},
		{"other_tenant", attackerCtx, nil},
	}
	for _, u := range users {
		t.Run(u.name, func(t *testing.T) {
			otherTenant := u.name == "other_tenant"
			// 分组本身：租户内共享，他租户不可见
			_, err := e.groups.GetDeviceGroup(u.ctx, &devicev1.GetDeviceGroupRequest{Name: static.GetName()})
			list, lerr := e.groups.ListDeviceGroups(u.ctx, &devicev1.ListDeviceGroupsRequest{})
			require.NoError(t, lerr)
			if otherTenant {
				assert.Equal(t, "DEVICE_GROUP_NOT_FOUND", reasonOfErr(err))
				assert.Empty(t, list.GetDeviceGroups())
			} else {
				require.NoError(t, err)
				assert.Len(t, list.GetDeviceGroups(), 2)
				got, err := e.groups.GetDeviceGroup(u.ctx, &devicev1.GetDeviceGroupRequest{Name: static.GetName()})
				require.NoError(t, err)
				assert.Equal(t, int32(5), got.GetMemberCount(), "member_count 是全组成员数")
			}

			// group= 的设备列表与调用方范围取交集（静态与动态）
			for _, g := range []*devicev1.DeviceGroup{static, dynamic} {
				names, err := e.listNames(t, u.ctx, groupFilter(g.GetName()))
				if otherTenant {
					_, _, md := errInfo(err)
					assert.Equal(t, "group_not_found at 0", md["field.filter"])
					continue
				}
				require.NoError(t, err)
				assert.Equal(t, u.visible, names, g.GetDisplayName())
			}

			before := map[string]groupState{
				static.GetName(): e.groupState(t, static.GetName()), dynamic.GetName(): e.groupState(t, dynamic.GetName()),
			}
			outbox, attackerOutbox := e.outbox(t, tenant), e.outbox(t, attacker)
			for _, d := range devices {
				visible := slices.Contains(u.visible, d.name)
				// device 过滤：可见时返回所在的静态分组，不可见时为空
				list, err := e.groups.ListDeviceGroups(u.ctx, &devicev1.ListDeviceGroupsRequest{
					Filter: `device="` + d.ref + `"`,
				})
				require.NoError(t, err)
				if visible {
					assert.Equal(t, []string{"全部设备"}, groupNames(list), d.name)
				} else {
					assert.Empty(t, list.GetDeviceGroups(), d.name)
					assert.Zero(t, list.GetTotalSize())
				}
				if visible {
					continue
				}
				// 写操作的 BOLA：整次请求 DEVICE_NOT_FOUND（metadata 为第一个不可见的设备）
				_, err = e.groups.RemoveDeviceGroupDevices(u.ctx, &devicev1.RemoveDeviceGroupDevicesRequest{
					Name: static.GetName(), Devices: []string{d.ref},
				})
				_, reason, md := errInfo(err)
				assert.Equal(t, "DEVICE_NOT_FOUND", reason, d.name)
				assert.Equal(t, d.ref, md["device"])
				_, err = e.groups.AddDeviceGroupDevices(u.ctx, &devicev1.AddDeviceGroupDevicesRequest{
					Name: static.GetName(), Devices: []string{d.ref},
				})
				assert.Equal(t, "DEVICE_NOT_FOUND", reasonOfErr(err), d.name)
			}
			// 他租户用自己租户内可见的设备增删受害租户的分组：设备检查通过，分组在调用方租户内（RLS）不存在
			if otherTenant {
				_, aerr := e.groups.AddDeviceGroupDevices(u.ctx, &devicev1.AddDeviceGroupDevicesRequest{
					Name: static.GetName(), Devices: []string{attackerDev},
				})
				_, rerr := e.groups.RemoveDeviceGroupDevices(u.ctx, &devicev1.RemoveDeviceGroupDevicesRequest{
					Name: static.GetName(), Devices: []string{attackerDev},
				})
				for _, err := range []error{aerr, rerr} {
					_, reason, md := errInfo(err)
					assert.Equal(t, "DEVICE_GROUP_NOT_FOUND", reason)
					assert.Equal(t, static.GetName(), md["device_group"])
				}
			}
			// 修改动态条件与删除分组只允许全部范围（全部范围的写操作在矩阵之后验证）；他租户按分组不存在处理
			if u.name != "all" {
				_, uerr := e.groups.UpdateDeviceGroup(u.ctx, &devicev1.UpdateDeviceGroupRequest{
					DeviceGroup: &devicev1.DeviceGroup{Name: dynamic.GetName(), Filter: "state=STATE_ONLINE"},
				})
				_, derr := e.groups.DeleteDeviceGroup(u.ctx, &devicev1.DeleteDeviceGroupRequest{Name: static.GetName()})
				for _, err := range []error{uerr, derr} {
					_, reason, md := errInfo(err)
					if otherTenant {
						assert.Equal(t, "DEVICE_GROUP_NOT_FOUND", reason)
						continue
					}
					assert.Equal(t, errorx.ReasonPermissionDenied, reason)
					assert.Equal(t, "data_scope", md["check"])
				}
			}
			for name, st := range before {
				assert.Equal(t, st, e.groupState(t, name), "分组行与成员不变："+name)
			}
			assert.Equal(t, outbox, e.outbox(t, tenant), "没有审计")
			assert.Equal(t, attackerOutbox, e.outbox(t, attacker), "调用方租户也没有审计")
		})
	}

	// 全部范围的调用方可以修改动态条件与删除分组
	_, err = e.groups.UpdateDeviceGroup(admin, &devicev1.UpdateDeviceGroupRequest{
		DeviceGroup: &devicev1.DeviceGroup{Name: dynamic.GetName(), Filter: "state=STATE_ONLINE"},
	})
	require.NoError(t, err)
	_, err = e.groups.DeleteDeviceGroup(admin, &devicev1.DeleteDeviceGroupRequest{Name: static.GetName()})
	require.NoError(t, err)
}

// TestDeviceGroupRateLimited 核对成员增删按租户经 ratelimit.batch 限流（D16）：超出时返回 RATE_LIMITED（metadata
// retry_after_ms），在事务之前判定，没有成员变化与审计；其他租户不受影响。
func TestDeviceGroupRateLimited(t *testing.T) {
	e := newGroupEnv(t, func(c *conf.Config) {
		c.RateLimit.Batch = ratelimit.Limit{Rate: 1, Burst: 1, Period: time.Hour}
	})
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	g := e.createGroup(t, ctx, "g", "")
	dev := e.create(t, ctx, product, "dev-0001").GetDevice().GetName()
	_, err := e.groups.AddDeviceGroupDevices(ctx, &devicev1.AddDeviceGroupDevicesRequest{
		Name: g.GetName(), Devices: []string{dev},
	})
	require.NoError(t, err)
	before, outbox := e.groupState(t, g.GetName()), e.outbox(t, tenant)
	_, err = e.groups.RemoveDeviceGroupDevices(ctx, &devicev1.RemoveDeviceGroupDevicesRequest{
		Name: g.GetName(), Devices: []string{dev},
	})
	_, reason, md := errInfo(err)
	assert.Equal(t, errorx.ReasonRateLimited, reason)
	assert.NotEmpty(t, md["retry_after_ms"])
	assert.Equal(t, before, e.groupState(t, g.GetName()), "没有成员变化")
	assert.Equal(t, outbox, e.outbox(t, tenant), "没有审计")

	other := idgen.New()
	otherCtx := e.user(t, other, "", principal.ScopeAll)
	og := e.createGroup(t, otherCtx, "g", "")
	_, err = e.groups.AddDeviceGroupDevices(otherCtx, &devicev1.AddDeviceGroupDevicesRequest{
		Name: og.GetName(), Devices: []string{"devices/" + idgen.New().String()},
	})
	assert.Equal(t, "DEVICE_NOT_FOUND", reasonOfErr(err), "按租户限流，其他租户不受影响")
}

// TestDeviceGroupMembersVsDeleteDevice 经 gRPC 并发执行「添加成员 / 删除设备」（真实用例与默认的事务重试）：删除提交后
// 没有孤儿成员，member_count 等于成员行数。
func TestDeviceGroupMembersVsDeleteDevice(t *testing.T) {
	e := newGroupEnv(t)
	tenant := idgen.New()
	product := e.putProduct(tenant, "a1B2c3D4e5F", productv1.NodeType_NODE_TYPE_DIRECT)
	ctx := e.user(t, tenant, "", principal.ScopeAll)
	g := e.createGroup(t, ctx, "g", "")
	for round := range 5 {
		names := make([]string, 0, 3)
		for i := range 3 {
			names = append(names, e.create(t, ctx, product, fmt.Sprintf("r%d-%04d", round, i)).GetDevice().GetName())
		}
		var addErr, delErr error
		var wg sync.WaitGroup
		wg.Go(func() {
			_, addErr = e.groups.AddDeviceGroupDevices(ctx, &devicev1.AddDeviceGroupDevicesRequest{
				Name: g.GetName(), Devices: names,
			})
		})
		wg.Go(func() {
			_, delErr = e.devices.DeleteDevice(ctx, &devicev1.DeleteDeviceRequest{Name: names[1]})
		})
		wg.Wait()
		require.NoError(t, delErr)
		if addErr != nil {
			assert.Equal(t, "DEVICE_NOT_FOUND", reasonOfErr(addErr))
		}
	}
	st := e.groupState(t, g.GetName())
	assert.Equal(t, int64(len(st.Members)), st.MemberCount, "member_count 等于成员行数")
	var orphans int
	require.NoError(t, e.admin.QueryRow(t.Context(), `SELECT count(*) FROM device_group_member m
JOIN device d ON d.id = m.device_id WHERE d.deleted_at IS NOT NULL`).Scan(&orphans))
	assert.Zero(t, orphans, "没有已删除设备的成员行")
}
