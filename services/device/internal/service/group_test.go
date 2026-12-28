package service

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

// groupSvcEnv 是 DeviceGroupService 的测试环境：真实用例 + mock 仓储。
type groupSvcEnv struct {
	groups  *mock.MockGroupRepo
	usage   *mock.MockGroupUsageRepo
	auditor *mock.MockAuditor
	svc     *DeviceGroupService
}

func newGroupSvcEnv(t *testing.T) *groupSvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &groupSvcEnv{
		groups: mock.NewMockGroupRepo(ctrl), usage: mock.NewMockGroupUsageRepo(ctrl), auditor: mock.NewMockAuditor(ctrl),
	}
	uc := biz.NewGroupUsecase(biz.GroupDeps{
		Journal: &scopeRecorder{},
		Tx:      directTx{}, Auditor: e.auditor, IDs: &seqIDs{}, Groups: e.groups, Usage: e.usage, Scope: passScope{},
		BatchLimiter: noLimit{}, Metrics: nopMetrics{},
		Quota: biz.GroupQuota{GroupsPerTenant: 10, DevicesPerStaticGroup: 100},
	})
	pager, err := pagination.NewPager(strings.Repeat("k", 32), "")
	require.NoError(t, err)
	e.svc = NewDeviceGroupService(uc, pager)
	return e
}

func svcGroup(i int) *biz.DeviceGroup {
	return &biz.DeviceGroup{
		ID:       uuid.MustParse(fmt.Sprintf("0193a1b2-0000-7000-8000-0000000002%02d", i)),
		TenantID: convTenant, DisplayName: "g", Type: biz.GroupTypeStatic, Revision: 2, CreatedAt: convNow,
		UpdatedAt: convNow,
	}
}

// TestListDeviceGroupsPaging 覆盖 offset 令牌：多取一条判断下一页；过滤或排序变化后旧令牌失效；device 过滤解析为设备 ID。
func TestListDeviceGroupsPaging(t *testing.T) {
	t.Parallel()
	e := newGroupSvcEnv(t)
	ctx := svcCtx(principal.ScopeAll)
	e.groups.EXPECT().ListGroups(gomock.Any(), convTenant, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ uuid.UUID, q biz.GroupQuery) ([]*biz.DeviceGroup, error) {
			assert.Equal(t, int32(3), q.Page.Limit, "多取一条")
			return []*biz.DeviceGroup{svcGroup(1), svcGroup(2), svcGroup(3)}, nil
		})
	e.groups.EXPECT().CountGroups(gomock.Any(), convTenant, gomock.Any()).Return(int64(5), nil)
	resp, err := e.svc.ListDeviceGroups(ctx, &devicev1.ListDeviceGroupsRequest{PageSize: 2, Filter: "type=TYPE_STATIC"})
	require.NoError(t, err)
	assert.Len(t, resp.GetDeviceGroups(), 2)
	assert.Equal(t, int32(5), resp.GetTotalSize())
	require.NotEmpty(t, resp.GetNextPageToken())

	e.groups.EXPECT().ListGroups(gomock.Any(), convTenant, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ uuid.UUID, q biz.GroupQuery) ([]*biz.DeviceGroup, error) {
			assert.Equal(t, int64(2), q.Page.Offset)
			return []*biz.DeviceGroup{svcGroup(3)}, nil
		})
	e.groups.EXPECT().CountGroups(gomock.Any(), convTenant, gomock.Any()).Return(int64(5), nil)
	next, err := e.svc.ListDeviceGroups(ctx, &devicev1.ListDeviceGroupsRequest{
		PageSize: 2, Filter: "type=TYPE_STATIC", PageToken: resp.GetNextPageToken(),
	})
	require.NoError(t, err)
	assert.Len(t, next.GetDeviceGroups(), 1)
	assert.Empty(t, next.GetNextPageToken())

	for _, req := range []*devicev1.ListDeviceGroupsRequest{
		{PageSize: 2, Filter: "type=TYPE_DYNAMIC", PageToken: resp.GetNextPageToken()},
		{PageSize: 2, Filter: "type=TYPE_STATIC", OrderBy: "display_name", PageToken: resp.GetNextPageToken()},
	} {
		_, err := e.svc.ListDeviceGroups(ctx, req)
		assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err), "条件变化后旧令牌失效")
	}

	// device 过滤：设备可见时按设备 ID 查询
	dev := uuid.MustParse("0193a1b2-0000-7000-8000-0000000000d9")
	e.groups.EXPECT().DeviceOwners(gomock.Any(), convTenant, []uuid.UUID{dev}, false).
		Return(map[uuid.UUID]biz.Owner{dev: {TenantID: convTenant}}, nil)
	e.groups.EXPECT().ListGroups(gomock.Any(), convTenant, gomock.Any()).DoAndReturn(
		func(_ context.Context, _ uuid.UUID, q biz.GroupQuery) ([]*biz.DeviceGroup, error) {
			assert.Equal(t, []uuid.UUID{dev}, q.DeviceIDs)
			assert.Empty(t, q.Filter)
			return nil, nil
		})
	e.groups.EXPECT().CountGroups(gomock.Any(), convTenant, gomock.Any()).Return(int64(0), nil)
	_, err = e.svc.ListDeviceGroups(ctx, &devicev1.ListDeviceGroupsRequest{Filter: `device="devices/` + dev.String() + `"`})
	require.NoError(t, err)
}

// TestUpdateDeviceGroupStarClears 覆盖 "*" 掩码：未提供的 description 被清空，显示名保留请求中的值。
func TestUpdateDeviceGroupStarClears(t *testing.T) {
	t.Parallel()
	e := newGroupSvcEnv(t)
	cur := svcGroup(1)
	cur.Description = "旧描述"
	e.groups.EXPECT().GetGroup(gomock.Any(), convTenant, cur.ID, biz.LockUpdate).Return(cur, nil)
	e.groups.EXPECT().UpdateGroup(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, g *biz.DeviceGroup) (*biz.DeviceGroup, error) {
			c := g.Clone()
			c.Revision++
			return c, nil
		})
	e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil)
	out, err := e.svc.UpdateDeviceGroup(svcCtx(principal.ScopeAll), &devicev1.UpdateDeviceGroupRequest{
		DeviceGroup: &devicev1.DeviceGroup{Name: DeviceGroupName(cur.ID), DisplayName: "g", Etag: `"2"`},
		UpdateMask:  &fieldmaskpb.FieldMask{Paths: []string{"*"}},
	})
	require.NoError(t, err)
	assert.Empty(t, out.GetDescription())
	assert.Equal(t, `"3"`, out.GetEtag())
}

// TestDeviceGroupServiceFlow 覆盖创建、读取、删除与成员增删的转换（业务规则由 biz 单测覆盖）。
func TestDeviceGroupServiceFlow(t *testing.T) {
	t.Parallel()
	e := newGroupSvcEnv(t)
	ctx := svcCtx(principal.ScopeAll)
	e.groups.EXPECT().InsertGroup(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, g *biz.DeviceGroup) (*biz.DeviceGroup, error) { return g.Clone(), nil })
	e.usage.EXPECT().AddGroups(gomock.Any(), convTenant, 1, 10).Return(nil)
	e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	created, err := e.svc.CreateDeviceGroup(ctx, &devicev1.CreateDeviceGroupRequest{DeviceGroup: &devicev1.DeviceGroup{
		DisplayName: "上海", Type: devicev1.DeviceGroup_TYPE_DYNAMIC, Filter: `tags.region="sh"`,
	}})
	require.NoError(t, err)
	assert.Equal(t, `tags.region = "sh"`, created.GetFilter(), "输出规范形式")

	g := svcGroup(2)
	e.groups.EXPECT().GetGroup(gomock.Any(), convTenant, g.ID, biz.LockNone).Return(g, nil)
	got, err := e.svc.GetDeviceGroup(ctx, &devicev1.GetDeviceGroupRequest{Name: DeviceGroupName(g.ID)})
	require.NoError(t, err)
	assert.Equal(t, devicev1.DeviceGroup_TYPE_STATIC, got.GetType())

	dev := uuid.MustParse("0193a1b2-0000-7000-8000-0000000000d9")
	owners := map[uuid.UUID]biz.Owner{dev: {TenantID: convTenant}}
	e.groups.EXPECT().DeviceOwners(gomock.Any(), convTenant, []uuid.UUID{dev}, true).Return(owners, nil).Times(2)
	e.groups.EXPECT().GetGroup(gomock.Any(), convTenant, g.ID, biz.LockUpdate).Return(g, nil).Times(3)
	e.groups.EXPECT().AddMembers(gomock.Any(), convTenant, g.ID, []uuid.UUID{dev}, 100).
		Return([]uuid.UUID{dev}, int64(4), nil)
	added, err := e.svc.AddDeviceGroupDevices(ctx, &devicev1.AddDeviceGroupDevicesRequest{
		Name: DeviceGroupName(g.ID), Devices: []string{DeviceName(dev)},
	})
	require.NoError(t, err)
	assert.Equal(t, int32(1), added.GetAddedCount())
	assert.Equal(t, int32(4), added.GetMemberCount())
	e.groups.EXPECT().RemoveMembers(gomock.Any(), convTenant, g.ID, []uuid.UUID{dev}).Return(nil, int64(4), nil)
	removed, err := e.svc.RemoveDeviceGroupDevices(ctx, &devicev1.RemoveDeviceGroupDevicesRequest{
		Name: DeviceGroupName(g.ID), Devices: []string{DeviceName(dev)},
	})
	require.NoError(t, err)
	assert.Zero(t, removed.GetRemovedCount())
	assert.Equal(t, int32(4), removed.GetMemberCount())

	e.groups.EXPECT().DeleteGroup(gomock.Any(), convTenant, g.ID).Return(g, nil)
	e.usage.EXPECT().RemoveGroups(gomock.Any(), convTenant, 1).Return(nil)
	_, err = e.svc.DeleteDeviceGroup(ctx, &devicev1.DeleteDeviceGroupRequest{Name: DeviceGroupName(g.ID), Etag: `"2"`})
	require.NoError(t, err)
}

func TestDeviceGroupServiceRequestErrors(t *testing.T) {
	t.Parallel()
	e := newGroupSvcEnv(t)
	ctx := svcCtx(principal.ScopeAll)
	bad := "deviceGroups/x"
	calls := map[string]func(ctx context.Context) error{
		"get": func(ctx context.Context) error {
			_, err := e.svc.GetDeviceGroup(ctx, &devicev1.GetDeviceGroupRequest{Name: bad})
			return err
		},
		"update": func(ctx context.Context) error {
			_, err := e.svc.UpdateDeviceGroup(ctx, &devicev1.UpdateDeviceGroupRequest{
				DeviceGroup: &devicev1.DeviceGroup{Name: bad, Description: "x"},
			})
			return err
		},
		"delete": func(ctx context.Context) error {
			_, err := e.svc.DeleteDeviceGroup(ctx, &devicev1.DeleteDeviceGroupRequest{Name: bad})
			return err
		},
		"add": func(ctx context.Context) error {
			_, err := e.svc.AddDeviceGroupDevices(ctx, &devicev1.AddDeviceGroupDevicesRequest{
				Name: bad, Devices: []string{DeviceName(convID)},
			})
			return err
		},
		"remove": func(ctx context.Context) error {
			_, err := e.svc.RemoveDeviceGroupDevices(ctx, &devicev1.RemoveDeviceGroupDevicesRequest{
				Name: bad, Devices: []string{DeviceName(convID)},
			})
			return err
		},
	}
	for name, call := range calls {
		assert.Equal(t, "DEVICE_GROUP_NOT_FOUND", errorx.ReasonOf(call(ctx)), name)
		assert.Equal(t, errorx.ReasonUnauthenticated, errorx.ReasonOf(call(context.Background())), name+" 无主体")
	}
	_, err := e.svc.ListDeviceGroups(context.Background(), &devicev1.ListDeviceGroupsRequest{})
	assert.Equal(t, errorx.ReasonUnauthenticated, errorx.ReasonOf(err))
	_, err = e.svc.CreateDeviceGroup(context.Background(), &devicev1.CreateDeviceGroupRequest{})
	assert.Equal(t, errorx.ReasonUnauthenticated, errorx.ReasonOf(err))
	_, err = e.svc.ListDeviceGroups(ctx, &devicev1.ListDeviceGroupsRequest{Filter: "size=1"})
	assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	_, err = e.svc.ListDeviceGroups(ctx, &devicev1.ListDeviceGroupsRequest{PageToken: "bad"})
	assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))

	name := DeviceGroupName(convGroup)
	_, err = e.svc.AddDeviceGroupDevices(ctx, &devicev1.AddDeviceGroupDevicesRequest{
		Name: name, Devices: []string{"devices/x"},
	})
	assert.Equal(t, "DEVICE_NOT_FOUND", errorx.ReasonOf(err), "设备资源名非法按不存在处理")
	_, err = e.svc.UpdateDeviceGroup(ctx, &devicev1.UpdateDeviceGroupRequest{
		DeviceGroup: &devicev1.DeviceGroup{Name: name, Description: "x"},
		UpdateMask:  &fieldmaskpb.FieldMask{Paths: []string{"type"}},
	})
	assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	_, err = e.svc.UpdateDeviceGroup(ctx, &devicev1.UpdateDeviceGroupRequest{
		DeviceGroup: &devicev1.DeviceGroup{Name: name, Description: "x", Etag: "bad"},
	})
	assert.Equal(t, errorx.ReasonConflict, errorx.ReasonOf(err), "etag 无法解析时按不匹配处理")
	_, err = e.svc.DeleteDeviceGroup(ctx, &devicev1.DeleteDeviceGroupRequest{Name: name, Etag: "bad"})
	assert.Equal(t, errorx.ReasonConflict, errorx.ReasonOf(err))

	// DSL 错误映射为 field.filter（含 group_in_group_filter）
	_, err = e.svc.CreateDeviceGroup(ctx, &devicev1.CreateDeviceGroupRequest{DeviceGroup: &devicev1.DeviceGroup{
		DisplayName: "g", Type: devicev1.DeviceGroup_TYPE_DYNAMIC, Filter: `group="` + name + `"`,
	}})
	var xe *errorx.Error
	require.ErrorAs(t, err, &xe)
	assert.Equal(t, "group_in_group_filter at 0", xe.Metadata()["field.filter"])
	e.groups.EXPECT().GetGroup(gomock.Any(), convTenant, convGroup, biz.LockUpdate).Return(&biz.DeviceGroup{
		ID: convGroup, TenantID: convTenant, DisplayName: "g", Type: biz.GroupTypeDynamic, Filter: "state = STATE_ONLINE",
		Revision: 1,
	}, nil)
	_, err = e.svc.UpdateDeviceGroup(ctx, &devicev1.UpdateDeviceGroupRequest{
		DeviceGroup: &devicev1.DeviceGroup{Name: name, Filter: "state="},
	})
	require.ErrorAs(t, err, &xe)
	assert.Contains(t, xe.Metadata()["field.filter"], "syntax at")
}
