package service

import (
	"cmp"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// svcTarget 返回第 i 台设备。
func svcTarget(i int) biz.DeviceTarget {
	return biz.DeviceTarget{
		DeviceID:  uuid.MustParse(fmt.Sprintf("0193a1b2-0000-7000-8000-0000000003%02d", i)),
		ProductID: convOrg, DeviceName: fmt.Sprintf("dev-%04d", i), CreatedAt: convNow.Add(time.Duration(i) * time.Millisecond),
	}
}

func svcTargets(from, to int) []biz.DeviceTarget {
	out := make([]biz.DeviceTarget, 0, to-from)
	for i := from; i < to; i++ {
		out = append(out, svcTarget(i))
	}
	return out
}

// allScopeReq 是数据范围为全部的快照。
func allScopeReq() *devicev1.TargetScope {
	return &devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_ALL}
}

// TestTargetScopeGrantValidation 确保旧请求仍按原范围解析，只有明确的主体能携带角色和授权动作。
func TestTargetScopeGrantValidation(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	user, app := "user:"+convID.String(), "app:"+convOrg.String()
	roles := make([]string, 51)
	for i := range roles {
		roles[i] = fmt.Sprintf("role_%02d", i)
	}
	const read = iamv1.ResourceGrantAction_RESOURCE_GRANT_ACTION_READ
	for _, tc := range []struct {
		name, subject string
		roles         []string
		action        iamv1.ResourceGrantAction
		valid         bool
	}{
		{"旧快照", "", nil, 0, true},
		{"未指定动作", user, roles[:1], 0, true},
		{"用户读取", user, nil, read, true},
		{"应用控制", app, roles[:50], iamv1.ResourceGrantAction_RESOURCE_GRANT_ACTION_CONTROL, true},
		{"资料更新", user, roles[:1], iamv1.ResourceGrantAction_RESOURCE_GRANT_ACTION_UPDATE, true},
		{"缺少主体", "", nil, read, false},
		{"只有角色", "", roles[:1], 0, false},
		{"服务主体", "service:" + convID.String(), nil, read, false},
		{"错误标识", "user:" + strings.Repeat("-", 36), nil, read, false},
		{"角色超限", app, roles, read, false},
		{"重复角色", app, []string{"role_a", "role_a"}, read, false},
		{"无效角色", app, []string{"*"}, read, false},
		{"未知动作", user, nil, 4, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scope := &devicev1.TargetScope{
				DataScope: iamv1.DataScope_DATA_SCOPE_SELF, Creator: cmp.Or(tc.subject, user),
				Subject: tc.subject, RoleCodes: tc.roles, Action: tc.action,
			}
			err := v.Validate(scope)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.ErrorAs(t, err, new(*protovalidate.ValidationError))
			}
		})
	}
}

// TestJobShadowRejectsResourceGrants 限制批量写入只按快照中的原有数据范围判断。
func TestJobShadowRejectsResourceGrants(t *testing.T) {
	t.Parallel()
	user := "user:" + convID.String()
	req := &devicev1.WriteJobShadowRequest{
		TenantId: convTenant.String(), JobId: convID.String(),
		Desired: []byte(`{"level":1}`),
		Items:   []*devicev1.JobShadowItem{{ExecutionId: convID.String(), DeviceId: convOrg.String()}},
		Scope:   &devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_SELF, Creator: user},
	}
	require.NoError(t, protovalidate.Validate(req))
	for _, scope := range []*devicev1.TargetScope{
		{Subject: user},
		{Subject: user, RoleCodes: []string{"tenant_admin"}},
		{Subject: user, Action: iamv1.ResourceGrantAction_RESOURCE_GRANT_ACTION_CONTROL},
	} {
		require.NoError(t, protovalidate.Validate(scope))
		req.Scope = scope
		require.ErrorAs(t, protovalidate.Validate(req), new(*protovalidate.ValidationError))
	}
}

func filterReq(filter string, size int32, token string) *devicev1.ResolveDeviceTargetsRequest {
	return &devicev1.ResolveDeviceTargetsRequest{
		TenantId: convTenant.String(), Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: filter},
		Scope: allScopeReq(), PageSize: size, PageToken: token,
	}
}

// TestResolveDeviceTargetsPageSize 覆盖第 6.11 节的页大小：page_size=0 取 1000，1000 不被截断（不套用管理列表的 20 / 500）。
func TestResolveDeviceTargetsPageSize(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		size  int32
		limit int32
	}{{0, 1001}, {1000, 1001}, {1, 2}, {600, 601}} {
		e := newInternalSvcEnv(t)
		e.targets.EXPECT().ListTargets(gomock.Any(), convTenant, gomock.Any(), gomock.Any(), gomock.Any(), tt.limit).
			Return(nil, nil)
		resp, err := e.svc.ResolveDeviceTargets(context.Background(), filterReq(`tags.a:*`, tt.size, ""))
		require.NoError(t, err, "page_size=%d", tt.size)
		assert.Empty(t, resp.GetNextPageToken())
	}
}

// TestResolveDeviceTargetsToken 覆盖键集令牌：令牌带上一页最后一台设备的 (created_at, id)；租户、目标（按规范形式）
// 或范围快照不同时旧令牌失效；部门的顺序不影响令牌。
func TestResolveDeviceTargetsToken(t *testing.T) {
	t.Parallel()
	e := newInternalSvcEnv(t)
	var afters []*biz.DeviceCursor
	e.targets.EXPECT().ListTargets(gomock.Any(), convTenant, gomock.Any(), gomock.Any(), gomock.Any(), int32(3)).
		DoAndReturn(func(_ context.Context, _ uuid.UUID, _ *biz.DeviceFilter, _ authz.ScopeFilter,
			after *biz.DeviceCursor, _ int32,
		) ([]biz.DeviceTarget, error) {
			afters = append(afters, after)
			if after == nil {
				return svcTargets(0, 3), nil
			}
			return svcTargets(2, 3), nil
		}).Times(2)
	page1, err := e.svc.ResolveDeviceTargets(context.Background(), filterReq(`tags.a="b"`, 2, ""))
	require.NoError(t, err)
	assert.Equal(t, []*devicev1.DeviceTarget{
		{DeviceId: svcTarget(0).DeviceID.String(), ProductId: convOrg.String(), DeviceName: "dev-0000", Disabled: new(false), CreateTime: timestamppb.New(svcTarget(0).CreatedAt)},
		{DeviceId: svcTarget(1).DeviceID.String(), ProductId: convOrg.String(), DeviceName: "dev-0001", Disabled: new(false), CreateTime: timestamppb.New(svcTarget(1).CreatedAt)},
	}, page1.GetTargets())
	require.NotEmpty(t, page1.GetNextPageToken())
	assert.Zero(t, page1.GetExcludedCount())

	page2, err := e.svc.ResolveDeviceTargets(context.Background(), filterReq(`tags.a = "b"`, 2, page1.GetNextPageToken()))
	require.NoError(t, err, "同义写法的规范形式相同，令牌仍有效")
	assert.Len(t, page2.GetTargets(), 1)
	assert.Empty(t, page2.GetNextPageToken())
	require.Len(t, afters, 2)
	assert.Equal(t, svcTarget(1).DeviceID, afters[1].ID)
	assert.True(t, svcTarget(1).CreatedAt.Equal(afters[1].CreatedAt))

	token := page1.GetNextPageToken()
	for name, req := range map[string]*devicev1.ResolveDeviceTargetsRequest{
		"other_filter": filterReq(`tags.a="c"`, 2, token),
		"other_tenant": func() *devicev1.ResolveDeviceTargetsRequest {
			r := filterReq(`tags.a="b"`, 2, token)
			r.TenantId = convOrg.String()
			return r
		}(),
		"other_scope": func() *devicev1.ResolveDeviceTargetsRequest {
			r := filterReq(`tags.a="b"`, 2, token)
			r.Scope = &devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_SELF, Creator: "user:x"}
			return r
		}(),
		"other_kind": {
			TenantId: convTenant.String(), Scope: allScopeReq(), PageToken: token,
			Target: &devicev1.ResolveDeviceTargetsRequest_Group{Group: "deviceGroups/" + convID.String()},
		},
		"garbage": filterReq(`tags.a="b"`, 2, "garbage"),
	} {
		_, err := e.svc.ResolveDeviceTargets(context.Background(), req)
		assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err), name)
	}

	// 部门顺序不同的同一快照
	scoped := func(orgs ...string) *devicev1.ResolveDeviceTargetsRequest {
		r := filterReq("", 2, "")
		r.Target = &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: `tags.a="b"`}
		r.Scope = &devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_CUSTOM, DepartmentIds: orgs}
		return r
	}
	a, b := convOrg.String(), convID.String()
	assert.Equal(t, targetsHash(t, scoped(a, b)), targetsHash(t, scoped(b, a)))
	assert.NotEqual(t, targetsHash(t, scoped(a)), targetsHash(t, scoped(a, b)))
	assert.Equal(t, targetsHash(t, scoped(a, b)), targetsHash(t, scoped(strings.ToUpper(a), b)),
		"部门 ID 按规范形式进入令牌摘要")
	idsReq := func(ids ...string) *devicev1.ResolveDeviceTargetsRequest {
		return &devicev1.ResolveDeviceTargetsRequest{
			TenantId: convTenant.String(), Scope: allScopeReq(),
			Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{DeviceIds: &devicev1.DeviceIdList{DeviceIds: ids}},
		}
	}
	assert.Equal(t, targetsHash(t, idsReq(a, b)), targetsHash(t, idsReq(strings.ToUpper(a), b)),
		"设备 ID 按规范形式进入令牌摘要")
}

// TestTargetScopeCanonical 覆盖 UUID 的规范化：大写的设备 ID 与部门 ID 按小写标准形式交给 biz；大小写不同的同一 UUID
// 视为重复，返回 INVALID_ARGUMENT（protovalidate 的 unique 按原字符串比较，拦不住这种写法）。
func TestTargetScopeCanonical(t *testing.T) {
	t.Parallel()
	upper := strings.ToUpper(convOrg.String())
	snap, err := snapshotFromProto(&devicev1.TargetScope{
		DataScope: iamv1.DataScope_DATA_SCOPE_CUSTOM, DepartmentIds: []string{upper, convID.String()},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{convOrg.String(), convID.String()}, snap.DepartmentIDs)

	e := newInternalSvcEnv(t)
	e.targets.EXPECT().DevicesByIDs(gomock.Any(), convTenant, []uuid.UUID{convOrg, convID}, gomock.Any()).
		Return(map[uuid.UUID]biz.DeviceTarget{convOrg: svcTarget(0)}, nil)
	resp, err := e.svc.ResolveDeviceTargets(context.Background(), &devicev1.ResolveDeviceTargetsRequest{
		TenantId: convTenant.String(), Scope: allScopeReq(),
		Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{
			DeviceIds: &devicev1.DeviceIdList{DeviceIds: []string{upper, convID.String()}},
		},
	})
	require.NoError(t, err)
	assert.Len(t, resp.GetTargets(), 1)
	assert.Equal(t, int32(1), resp.GetExcludedCount())
}

// targetsHash 返回请求的令牌摘要输入（用于比较）。
func targetsHash(t *testing.T, req *devicev1.ResolveDeviceTargetsRequest) string {
	t.Helper()
	e := newInternalSvcEnv(t)
	var in biz.TargetsInput
	var err error
	in.Scope, err = snapshotFromProto(req.GetScope())
	require.NoError(t, err)
	parts, err := e.svc.targetsFromProto(req, &in)
	require.NoError(t, err)
	return fmt.Sprint(append(parts, snapshotHash(in.Scope)...))
}

func TestResolveDeviceTargetsGroupAndLists(t *testing.T) {
	t.Parallel()
	groupID := convID
	t.Run("static_group_token", func(t *testing.T) {
		t.Parallel()
		e := newInternalSvcEnv(t)
		e.groups.EXPECT().GetGroup(gomock.Any(), convTenant, groupID, biz.LockNone).
			Return(&biz.DeviceGroup{ID: groupID, Type: biz.GroupTypeStatic}, nil).Times(2)
		e.targets.EXPECT().ListGroupMembers(gomock.Any(), convTenant, groupID, gomock.Any(), uuid.Nil, int32(2)).
			Return(svcTargets(0, 2), nil)
		e.targets.EXPECT().ListGroupMembers(gomock.Any(), convTenant, groupID, gomock.Any(), svcTarget(0).DeviceID,
			int32(2)).Return(svcTargets(1, 2), nil)
		req := &devicev1.ResolveDeviceTargetsRequest{
			TenantId: convTenant.String(), Scope: allScopeReq(), PageSize: 1,
			Target: &devicev1.ResolveDeviceTargetsRequest_Group{Group: "deviceGroups/" + groupID.String()},
		}
		page1, err := e.svc.ResolveDeviceTargets(context.Background(), req)
		require.NoError(t, err)
		require.NotEmpty(t, page1.GetNextPageToken())
		req.PageToken = page1.GetNextPageToken()
		page2, err := e.svc.ResolveDeviceTargets(context.Background(), req)
		require.NoError(t, err)
		assert.Equal(t, svcTarget(1).DeviceID.String(), page2.GetTargets()[0].GetDeviceId())
		assert.Empty(t, page2.GetNextPageToken())
	})
	t.Run("device_ids_offset_token", func(t *testing.T) {
		t.Parallel()
		e := newInternalSvcEnv(t)
		ids := []string{svcTarget(0).DeviceID.String(), svcTarget(1).DeviceID.String(), svcTarget(2).DeviceID.String()}
		e.targets.EXPECT().DevicesByIDs(gomock.Any(), convTenant, []uuid.UUID{svcTarget(0).DeviceID, svcTarget(1).DeviceID},
			gomock.Any()).Return(map[uuid.UUID]biz.DeviceTarget{svcTarget(1).DeviceID: svcTarget(1)}, nil)
		e.targets.EXPECT().DevicesByIDs(gomock.Any(), convTenant, []uuid.UUID{svcTarget(2).DeviceID}, gomock.Any()).
			Return(map[uuid.UUID]biz.DeviceTarget{}, nil)
		req := &devicev1.ResolveDeviceTargetsRequest{
			TenantId: convTenant.String(), Scope: allScopeReq(), PageSize: 2,
			Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{DeviceIds: &devicev1.DeviceIdList{DeviceIds: ids}},
		}
		page1, err := e.svc.ResolveDeviceTargets(context.Background(), req)
		require.NoError(t, err)
		assert.Len(t, page1.GetTargets(), 1)
		assert.Equal(t, int32(1), page1.GetExcludedCount())
		req.PageToken = page1.GetNextPageToken()
		page2, err := e.svc.ResolveDeviceTargets(context.Background(), req)
		require.NoError(t, err)
		assert.Empty(t, page2.GetTargets())
		assert.Equal(t, int32(1), page2.GetExcludedCount())
		assert.Empty(t, page2.GetNextPageToken())
	})
	t.Run("device_names", func(t *testing.T) {
		t.Parallel()
		e := newInternalSvcEnv(t)
		e.refs.EXPECT().ProductIDs(gomock.Any(), convTenant, []string{"a1B2c3D4e5F"}).
			Return(map[string]uuid.UUID{"a1B2c3D4e5F": convOrg}, nil)
		e.targets.EXPECT().DevicesByNames(gomock.Any(), convTenant, convOrg, []string{"dev-0001", "dev-0002"},
			gomock.Any()).Return(map[string]biz.DeviceTarget{"dev-0002": svcTarget(2)}, nil)
		resp, err := e.svc.ResolveDeviceTargets(context.Background(), &devicev1.ResolveDeviceTargetsRequest{
			TenantId: convTenant.String(), Scope: allScopeReq(),
			Target: &devicev1.ResolveDeviceTargetsRequest_DeviceNames{DeviceNames: &devicev1.DeviceNameList{
				ProductKey: "a1B2c3D4e5F", DeviceNames: []string{"dev-0001", "dev-0002"},
			}},
		})
		require.NoError(t, err)
		assert.Equal(t, []*devicev1.DeviceTarget{
			{DeviceId: svcTarget(2).DeviceID.String(), ProductId: convOrg.String(), DeviceName: "dev-0002", Disabled: new(false), CreateTime: timestamppb.New(svcTarget(2).CreatedAt)},
		}, resp.GetTargets())
		assert.Equal(t, int32(1), resp.GetExcludedCount())
	})
}

func TestResolveDeviceTargetsInvalid(t *testing.T) {
	t.Parallel()
	e := newInternalSvcEnv(t)
	for name, tt := range map[string]struct {
		req    *devicev1.ResolveDeviceTargetsRequest
		reason string
		field  string
	}{
		"bad_tenant": {
			req:    &devicev1.ResolveDeviceTargetsRequest{TenantId: "x", Scope: allScopeReq()},
			reason: errorx.ReasonInvalidArgument, field: "tenant_id",
		},
		"bad_filter": {req: filterReq(`nope="x"`, 0, ""), reason: errorx.ReasonInvalidArgument, field: "filter"},
		"bad_group": {
			req: &devicev1.ResolveDeviceTargetsRequest{
				TenantId: convTenant.String(), Scope: allScopeReq(),
				Target: &devicev1.ResolveDeviceTargetsRequest_Group{Group: "deviceGroups/x"},
			},
			reason: "DEVICE_GROUP_NOT_FOUND",
		},
		"bad_device_id": {
			req: &devicev1.ResolveDeviceTargetsRequest{
				TenantId: convTenant.String(), Scope: allScopeReq(),
				Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{
					DeviceIds: &devicev1.DeviceIdList{DeviceIds: []string{"x"}},
				},
			},
			reason: errorx.ReasonInvalidArgument, field: "device_ids.device_ids[0]",
		},
		"duplicate_device_id_case": {
			req: &devicev1.ResolveDeviceTargetsRequest{
				TenantId: convTenant.String(), Scope: allScopeReq(),
				Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{DeviceIds: &devicev1.DeviceIdList{
					DeviceIds: []string{convID.String(), convOrg.String(), strings.ToUpper(convID.String())},
				}},
			},
			reason: errorx.ReasonInvalidArgument, field: "device_ids.device_ids[2]",
		},
		"duplicate_department_case": {
			req: &devicev1.ResolveDeviceTargetsRequest{
				TenantId: convTenant.String(), Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: "tags.a:*"},
				Scope: &devicev1.TargetScope{
					DataScope:     iamv1.DataScope_DATA_SCOPE_CUSTOM,
					DepartmentIds: []string{convOrg.String(), strings.ToUpper(convOrg.String())},
				},
			},
			reason: errorx.ReasonInvalidArgument, field: "scope.department_ids[1]",
		},
		"bad_department": {
			req: &devicev1.ResolveDeviceTargetsRequest{
				TenantId: convTenant.String(), Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: "tags.a:*"},
				Scope: &devicev1.TargetScope{
					DataScope: iamv1.DataScope_DATA_SCOPE_DEPARTMENT, DepartmentIds: []string{"x"},
				},
			},
			reason: errorx.ReasonInvalidArgument, field: "scope.department_ids[0]",
		},
		"no_target": {
			req:    &devicev1.ResolveDeviceTargetsRequest{TenantId: convTenant.String(), Scope: allScopeReq()},
			reason: errorx.ReasonInvalidArgument, field: "target",
		},
		"self_without_creator": {
			req: &devicev1.ResolveDeviceTargetsRequest{
				TenantId: convTenant.String(), Target: &devicev1.ResolveDeviceTargetsRequest_Filter{Filter: "tags.a:*"},
				Scope: &devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_SELF},
			},
			reason: errorx.ReasonInvalidArgument, field: "scope.creator",
		},
	} {
		_, err := e.svc.ResolveDeviceTargets(context.Background(), tt.req)
		assert.Equal(t, tt.reason, errorx.ReasonOf(err), name)
		if tt.field != "" {
			var xe *errorx.Error
			require.ErrorAs(t, err, &xe, name)
			assert.Contains(t, xe.Metadata(), "field."+tt.field, name)
		}
	}
}

// paginationPos 返回令牌解析出的位置。
func paginationPos(keyset []string, offset int64) pagination.Position {
	return pagination.Position{PageSize: 10, Keyset: keyset, Offset: offset}
}

// TestPositionFromToken 覆盖令牌位置的解析：键集段数决定位置种类，键集与偏移不能同时出现。
func TestPositionFromToken(t *testing.T) {
	t.Parallel()
	id := convID.String()
	ts := convNow.Format(time.RFC3339Nano)
	pos, err := positionFromToken(paginationPos(nil, 3))
	require.NoError(t, err)
	assert.Equal(t, biz.TargetPosition{Offset: 3}, pos)
	pos, err = positionFromToken(paginationPos([]string{id}, 0))
	require.NoError(t, err)
	assert.Equal(t, biz.TargetPosition{AfterMember: convID}, pos)
	pos, err = positionFromToken(paginationPos([]string{ts, id}, 0))
	require.NoError(t, err)
	assert.Equal(t, convID, pos.After.ID)
	for _, bad := range []struct {
		keyset []string
		offset int64
	}{{[]string{"x"}, 0}, {[]string{id}, 1}, {[]string{"x", id}, 0}, {[]string{ts, id}, 1}, {[]string{ts, id, id}, 0}} {
		_, err := positionFromToken(paginationPos(bad.keyset, bad.offset))
		assert.Error(t, err, "%v", bad)
	}
}

func TestResolveTargetsConnectivityGuard(t *testing.T) {
	t.Parallel()
	e := newInternalSvcEnv(t)
	d := svcTarget(1)
	d.Disabled = true
	d.Connectivity = &biz.Connectivity{
		State: biz.ConnSleeping, Epoch: 12, ChangeTime: convNow,
		Reason: "hidden", Protocol: "hidden",
	}
	req := &devicev1.ResolveDeviceTargetsRequest{
		TenantId: convTenant.String(), Scope: allScopeReq(),
		Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{DeviceIds: &devicev1.DeviceIdList{
			DeviceIds: []string{d.DeviceID.String()},
		}}, RequireCurrentScope: true, IncludeConnectivity: true,
	}
	for _, p := range []*principal.Principal{
		{Type: principal.TypeUser, ID: "data"},
		{Type: principal.TypeService, ID: "rule"},
		{Type: principal.TypeService, ID: "command"},
	} {
		_, err := e.svc.ResolveDeviceTargets(principal.WithPrincipal(t.Context(), p), req)
		require.ErrorIs(t, err, biz.ErrPermissionDenied)
	}
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{Type: principal.TypeService, ID: "data"})
	req.RequireCurrentScope = false
	_, err := e.svc.ResolveDeviceTargets(ctx, req)
	require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	invalid := filterReq("tags.a:*", 1, "")
	invalid.RequireCurrentScope, invalid.IncludeConnectivity = true, true
	_, err = e.svc.ResolveDeviceTargets(ctx, invalid)
	require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	req.RequireCurrentScope = true
	e.targets.EXPECT().ConnectedTargets(gomock.Any(), convTenant, []uuid.UUID{d.DeviceID}, gomock.Any()).
		Return(map[uuid.UUID]biz.DeviceTarget{d.DeviceID: d}, nil)
	got, err := e.svc.ResolveDeviceTargets(ctx, req)
	require.NoError(t, err)
	require.Len(t, got.GetTargets(), 1)
	result := got.GetTargets()[0]
	require.NotNil(t, result.Disabled)
	require.True(t, result.GetDisabled())
	require.True(t, result.GetCreateTime().AsTime().Equal(d.CreatedAt))
	state := result.GetConnectivity()
	require.Equal(t, devicev1.DeviceConnectivity_STATE_SLEEPING, state.GetState())
	require.Equal(t, int64(12), state.GetEpoch())
	require.True(t, state.GetChangeTime().AsTime().Equal(convNow))
	require.Empty(t, state.GetReason())
	require.Empty(t, state.GetProtocol())
	require.Equal(t, &devicev1.DeviceConnectivity{}, proofToProto(&biz.Connectivity{}))
}

func TestStrongTargetTokenCannotBeDowngraded(t *testing.T) {
	t.Parallel()
	e := newInternalSvcEnv(t)
	req := filterReq("tags.a:*", 1, "")
	req.RequireCurrentScope, req.ExpectedOrgTreeVersion = true, 21
	e.targets.EXPECT().ListTargets(gomock.Any(), convTenant, gomock.Any(), gomock.Any(), nil, int32(2)).
		Return(svcTargets(0, 2), nil)
	first, err := e.svc.ResolveDeviceTargets(t.Context(), req)
	require.NoError(t, err)
	req.PageToken = first.GetNextPageToken()
	require.NotEmpty(t, req.GetPageToken())
	req.ExpectedOrgTreeVersion = 22
	_, err = e.svc.ResolveDeviceTargets(t.Context(), req)
	require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
	req.RequireCurrentScope, req.ExpectedOrgTreeVersion = false, 0
	_, err = e.svc.ResolveDeviceTargets(t.Context(), req)
	require.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
}
