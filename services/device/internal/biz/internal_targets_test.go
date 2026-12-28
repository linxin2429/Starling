package biz_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/dsl"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

// targetsEnv 是设备集合解析用例的测试环境。
type targetsEnv struct {
	targets *mock.MockTargetRepo
	groups  *mock.MockTargetGroupReader
	refs    *mock.MockFilterRefRepo
	query   *fakeQueryLimiter
	metrics *fakeMetrics
	txCalls []string
	deps    biz.InternalTargetsDeps
	uc      *biz.InternalTargetsUsecase
}

func newTargetsEnv(t *testing.T) *targetsEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &targetsEnv{
		targets: mock.NewMockTargetRepo(ctrl), groups: mock.NewMockTargetGroupReader(ctrl),
		refs: mock.NewMockFilterRefRepo(ctrl), query: &fakeQueryLimiter{}, metrics: &fakeMetrics{counts: map[string]int{}},
	}
	e.deps = biz.InternalTargetsDeps{
		QueryTx: directTx{mu: new(sync.Mutex), calls: &e.txCalls}, Scope: fakeScope{}, QueryLimiter: e.query,
		Targets: e.targets, Groups: e.groups, FilterRefs: e.refs, Metrics: e.metrics,
	}
	e.uc = biz.NewInternalTargetsUsecase(e.deps)
	return e
}

// allSnapshot 是数据范围为全部的快照。
var allSnapshot = biz.ScopeSnapshot{DataScope: principal.ScopeAll}

// allFilter 是全部范围在测试租户内的过滤条件。
var allFilter = authz.ScopeFilter{TenantID: testTenant.String(), Unrestricted: true}

// targetAt 返回第 i 台设备。
func targetAt(i int) biz.DeviceTarget {
	return biz.DeviceTarget{
		DeviceID:  uuid.MustParse(fmt.Sprintf("0193a1b2-0000-7000-8000-0000000002%02d", i)),
		ProductID: testProduct, CreatedAt: testNow.Add(time.Duration(i) * time.Second),
	}
}

func targetRange(from, to int) []biz.DeviceTarget {
	out := make([]biz.DeviceTarget, 0, to-from)
	for i := from; i < to; i++ {
		out = append(out, targetAt(i))
	}
	return out
}

func (e *targetsEnv) parse(t *testing.T, src string) *dsl.Filter {
	t.Helper()
	f, err := e.uc.ParseFilter(src)
	require.NoError(t, err)
	return f
}

func TestTargetsFilterKeyset(t *testing.T) {
	t.Parallel()
	e := newTargetsEnv(t)
	f := e.parse(t, `tags.region="sh"`)
	e.targets.EXPECT().ListTargets(gomock.Any(), testTenant, &biz.DeviceFilter{Expr: f}, allFilter,
		(*biz.DeviceCursor)(nil), int32(3)).Return(targetRange(0, 3), nil)
	page, err := e.uc.Resolve(context.Background(), biz.TargetsInput{
		TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetFilter, Filter: f, PageSize: 2,
	})
	require.NoError(t, err)
	assert.Equal(t, targetRange(0, 2), page.Targets, "多取一条判断下一页")
	require.NotNil(t, page.Next)
	assert.Equal(t, &biz.DeviceCursor{CreatedAt: targetAt(1).CreatedAt, ID: targetAt(1).DeviceID}, page.Next.After)
	assert.Equal(t, []string{"snapshot"}, e.txCalls, "查询池的快照事务")
	assert.Equal(t, []biz.QueryOp{biz.QueryOpTargets}, e.query.ops, "按租户的 targets 并发，与北向列表分别计数")
	assert.Equal(t, 1, e.query.release, "名额已释放")

	cursor := page.Next.After
	e.targets.EXPECT().ListTargets(gomock.Any(), testTenant, gomock.Any(), allFilter, cursor, int32(3)).
		Return(targetRange(2, 3), nil)
	page, err = e.uc.Resolve(context.Background(), biz.TargetsInput{
		TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetFilter, Filter: f, PageSize: 2,
		Position: biz.TargetPosition{After: cursor},
	})
	require.NoError(t, err)
	assert.Equal(t, targetRange(2, 3), page.Targets)
	assert.Nil(t, page.Next, "最后一页")
	assert.Zero(t, page.Excluded)
}

// TestTargetsScopeSnapshot 覆盖范围快照：快照转为过滤条件并展开后与目标取交集，不能被扩大；本人范围缺少发起者被拒，
// 未指定范围为空集（过滤条件什么都不放行）。
func TestTargetsScopeSnapshot(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		snapshot   biz.ScopeSnapshot
		scopeErr   error
		want       authz.ScopeFilter
		wantReason string
		wantErr    error
	}{
		{name: "all", snapshot: allSnapshot, want: allFilter},
		{
			name:     "org_and_below_expanded",
			snapshot: biz.ScopeSnapshot{DataScope: principal.ScopeOrgAndBelow, DepartmentIDs: []string{deptA.String()}},
			want: authz.ScopeFilter{
				TenantID: testTenant.String(), OrgIDs: []string{deptA.String(), deptChild.String()},
			},
		},
		{
			name:     "custom",
			snapshot: biz.ScopeSnapshot{DataScope: principal.ScopeCustom, DepartmentIDs: []string{deptB.String()}},
			want:     authz.ScopeFilter{TenantID: testTenant.String(), OrgIDs: []string{deptB.String()}},
		},
		{
			name:     "self",
			snapshot: biz.ScopeSnapshot{DataScope: principal.ScopeSelf, Creator: testUser},
			want:     authz.ScopeFilter{TenantID: testTenant.String(), CreatorID: testUser},
		},
		{name: "unspecified", want: authz.ScopeFilter{TenantID: testTenant.String()}},
		{
			name:       "self_without_creator",
			snapshot:   biz.ScopeSnapshot{DataScope: principal.ScopeSelf},
			wantReason: errorx.ReasonInvalidArgument,
		},
		{
			name:     "resolve_error",
			snapshot: biz.ScopeSnapshot{DataScope: principal.ScopeOrgAndBelow, DepartmentIDs: []string{deptA.String()}},
			scopeErr: errBoom, wantErr: errBoom,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTargetsEnv(t)
			e.deps.Scope = fakeScope{err: tt.scopeErr}
			e.uc = biz.NewInternalTargetsUsecase(e.deps)
			if tt.wantReason == "" && tt.wantErr == nil {
				e.targets.EXPECT().ListTargets(gomock.Any(), testTenant, gomock.Any(), tt.want, gomock.Any(), int32(11)).
					Return(nil, nil)
			}
			page, err := e.uc.Resolve(context.Background(), biz.TargetsInput{
				TenantID: testTenant, Scope: tt.snapshot, Kind: biz.TargetFilter, PageSize: 10,
			})
			switch {
			case tt.wantErr != nil:
				require.ErrorIs(t, err, tt.wantErr)
				assert.Empty(t, e.query.ops, "范围非法时不占查询名额")
			case tt.wantReason != "":
				assert.Equal(t, tt.wantReason, reasonOf(err))
				assert.Equal(t, map[string]string{"scope.creator": "本人范围必须给出发起者"}, fieldOf(t, err))
				assert.Empty(t, e.query.ops)
			default:
				require.NoError(t, err)
				assert.Empty(t, page.Targets)
				assert.Nil(t, page.Next)
			}
		})
	}
}

func TestTargetsQueryErrors(t *testing.T) {
	t.Parallel()
	stmtTimeout := errorx.DeadlineExceeded(errorx.ReasonTimeout, "数据库操作超时").WithMetadata("sqlstate", "57014")
	t.Run("rate_limited", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		e.query.err = errorx.ResourceExhausted(errorx.ReasonRateLimited, "x")
		_, err := e.uc.Resolve(context.Background(), biz.TargetsInput{
			TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetFilter, PageSize: 10,
		})
		assert.Equal(t, errorx.ReasonRateLimited, reasonOf(err))
		assert.Empty(t, e.txCalls, "名额不足时不开事务")
	})
	t.Run("statement_timeout", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		e.targets.EXPECT().ListTargets(gomock.Any(), testTenant, gomock.Any(), allFilter, gomock.Any(), int32(11)).
			Return(nil, stmtTimeout)
		_, err := e.uc.Resolve(context.Background(), biz.TargetsInput{
			TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetFilter, PageSize: 10,
		})
		assert.Equal(t, errorx.ReasonTimeout, reasonOf(err))
		assert.Equal(t, map[string]int{"timeout:targets": 1}, e.metrics.counts)
		assert.Equal(t, 1, e.query.release)
	})
	t.Run("request_deadline_not_counted", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		ctx, cancel := context.WithCancel(context.Background())
		e.targets.EXPECT().ListTargets(gomock.Any(), testTenant, gomock.Any(), allFilter, gomock.Any(), int32(11)).
			DoAndReturn(func(context.Context, uuid.UUID, *biz.DeviceFilter, authz.ScopeFilter, *biz.DeviceCursor,
				int32,
			) ([]biz.DeviceTarget, error) {
				cancel()
				return nil, stmtTimeout
			})
		_, err := e.uc.Resolve(ctx, biz.TargetsInput{
			TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetFilter, PageSize: 10,
		})
		require.ErrorIs(t, err, stmtTimeout)
		assert.Empty(t, e.metrics.counts, "请求自身取消不计入查询超时")
	})
	t.Run("dsl_group_not_found", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		f := e.parse(t, `group="deviceGroups/`+testDeviceID.String()+`"`)
		e.refs.EXPECT().Groups(gomock.Any(), testTenant, []uuid.UUID{testDeviceID}).
			Return(map[uuid.UUID]biz.StoredGroup{}, nil)
		_, err := e.uc.Resolve(context.Background(), biz.TargetsInput{
			TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetFilter, Filter: f, PageSize: 10,
		})
		var de *dsl.Error
		require.ErrorAs(t, err, &de)
		assert.Equal(t, biz.RuleGroupNotFound, de.Rule)
		assert.Equal(t, map[string]int{"filter:" + biz.RuleGroupNotFound: 1}, e.metrics.counts)
	})
	t.Run("parse_rejected", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		_, err := e.uc.ParseFilter(`nope="x"`)
		var de *dsl.Error
		require.ErrorAs(t, err, &de)
		assert.Equal(t, map[string]int{"filter:" + de.Rule: 1}, e.metrics.counts)
	})
	t.Run("unknown_kind", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		_, err := e.uc.Resolve(context.Background(), biz.TargetsInput{TenantID: testTenant, Scope: allSnapshot})
		require.ErrorContains(t, err, "未知的设备集合目标种类")
	})
}

func TestTargetsGroup(t *testing.T) {
	t.Parallel()
	groupID := uuid.MustParse("0193a1b2-0000-7000-8000-0000000000c1")
	static := &biz.DeviceGroup{ID: groupID, TenantID: testTenant, Type: biz.GroupTypeStatic}
	dynamic := &biz.DeviceGroup{ID: groupID, TenantID: testTenant, Type: biz.GroupTypeDynamic, Filter: `tags.a = "b"`}
	in := func(pos biz.TargetPosition) biz.TargetsInput {
		return biz.TargetsInput{
			TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetGroup, GroupID: groupID, PageSize: 2, Position: pos,
		}
	}
	t.Run("static_members_keyset", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, groupID, biz.LockNone).Return(static, nil).Times(2)
		e.targets.EXPECT().ListGroupMembers(gomock.Any(), testTenant, groupID, allFilter, uuid.Nil, int32(3)).
			Return(targetRange(0, 3), nil)
		page, err := e.uc.Resolve(context.Background(), in(biz.TargetPosition{}))
		require.NoError(t, err)
		assert.Equal(t, targetRange(0, 2), page.Targets)
		assert.Equal(t, &biz.TargetPosition{AfterMember: targetAt(1).DeviceID}, page.Next, "成员游标为最后一台设备的 ID")

		e.targets.EXPECT().ListGroupMembers(gomock.Any(), testTenant, groupID, allFilter, targetAt(1).DeviceID, int32(3)).
			Return(targetRange(2, 3), nil)
		page, err = e.uc.Resolve(context.Background(), in(*page.Next))
		require.NoError(t, err)
		assert.Equal(t, targetRange(2, 3), page.Targets)
		assert.Nil(t, page.Next)
	})
	t.Run("dynamic_condition", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, groupID, biz.LockNone).Return(dynamic, nil)
		e.targets.EXPECT().ListTargets(gomock.Any(), testTenant, gomock.Any(), allFilter, (*biz.DeviceCursor)(nil),
			int32(3)).DoAndReturn(func(_ context.Context, _ uuid.UUID, f *biz.DeviceFilter, _ authz.ScopeFilter,
			_ *biz.DeviceCursor, _ int32,
		) ([]biz.DeviceTarget, error) {
			assert.Equal(t, `tags.a = "b"`, f.Expr.String(), "按分组保存的条件求值")
			return targetRange(0, 1), nil
		})
		page, err := e.uc.Resolve(context.Background(), in(biz.TargetPosition{}))
		require.NoError(t, err)
		assert.Equal(t, targetRange(0, 1), page.Targets)
		assert.Nil(t, page.Next)
	})
	t.Run("dynamic_condition_corrupted", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		for _, filter := range []string{`nope = "x"`, ""} {
			bad := *dynamic
			bad.Filter = filter
			e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, groupID, biz.LockNone).Return(&bad, nil)
			_, err := e.uc.Resolve(context.Background(), in(biz.TargetPosition{}))
			assert.Equal(t, errorx.ReasonInternal, reasonOf(err), "数据损坏不归因于请求的 filter")
			var de *dsl.Error
			assert.NotErrorAs(t, err, &de)
		}
	})
	t.Run("dependency_errors", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		byKey := *dynamic
		byKey.Filter = `product_key="a1B2c3D4e5F"`
		e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, groupID, biz.LockNone).Return(&byKey, nil)
		e.refs.EXPECT().ProductIDs(gomock.Any(), testTenant, []string{"a1B2c3D4e5F"}).Return(nil, errBoom)
		_, err := e.uc.Resolve(context.Background(), in(biz.TargetPosition{}))
		require.ErrorIs(t, err, errBoom, "动态分组条件的引用解析失败原样返回")

		e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, groupID, biz.LockNone).Return(static, nil)
		e.targets.EXPECT().ListGroupMembers(gomock.Any(), testTenant, groupID, allFilter, uuid.Nil, int32(3)).
			Return(nil, errBoom)
		_, err = e.uc.Resolve(context.Background(), in(biz.TargetPosition{}))
		require.ErrorIs(t, err, errBoom, "静态分组读取成员失败原样返回")
		assert.Zero(t, e.metrics.counts["timeout:"+biz.QueryTimeoutTargets], "依赖失败不计入语句超时")
	})
	t.Run("not_found", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		notFound := biz.ErrDeviceGroupNotFound.WithMetadata("device_group", biz.DeviceGroupResourceName(groupID))
		e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, groupID, biz.LockNone).Return(nil, notFound)
		_, err := e.uc.Resolve(context.Background(), in(biz.TargetPosition{}))
		assert.Equal(t, "DEVICE_GROUP_NOT_FOUND", reasonOf(err))
	})
	t.Run("position_mismatch", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, groupID, biz.LockNone).Return(static, nil)
		e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, groupID, biz.LockNone).Return(dynamic, nil)
		for _, pos := range []biz.TargetPosition{
			{After: &biz.DeviceCursor{CreatedAt: testNow, ID: testDeviceID}}, {AfterMember: testDeviceID},
		} {
			_, err := e.uc.Resolve(context.Background(), in(pos))
			assert.Equal(t, errorx.ReasonInvalidArgument, reasonOf(err))
			assert.Contains(t, fieldOf(t, err), "page_token")
		}
	})
}

func TestTargetsLists(t *testing.T) {
	t.Parallel()
	ids := []uuid.UUID{targetAt(0).DeviceID, targetAt(1).DeviceID, targetAt(2).DeviceID}
	t.Run("device_ids_pages", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		in := biz.TargetsInput{TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetDeviceIDs, DeviceIDs: ids, PageSize: 2}
		e.targets.EXPECT().DevicesByIDs(gomock.Any(), testTenant, ids[:2], allFilter).
			Return(map[uuid.UUID]biz.DeviceTarget{ids[1]: targetAt(1)}, nil)
		page, err := e.uc.Resolve(context.Background(), in)
		require.NoError(t, err)
		assert.Equal(t, []biz.DeviceTarget{targetAt(1)}, page.Targets)
		assert.Equal(t, 1, page.Excluded, "不存在、已删除或不可见的条目计入剔除数")
		assert.Equal(t, &biz.TargetPosition{Offset: 2}, page.Next)

		in.Position = *page.Next
		e.targets.EXPECT().DevicesByIDs(gomock.Any(), testTenant, ids[2:], allFilter).
			Return(map[uuid.UUID]biz.DeviceTarget{ids[2]: targetAt(2)}, nil)
		page, err = e.uc.Resolve(context.Background(), in)
		require.NoError(t, err)
		assert.Equal(t, []biz.DeviceTarget{targetAt(2)}, page.Targets)
		assert.Zero(t, page.Excluded)
		assert.Nil(t, page.Next)
	})
	t.Run("device_names", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		names := []string{"dev-0001", "dev-0002", "dev-0003"}
		e.refs.EXPECT().ProductIDs(gomock.Any(), testTenant, []string{"a1B2c3D4e5F"}).
			Return(map[string]uuid.UUID{"a1B2c3D4e5F": testProduct}, nil)
		e.targets.EXPECT().DevicesByNames(gomock.Any(), testTenant, testProduct, names, allFilter).
			Return(map[string]biz.DeviceTarget{"dev-0003": targetAt(2), "dev-0001": targetAt(0)}, nil)
		page, err := e.uc.Resolve(context.Background(), biz.TargetsInput{
			TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetDeviceNames, ProductKey: "a1B2c3D4e5F",
			DeviceNames: names, PageSize: 1000,
		})
		require.NoError(t, err)
		assert.Equal(t, []biz.DeviceTarget{targetAt(0), targetAt(2)}, page.Targets, "按列表顺序")
		assert.Equal(t, 1, page.Excluded)
		assert.Nil(t, page.Next)
	})
	t.Run("device_names_unknown_product", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		e.refs.EXPECT().ProductIDs(gomock.Any(), testTenant, []string{"zzzzzzzz"}).Return(map[string]uuid.UUID{}, nil)
		page, err := e.uc.Resolve(context.Background(), biz.TargetsInput{
			TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetDeviceNames, ProductKey: "zzzzzzzz",
			DeviceNames: []string{"dev-0001", "dev-0002"}, PageSize: 1000,
		})
		require.NoError(t, err)
		assert.Empty(t, page.Targets)
		assert.Equal(t, 2, page.Excluded, "产品不存在或属于他租户时全部剔除")
	})
	t.Run("repo_errors", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		e.targets.EXPECT().DevicesByIDs(gomock.Any(), testTenant, ids, allFilter).Return(nil, errBoom)
		_, err := e.uc.Resolve(context.Background(), biz.TargetsInput{
			TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetDeviceIDs, DeviceIDs: ids, PageSize: 10,
		})
		require.ErrorIs(t, err, errBoom)
		e.refs.EXPECT().ProductIDs(gomock.Any(), testTenant, gomock.Any()).Return(nil, errBoom)
		_, err = e.uc.Resolve(context.Background(), biz.TargetsInput{
			TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetDeviceNames, ProductKey: "a1B2c3D4e5F",
			DeviceNames: []string{"dev-0001"}, PageSize: 10,
		})
		require.ErrorIs(t, err, errBoom)
		e.refs.EXPECT().ProductIDs(gomock.Any(), testTenant, gomock.Any()).
			Return(map[string]uuid.UUID{"a1B2c3D4e5F": testProduct}, nil)
		e.targets.EXPECT().DevicesByNames(gomock.Any(), testTenant, testProduct, gomock.Any(), allFilter).
			Return(nil, errBoom)
		_, err = e.uc.Resolve(context.Background(), biz.TargetsInput{
			TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetDeviceNames, ProductKey: "a1B2c3D4e5F",
			DeviceNames: []string{"dev-0001"}, PageSize: 10,
		})
		require.ErrorIs(t, err, errBoom)
		assert.Zero(t, e.metrics.counts["timeout:"+biz.QueryTimeoutTargets], "依赖失败不计入语句超时")
	})
	t.Run("position_mismatch", func(t *testing.T) {
		t.Parallel()
		e := newTargetsEnv(t)
		for _, pos := range []biz.TargetPosition{
			{Offset: 4},
			{Offset: -1},
			{AfterMember: testDeviceID},
			{After: &biz.DeviceCursor{CreatedAt: testNow, ID: testDeviceID}},
		} {
			_, err := e.uc.Resolve(context.Background(), biz.TargetsInput{
				TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetDeviceIDs, DeviceIDs: ids, PageSize: 10,
				Position: pos,
			})
			assert.Equal(t, errorx.ReasonInvalidArgument, reasonOf(err), "%+v", pos)
			_, err = e.uc.Resolve(context.Background(), biz.TargetsInput{
				TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetDeviceNames, ProductKey: "a1B2c3D4e5F",
				DeviceNames: []string{"dev-0001", "dev-0002", "dev-0003"}, PageSize: 10, Position: pos,
			})
			assert.Equal(t, errorx.ReasonInvalidArgument, reasonOf(err), "设备名列表 %+v", pos)
		}
		_, err := e.uc.Resolve(context.Background(), biz.TargetsInput{
			TenantID: testTenant, Scope: allSnapshot, Kind: biz.TargetFilter, PageSize: 10,
			Position: biz.TargetPosition{Offset: 3},
		})
		assert.Equal(t, errorx.ReasonInvalidArgument, reasonOf(err), "键集目标不接受下标")
	})
}

// TestCurrentTargetScope 校验强展开绕过普通缓存，版本不匹配时既不占查询名额也不读设备。
func TestCurrentTargetScope(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name             string
		expected, actual int64
		empty            bool
		rpcErr           error
		reason           string
	}{
		{"match", 3, 3, false, nil, ""},
		{"none", 3, 3, true, nil, ""},
		{"missing", 0, 3, false, nil, errorx.ReasonInvalidArgument},
		{"changed", 2, 3, false, nil, biz.ErrOrgTreeChanged.Reason()},
		{"rollback", 3, 1, false, nil, biz.ErrOrgTreeChanged.Reason()},
		{"iam", 3, 0, false, biz.ErrUnavailable, errorx.ReasonUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newTargetsEnv(t)
			e.deps.Scope = nil
			direct := mock.NewMockCurrentDepartments(gomock.NewController(t))
			e.deps.Current = direct
			uc := biz.NewInternalTargetsUsecase(e.deps)
			d := targetAt(1)
			in := biz.TargetsInput{
				TenantID: testTenant, Scope: biz.ScopeSnapshot{DataScope: principal.ScopeOrgAndBelow},
				Kind: biz.TargetDeviceIDs, RequireCurrentScope: true, ExpectedOrgTreeVersion: tc.expected,
				IncludeConnectivity: true, DeviceIDs: []uuid.UUID{d.DeviceID}, PageSize: 50,
			}
			expanded := authz.ScopeFilter{TenantID: testTenant.String()}
			if !tc.empty {
				in.Scope.DepartmentIDs = []string{testProduct.String()}
				expanded.OrgIDs = []string{testProduct.String(), d.DeviceID.String()}
				if tc.expected > 0 {
					direct.EXPECT().ExpandDepartments(gomock.Any(), testTenant.String(), in.Scope.DepartmentIDs).
						Return(expanded.OrgIDs, tc.actual, tc.rpcErr)
				}
			}
			if tc.reason == "" {
				e.targets.EXPECT().ConnectedTargets(gomock.Any(), testTenant, in.DeviceIDs, expanded).Return(nil, nil)
			}
			page, err := uc.Resolve(t.Context(), in)
			if tc.reason != "" {
				require.Equal(t, tc.reason, errorx.ReasonOf(err))
				require.Empty(t, e.txCalls)
				require.Empty(t, e.query.ops)
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, page.Excluded)
				require.Equal(t, []string{"snapshot"}, e.txCalls)
			}
		})
	}
}
