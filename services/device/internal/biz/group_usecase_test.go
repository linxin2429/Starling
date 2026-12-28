package biz_test

import (
	"context"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/dsl"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

// 分组用例的单测（设计第 5.6、6.1 节）：类型规则、条件的校验与规范化、全部范围的要求、成员增删的可见性与幂等、审计。

var (
	testGroup = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000c1")
	devA      = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000d1")
	devB      = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000d2")
	devC      = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000d3")
)

// groupEnv 是分组用例的测试环境。
type groupEnv struct {
	groups  *mock.MockGroupRepo
	usage   *mock.MockGroupUsageRepo
	auditor *mock.MockAuditor
	batch   *fakeLimiter
	metrics *fakeMetrics
	scope   fakeScope
	txCalls []string
	uc      *biz.GroupUsecase
}

func newGroupEnv(t *testing.T) *groupEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &groupEnv{
		groups: mock.NewMockGroupRepo(ctrl), usage: mock.NewMockGroupUsageRepo(ctrl), auditor: mock.NewMockAuditor(ctrl),
		batch: &fakeLimiter{}, metrics: &fakeMetrics{counts: map[string]int{}},
	}
	e.build()
	return e
}

// build 以当前依赖创建用例。
func (e *groupEnv) build() {
	e.uc = biz.NewGroupUsecase(biz.GroupDeps{
		Journal: &scopeRecorder{},
		Tx:      directTx{mu: &sync.Mutex{}, calls: &e.txCalls}, Auditor: e.auditor, IDs: &seqIDs{}, Groups: e.groups,
		Usage: e.usage, Scope: e.scope, BatchLimiter: e.batch, Metrics: e.metrics,
		Quota: biz.GroupQuota{GroupsPerTenant: 10, DevicesPerStaticGroup: 100},
	})
}

// captureAudit 记录写入的审计。
func (e *groupEnv) captureAudit(out *[]biz.AuditEntry) *gomock.Call {
	return e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, entries ...biz.AuditEntry) error {
			*out = append(*out, entries...)
			return nil
		})
}

// staticGroup 返回租户内的静态分组。
func staticGroup() *biz.DeviceGroup {
	return &biz.DeviceGroup{
		ID: testGroup, TenantID: testTenant, DisplayName: "楼层一", Type: biz.GroupTypeStatic, MemberCount: 3,
		Revision: 2, CreatedAt: testNow, UpdatedAt: testNow, CreatedBy: testUser, UpdatedBy: testUser,
	}
}

// dynamicGroup 返回租户内的动态分组（条件为规范形式）。
func dynamicGroup() *biz.DeviceGroup {
	g := staticGroup()
	g.Type, g.Filter, g.MemberCount = biz.GroupTypeDynamic, `tags.region = "sh"`, 0
	return g
}

// metaOf 返回错误的 metadata。
func metaOf(t *testing.T, err error) map[string]string {
	t.Helper()
	var e *errorx.Error
	require.ErrorAs(t, err, &e)
	return e.Metadata()
}

func TestGroupTypeAndNames(t *testing.T) {
	t.Parallel()
	for typ, want := range map[biz.GroupType]string{
		biz.GroupTypeStatic: "TYPE_STATIC", biz.GroupTypeDynamic: "TYPE_DYNAMIC", biz.GroupTypeUnspecified: "TYPE_UNSPECIFIED",
	} {
		assert.Equal(t, want, typ.String())
	}
	assert.Equal(t, "deviceGroups/"+testGroup.String(), biz.DeviceGroupResourceName(testGroup))
	err := biz.GroupNotFound(testGroup)
	assert.Equal(t, "DEVICE_GROUP_NOT_FOUND", reasonOf(err))
	assert.Equal(t, "deviceGroups/"+testGroup.String(), metaOf(t, err)["device_group"])
	g := staticGroup()
	c := g.Clone()
	c.DisplayName = "x"
	assert.Equal(t, "楼层一", g.DisplayName, "Clone 不与原对象共享")
}

func TestGetGroup(t *testing.T) {
	t.Parallel()
	e := newGroupEnv(t)
	e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockNone).Return(staticGroup(), nil)
	g, err := e.uc.Get(userCtx(principal.ScopeSelf), testTenant, testGroup)
	require.NoError(t, err)
	assert.Equal(t, testGroup, g.ID)
	assert.Equal(t, []string{"ro"}, e.txCalls)

	e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockNone).Return(nil, biz.GroupNotFound(testGroup))
	_, err = e.uc.Get(adminCtx(), testTenant, testGroup)
	assert.Equal(t, "DEVICE_GROUP_NOT_FOUND", reasonOf(err))
}

func TestCreateGroup(t *testing.T) {
	t.Parallel()
	inserted := func(_ context.Context, g *biz.DeviceGroup) (*biz.DeviceGroup, error) {
		c := g.Clone()
		c.CreatedAt, c.UpdatedAt = testNow, testNow
		return c, nil
	}
	tests := []struct {
		name       string
		in         biz.CreateGroupInput
		wantFilter string
	}{
		{"static", biz.CreateGroupInput{Type: biz.GroupTypeStatic, GroupSettings: biz.GroupSettings{
			DisplayName: "楼层一", Description: "一楼",
		}}, ""},
		{"dynamic_canonical", biz.CreateGroupInput{Type: biz.GroupTypeDynamic, GroupSettings: biz.GroupSettings{
			DisplayName: "上海在线", Filter: `tags.region="sh"   AND state=STATE_ONLINE`,
		}}, `tags.region = "sh" AND state = STATE_ONLINE`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t)
			var saved *biz.DeviceGroup
			e.groups.EXPECT().InsertGroup(gomock.Any(), gomock.Any()).DoAndReturn(
				func(ctx context.Context, g *biz.DeviceGroup) (*biz.DeviceGroup, error) {
					saved = g
					return inserted(ctx, g)
				})
			e.usage.EXPECT().AddGroups(gomock.Any(), testTenant, 1, 10).Return(nil)
			var audits []biz.AuditEntry
			e.captureAudit(&audits)
			in := tc.in
			in.TenantID = testTenant
			out, err := e.uc.Create(userCtx(principal.ScopeOrg, deptA), in)
			require.NoError(t, err)
			assert.Equal(t, tc.wantFilter, saved.Filter, "动态分组保存规范形式")
			assert.Equal(t, int64(1), saved.Revision)
			assert.Equal(t, testUser, saved.CreatedBy)
			assert.Equal(t, in.Type, out.Type)
			require.Len(t, audits, 1)
			assert.Equal(t, "device_group", audits[0].Entity)
			assert.Equal(t, "created", audits[0].Action)
			assert.Equal(t, biz.DeviceGroupResourceType, audits[0].ResourceType)
			assert.Equal(t, "deviceGroups/"+out.ID.String(), audits[0].ResourceName)
			assert.Same(t, out, audits[0].New)
			assert.Equal(t, []string{"tx"}, e.txCalls)
		})
	}
}

func TestCreateGroupRejected(t *testing.T) {
	t.Parallel()
	settings := func(name, filter string) biz.GroupSettings {
		return biz.GroupSettings{DisplayName: name, Filter: filter}
	}
	tests := []struct {
		name   string
		in     biz.CreateGroupInput
		reason string
		field  map[string]string
		meta   map[string]string
		rule   string // *dsl.Error 的规则
	}{
		{
			name: "missing_display_name", in: biz.CreateGroupInput{Type: biz.GroupTypeStatic},
			reason: errorx.ReasonInvalidArgument, field: map[string]string{"device_group.display_name": "required"},
		},
		{
			name: "missing_type", in: biz.CreateGroupInput{GroupSettings: settings("g", "")},
			reason: errorx.ReasonInvalidArgument, field: map[string]string{"device_group.type": "required"},
		},
		{name: "static_with_filter", in: biz.CreateGroupInput{
			Type: biz.GroupTypeStatic, GroupSettings: settings("g", "state=STATE_ONLINE"),
		}, reason: "DEVICE_GROUP_TYPE_MISMATCH", meta: map[string]string{"type": "TYPE_STATIC"}},
		{name: "dynamic_missing_filter", in: biz.CreateGroupInput{
			Type: biz.GroupTypeDynamic, GroupSettings: settings("g", ""),
		}, reason: errorx.ReasonInvalidArgument, field: map[string]string{"filter": "required"}},
		{name: "dynamic_blank_filter", in: biz.CreateGroupInput{
			Type: biz.GroupTypeDynamic, GroupSettings: settings("g", " \t "),
		}, reason: errorx.ReasonInvalidArgument, field: map[string]string{"filter": "required"}},
		{name: "dynamic_group_in_filter", in: biz.CreateGroupInput{
			Type: biz.GroupTypeDynamic, GroupSettings: settings("g", `group="deviceGroups/`+testGroup.String()+`"`),
		}, rule: biz.RuleGroupInGroupFilter},
		{name: "dynamic_syntax", in: biz.CreateGroupInput{
			Type: biz.GroupTypeDynamic, GroupSettings: settings("g", "state="),
		}, rule: dsl.RuleSyntax},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t)
			in := tc.in
			in.TenantID = testTenant
			_, err := e.uc.Create(adminCtx(), in)
			require.Error(t, err)
			if tc.rule != "" {
				var de *dsl.Error
				require.ErrorAs(t, err, &de)
				assert.Equal(t, tc.rule, de.Rule)
				assert.Equal(t, 1, e.metrics.counts["filter:"+tc.rule], "被拒的条件计数")
			} else {
				assert.Equal(t, tc.reason, reasonOf(err))
			}
			if tc.field != nil {
				assert.Equal(t, tc.field, fieldOf(t, err))
			}
			for k, v := range tc.meta {
				assert.Equal(t, v, metaOf(t, err)[k])
			}
			assert.Empty(t, e.txCalls, "校验失败时不进入事务")
		})
	}
}

func TestCreateGroupTransactionFailures(t *testing.T) {
	t.Parallel()
	in := biz.CreateGroupInput{TenantID: testTenant, Type: biz.GroupTypeStatic, GroupSettings: biz.GroupSettings{
		DisplayName: "楼层一",
	}}
	tests := []struct {
		name   string
		setup  func(e *groupEnv)
		reason string
	}{
		{"name_duplicated", func(e *groupEnv) {
			e.groups.EXPECT().InsertGroup(gomock.Any(), gomock.Any()).
				Return(nil, biz.ErrDeviceGroupNameDuplicated.WithMetadata("display_name", "楼层一"))
		}, "DEVICE_GROUP_NAME_DUPLICATED"},
		{"quota_exceeded", func(e *groupEnv) {
			e.groups.EXPECT().InsertGroup(gomock.Any(), gomock.Any()).Return(staticGroup(), nil)
			e.usage.EXPECT().AddGroups(gomock.Any(), testTenant, 1, 10).
				Return(biz.QuotaExceeded(biz.QuotaDeviceGroupsPerTenant))
		}, errorx.ReasonQuotaExceeded},
		{"audit_failure", func(e *groupEnv) {
			e.groups.EXPECT().InsertGroup(gomock.Any(), gomock.Any()).Return(staticGroup(), nil)
			e.usage.EXPECT().AddGroups(gomock.Any(), testTenant, 1, 10).Return(nil)
			e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(errorx.Internal(errorx.ReasonInternal, "x"))
		}, errorx.ReasonInternal},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t)
			tc.setup(e)
			_, err := e.uc.Create(adminCtx(), in)
			assert.Equal(t, tc.reason, reasonOf(err))
		})
	}
}

func TestUpdateGroup(t *testing.T) {
	t.Parallel()
	updated := func(_ context.Context, g *biz.DeviceGroup) (*biz.DeviceGroup, error) {
		c := g.Clone()
		c.Revision++
		return c, nil
	}
	tests := []struct {
		name    string
		ctx     context.Context
		cur     func() *biz.DeviceGroup
		in      biz.UpdateGroupInput
		changed []string // nil 表示无变化（不写库、没有审计）
		want    func(t *testing.T, g *biz.DeviceGroup)
	}{
		{
			name: "rename_by_org_scope", ctx: userCtx(principal.ScopeOrg, deptA), cur: staticGroup,
			in:      biz.UpdateGroupInput{Fields: []string{"display_name"}, Values: biz.GroupSettings{DisplayName: "楼层二"}},
			changed: []string{"display_name"},
			want:    func(t *testing.T, g *biz.DeviceGroup) { assert.Equal(t, "楼层二", g.DisplayName) },
		},
		{
			name: "same_values_idempotent", ctx: adminCtx(), cur: staticGroup,
			in:   biz.UpdateGroupInput{Fields: []string{"display_name"}, Values: biz.GroupSettings{DisplayName: "楼层一"}},
			want: func(t *testing.T, g *biz.DeviceGroup) { assert.Equal(t, int64(2), g.Revision, "etag 不变") },
		},
		{
			name: "star_on_static_clears_description", ctx: adminCtx(),
			cur: func() *biz.DeviceGroup { g := staticGroup(); g.Description = "旧"; return g },
			in: biz.UpdateGroupInput{
				Fields: biz.GroupUpdatableFields, Values: biz.GroupSettings{DisplayName: "楼层一"},
			},
			changed: []string{"description"},
			want:    func(t *testing.T, g *biz.DeviceGroup) { assert.Empty(t, g.Description) },
		},
		{
			name: "change_filter_by_all", ctx: adminCtx(), cur: dynamicGroup,
			in:      biz.UpdateGroupInput{Fields: []string{"filter"}, Values: biz.GroupSettings{Filter: "state=STATE_ONLINE"}},
			changed: []string{"filter"},
			want:    func(t *testing.T, g *biz.DeviceGroup) { assert.Equal(t, "state = STATE_ONLINE", g.Filter) },
		},
		{
			name: "same_canonical_filter_by_org_scope", ctx: userCtx(principal.ScopeOrg, deptA), cur: dynamicGroup,
			in:   biz.UpdateGroupInput{Fields: []string{"filter"}, Values: biz.GroupSettings{Filter: `tags.region="sh"`}},
			want: func(t *testing.T, g *biz.DeviceGroup) { assert.Equal(t, `tags.region = "sh"`, g.Filter) },
		},
		{
			name: "etag_matches", ctx: adminCtx(), cur: staticGroup,
			in: biz.UpdateGroupInput{
				ExpectedRevision: 2, Fields: []string{"description"}, Values: biz.GroupSettings{Description: "说明"},
			},
			changed: []string{"description"},
			want:    func(t *testing.T, g *biz.DeviceGroup) { assert.Equal(t, int64(3), g.Revision) },
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t)
			cur := tc.cur()
			e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).Return(cur, nil)
			var audits []biz.AuditEntry
			if tc.changed != nil {
				e.groups.EXPECT().UpdateGroup(gomock.Any(), gomock.Any()).DoAndReturn(updated)
				e.captureAudit(&audits)
			}
			in := tc.in
			in.TenantID, in.ID = testTenant, testGroup
			out, err := e.uc.Update(tc.ctx, in)
			require.NoError(t, err)
			tc.want(t, out)
			if tc.changed == nil {
				assert.Empty(t, audits)
				return
			}
			require.Len(t, audits, 1)
			assert.Equal(t, "updated", audits[0].Action)
			assert.Equal(t, tc.changed, audits[0].ChangedFields)
			assert.Same(t, cur, audits[0].Old)
			assert.Same(t, out, audits[0].New)
		})
	}
}

func TestUpdateGroupRejected(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		ctx    context.Context
		cur    func() *biz.DeviceGroup // nil 表示不读取分组
		in     biz.UpdateGroupInput
		reason string
		field  map[string]string
		meta   map[string]string
		rule   string
	}{
		{
			name: "empty_display_name", ctx: adminCtx(),
			in:     biz.UpdateGroupInput{Fields: []string{"display_name"}},
			reason: errorx.ReasonInvalidArgument, field: map[string]string{"device_group.display_name": "required"},
		},
		{
			name: "etag_conflict", ctx: adminCtx(), cur: staticGroup,
			in: biz.UpdateGroupInput{
				ExpectedRevision: 1, Fields: []string{"description"}, Values: biz.GroupSettings{Description: "x"},
			}, reason: errorx.ReasonConflict,
		},
		{
			name: "static_set_filter", ctx: adminCtx(), cur: staticGroup,
			in:     biz.UpdateGroupInput{Fields: []string{"filter"}, Values: biz.GroupSettings{Filter: "state=STATE_ONLINE"}},
			reason: "DEVICE_GROUP_TYPE_MISMATCH",
			meta:   map[string]string{"device_group": "deviceGroups/" + testGroup.String(), "type": "TYPE_STATIC"},
		},
		{
			name: "dynamic_clear_filter", ctx: adminCtx(), cur: dynamicGroup,
			in:     biz.UpdateGroupInput{Fields: biz.GroupUpdatableFields, Values: biz.GroupSettings{DisplayName: "楼层一"}},
			reason: errorx.ReasonInvalidArgument, field: map[string]string{"filter": "required"},
		},
		{
			name: "dynamic_filter_rejected", ctx: adminCtx(), cur: dynamicGroup,
			in: biz.UpdateGroupInput{Fields: []string{"filter"}, Values: biz.GroupSettings{
				Filter: `group="deviceGroups/` + testGroup.String() + `"`,
			}}, rule: biz.RuleGroupInGroupFilter,
		},
		{
			name: "change_filter_by_org_scope", ctx: userCtx(principal.ScopeOrgAndBelow, deptA), cur: dynamicGroup,
			in:     biz.UpdateGroupInput{Fields: []string{"filter"}, Values: biz.GroupSettings{Filter: "state=STATE_ONLINE"}},
			reason: errorx.ReasonPermissionDenied, meta: map[string]string{"check": "data_scope"},
		},
		{
			name: "change_filter_by_self_scope", ctx: userCtx(principal.ScopeSelf), cur: dynamicGroup,
			in:     biz.UpdateGroupInput{Fields: []string{"filter"}, Values: biz.GroupSettings{Filter: "state=STATE_ONLINE"}},
			reason: errorx.ReasonPermissionDenied, meta: map[string]string{"check": "data_scope"},
		},
		{
			name: "not_found", ctx: adminCtx(),
			in:     biz.UpdateGroupInput{Fields: []string{"description"}, Values: biz.GroupSettings{Description: "x"}},
			reason: "DEVICE_GROUP_NOT_FOUND",
		},
		{
			name: "no_principal", ctx: context.Background(),
			in:     biz.UpdateGroupInput{Fields: []string{"description"}, Values: biz.GroupSettings{Description: "x"}},
			reason: errorx.ReasonUnauthenticated,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t)
			switch {
			case tc.cur != nil:
				e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).Return(tc.cur(), nil)
			case tc.reason == "DEVICE_GROUP_NOT_FOUND":
				e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).
					Return(nil, biz.GroupNotFound(testGroup))
			}
			in := tc.in
			in.TenantID, in.ID = testTenant, testGroup
			_, err := e.uc.Update(tc.ctx, in)
			require.Error(t, err)
			if tc.rule != "" {
				var de *dsl.Error
				require.ErrorAs(t, err, &de)
				assert.Equal(t, tc.rule, de.Rule)
				assert.Equal(t, 1, e.metrics.counts["filter:"+tc.rule])
				return
			}
			assert.Equal(t, tc.reason, reasonOf(err))
			if tc.field != nil {
				assert.Equal(t, tc.field, fieldOf(t, err))
			}
			for k, v := range tc.meta {
				assert.Equal(t, v, metaOf(t, err)[k])
			}
		})
	}
}

func TestUpdateGroupWriteFailures(t *testing.T) {
	t.Parallel()
	in := biz.UpdateGroupInput{
		TenantID: testTenant, ID: testGroup, Fields: []string{"display_name"},
		Values: biz.GroupSettings{DisplayName: "楼层二"},
	}
	e := newGroupEnv(t)
	e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).Return(staticGroup(), nil)
	e.groups.EXPECT().UpdateGroup(gomock.Any(), gomock.Any()).
		Return(nil, biz.ErrDeviceGroupNameDuplicated.WithMetadata("display_name", "楼层二"))
	_, err := e.uc.Update(adminCtx(), in)
	assert.Equal(t, "DEVICE_GROUP_NAME_DUPLICATED", reasonOf(err))
}

func TestDeleteGroup(t *testing.T) {
	t.Parallel()
	e := newGroupEnv(t)
	cur := staticGroup()
	gomock.InOrder(
		e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).Return(cur, nil),
		e.groups.EXPECT().DeleteGroup(gomock.Any(), testTenant, testGroup).Return(cur, nil),
		e.usage.EXPECT().RemoveGroups(gomock.Any(), testTenant, 1).Return(nil),
	)
	var audits []biz.AuditEntry
	e.captureAudit(&audits)
	require.NoError(t, e.uc.Delete(adminCtx(), testTenant, testGroup, 2))
	require.Len(t, audits, 1)
	assert.Equal(t, "deleted", audits[0].Action)
	assert.Same(t, cur, audits[0].Old)
	assert.Nil(t, audits[0].New)
}

func TestDeleteGroupRejected(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		ctx    context.Context
		setup  func(e *groupEnv)
		rev    int64
		reason string
	}{
		{name: "org_scope", ctx: userCtx(principal.ScopeOrg, deptA), reason: errorx.ReasonPermissionDenied},
		{name: "custom_scope", ctx: userCtx(principal.ScopeCustom, deptA), reason: errorx.ReasonPermissionDenied},
		{name: "self_scope", ctx: userCtx(principal.ScopeSelf), reason: errorx.ReasonPermissionDenied},
		{name: "unspecified_scope", ctx: userCtx(principal.ScopeUnspecified), reason: errorx.ReasonPermissionDenied},
		{name: "no_principal", ctx: context.Background(), reason: errorx.ReasonUnauthenticated},
		{name: "etag_conflict", ctx: adminCtx(), rev: 9, reason: errorx.ReasonConflict, setup: func(e *groupEnv) {
			e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).Return(staticGroup(), nil)
		}},
		{name: "not_found", ctx: adminCtx(), reason: "DEVICE_GROUP_NOT_FOUND", setup: func(e *groupEnv) {
			e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).
				Return(nil, biz.GroupNotFound(testGroup))
		}},
		{name: "usage_inconsistent", ctx: adminCtx(), reason: errorx.ReasonInternal, setup: func(e *groupEnv) {
			e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).Return(staticGroup(), nil)
			e.groups.EXPECT().DeleteGroup(gomock.Any(), testTenant, testGroup).Return(staticGroup(), nil)
			e.usage.EXPECT().RemoveGroups(gomock.Any(), testTenant, 1).
				Return(errorx.Internal(errorx.ReasonInternal, "不一致"))
		}},
		{name: "delete_failure", ctx: adminCtx(), reason: errorx.ReasonInternal, setup: func(e *groupEnv) {
			e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).Return(staticGroup(), nil)
			e.groups.EXPECT().DeleteGroup(gomock.Any(), testTenant, testGroup).
				Return(nil, errorx.Internal(errorx.ReasonInternal, "x"))
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t)
			if tc.setup != nil {
				tc.setup(e)
			}
			err := e.uc.Delete(tc.ctx, testTenant, testGroup, tc.rev)
			assert.Equal(t, tc.reason, reasonOf(err))
			if tc.reason == errorx.ReasonPermissionDenied {
				assert.Equal(t, "data_scope", metaOf(t, err)["check"])
				assert.Empty(t, e.txCalls, "范围不足时不读取分组")
			}
		})
	}
}

// owners 返回设备归属（全部在部门 org、由 testUser 创建）。
func owners(org uuid.UUID, ids ...uuid.UUID) map[uuid.UUID]biz.Owner {
	out := map[uuid.UUID]biz.Owner{}
	for _, id := range ids {
		out[id] = biz.Owner{TenantID: testTenant, OrgID: org, CreatedBy: testUser}
	}
	return out
}

func TestAddGroupDevices(t *testing.T) {
	t.Parallel()
	e := newGroupEnv(t)
	request := []uuid.UUID{devC, devA, devB}
	gomock.InOrder(
		e.groups.EXPECT().DeviceOwners(gomock.Any(), testTenant, request, true).Return(owners(deptChild, request...), nil),
		e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).Return(staticGroup(), nil),
		e.groups.EXPECT().AddMembers(gomock.Any(), testTenant, testGroup, request, 100).
			Return([]uuid.UUID{devA, devC}, int64(5), nil),
	)
	var audits []biz.AuditEntry
	e.captureAudit(&audits)
	out, err := e.uc.AddDevices(userCtx(principal.ScopeOrgAndBelow, deptA), testTenant, testGroup, request)
	require.NoError(t, err)
	assert.Equal(t, &biz.GroupMembership{Changed: 2, MemberCount: 5}, out)
	assert.Equal(t, []int{1}, e.batch.calls, "按租户限流扣 1")
	require.Len(t, audits, 1)
	assert.Equal(t, "devices_added", audits[0].Action)
	assert.Equal(t, &biz.GroupMembershipAudit{Devices: []uuid.UUID{devC, devA}, MemberCount: 5}, audits[0].New,
		"只含实际加入的设备，按请求顺序")
	assert.Nil(t, audits[0].Old)
}

func TestRemoveGroupDevices(t *testing.T) {
	t.Parallel()
	e := newGroupEnv(t)
	request := []uuid.UUID{devB, devA}
	e.groups.EXPECT().DeviceOwners(gomock.Any(), testTenant, request, true).Return(owners(uuid.Nil, request...), nil)
	e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).Return(staticGroup(), nil)
	e.groups.EXPECT().RemoveMembers(gomock.Any(), testTenant, testGroup, request).
		Return([]uuid.UUID{devA, devB}, int64(1), nil)
	var audits []biz.AuditEntry
	e.captureAudit(&audits)
	out, err := e.uc.RemoveDevices(userCtx(principal.ScopeSelf), testTenant, testGroup, request)
	require.NoError(t, err)
	assert.Equal(t, &biz.GroupMembership{Changed: 2, MemberCount: 1}, out)
	require.Len(t, audits, 1)
	assert.Equal(t, "devices_removed", audits[0].Action)
	assert.Equal(t, &biz.GroupMembershipAudit{Devices: []uuid.UUID{devB, devA}, MemberCount: 1}, audits[0].New)
}

func TestGroupMembersIdempotent(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"add", "remove"} {
		t.Run(op, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t)
			request := []uuid.UUID{devA}
			e.groups.EXPECT().DeviceOwners(gomock.Any(), testTenant, request, true).Return(owners(deptA, devA), nil)
			e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).Return(staticGroup(), nil)
			fn := e.uc.AddDevices
			if op == "add" {
				e.groups.EXPECT().AddMembers(gomock.Any(), testTenant, testGroup, request, 100).Return(nil, int64(3), nil)
			} else {
				fn = e.uc.RemoveDevices
				e.groups.EXPECT().RemoveMembers(gomock.Any(), testTenant, testGroup, request).Return(nil, int64(3), nil)
			}
			out, err := fn(adminCtx(), testTenant, testGroup, request)
			require.NoError(t, err)
			assert.Equal(t, &biz.GroupMembership{Changed: 0, MemberCount: 3}, out, "已是或不是成员时跳过，没有审计")
		})
	}
}

func TestGroupMembersRejected(t *testing.T) {
	t.Parallel()
	many := make([]uuid.UUID, biz.MaxGroupDevicesPerRequest+1)
	for i := range many {
		many[i] = uuid.New()
	}
	tests := []struct {
		name    string
		ctx     context.Context
		devices []uuid.UUID
		setup   func(e *groupEnv)
		reason  string
		meta    map[string]string
		field   map[string]string
		noTx    bool
	}{
		{
			name: "empty", ctx: adminCtx(), reason: errorx.ReasonInvalidArgument,
			field: map[string]string{"devices": biz.RuleTooManyDevices}, noTx: true,
		},
		{
			name: "too_many", ctx: adminCtx(), devices: many, reason: errorx.ReasonInvalidArgument,
			field: map[string]string{"devices": biz.RuleTooManyDevices}, noTx: true,
		},
		{
			name: "duplicate", ctx: adminCtx(), devices: []uuid.UUID{devA, devA}, reason: errorx.ReasonInvalidArgument,
			field: map[string]string{"devices": biz.RuleDuplicateDevice}, noTx: true,
		},
		{
			name: "rate_limited", ctx: adminCtx(), devices: []uuid.UUID{devA}, reason: errorx.ReasonRateLimited, noTx: true,
			setup: func(e *groupEnv) { e.batch.err = biz.RateLimited(1) },
		},
		{
			name: "scope_unavailable", ctx: adminCtx(), devices: []uuid.UUID{devA}, reason: errorx.ReasonUnavailable,
			noTx: true, setup: func(e *groupEnv) { e.scope = fakeScope{err: biz.ErrUnavailable}; e.build() },
		},
		{
			name: "invisible_device_first_in_request_order", ctx: userCtx(principal.ScopeOrg, deptA),
			devices: []uuid.UUID{devA, devC, devB}, reason: "DEVICE_NOT_FOUND",
			meta: map[string]string{"device": "devices/" + devC.String()},
			setup: func(e *groupEnv) {
				o := owners(deptA, devA)
				for k, v := range owners(deptB, devB, devC) {
					o[k] = v
				}
				e.groups.EXPECT().DeviceOwners(gomock.Any(), testTenant, gomock.Any(), true).Return(o, nil)
			},
		},
		{
			name: "missing_device", ctx: adminCtx(), devices: []uuid.UUID{devA, devB}, reason: "DEVICE_NOT_FOUND",
			meta: map[string]string{"device": "devices/" + devB.String()},
			setup: func(e *groupEnv) {
				e.groups.EXPECT().DeviceOwners(gomock.Any(), testTenant, gomock.Any(), true).Return(owners(deptA, devA), nil)
			},
		},
		{
			name: "dynamic_group", ctx: adminCtx(), devices: []uuid.UUID{devA}, reason: "DEVICE_GROUP_TYPE_MISMATCH",
			meta: map[string]string{"device_group": "deviceGroups/" + testGroup.String(), "type": "TYPE_DYNAMIC"},
			setup: func(e *groupEnv) {
				e.groups.EXPECT().DeviceOwners(gomock.Any(), testTenant, gomock.Any(), true).Return(owners(deptA, devA), nil)
				e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).Return(dynamicGroup(), nil)
			},
		},
		{
			name: "group_not_found", ctx: adminCtx(), devices: []uuid.UUID{devA}, reason: "DEVICE_GROUP_NOT_FOUND",
			setup: func(e *groupEnv) {
				e.groups.EXPECT().DeviceOwners(gomock.Any(), testTenant, gomock.Any(), true).Return(owners(deptA, devA), nil)
				e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).
					Return(nil, biz.GroupNotFound(testGroup))
			},
		},
		{
			name: "member_quota", ctx: adminCtx(), devices: []uuid.UUID{devA}, reason: errorx.ReasonQuotaExceeded,
			setup: func(e *groupEnv) {
				e.groups.EXPECT().DeviceOwners(gomock.Any(), testTenant, gomock.Any(), true).Return(owners(deptA, devA), nil)
				e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).Return(staticGroup(), nil)
				e.groups.EXPECT().AddMembers(gomock.Any(), testTenant, testGroup, gomock.Any(), 100).
					Return(nil, int64(0), biz.QuotaExceeded(biz.QuotaDevicesPerStaticGroup))
			},
		},
		{
			name: "audit_failure", ctx: adminCtx(), devices: []uuid.UUID{devA}, reason: errorx.ReasonInternal,
			setup: func(e *groupEnv) {
				e.groups.EXPECT().DeviceOwners(gomock.Any(), testTenant, gomock.Any(), true).Return(owners(deptA, devA), nil)
				e.groups.EXPECT().GetGroup(gomock.Any(), testTenant, testGroup, biz.LockUpdate).Return(staticGroup(), nil)
				e.groups.EXPECT().AddMembers(gomock.Any(), testTenant, testGroup, gomock.Any(), 100).
					Return([]uuid.UUID{devA}, int64(4), nil)
				e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(errorx.Internal(errorx.ReasonInternal, "x"))
			},
		},
		{
			name: "owners_failure", ctx: adminCtx(), devices: []uuid.UUID{devA}, reason: errorx.ReasonInternal,
			setup: func(e *groupEnv) {
				e.groups.EXPECT().DeviceOwners(gomock.Any(), testTenant, gomock.Any(), true).
					Return(nil, errorx.Internal(errorx.ReasonInternal, "x"))
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t)
			if tc.setup != nil {
				tc.setup(e)
			}
			_, err := e.uc.AddDevices(tc.ctx, testTenant, testGroup, tc.devices)
			assert.Equal(t, tc.reason, reasonOf(err))
			for k, v := range tc.meta {
				assert.Equal(t, v, metaOf(t, err)[k])
			}
			if tc.field != nil {
				assert.Equal(t, tc.field, fieldOf(t, err))
			}
			if tc.noTx {
				assert.Empty(t, e.txCalls, "事务之前判定，没有副作用")
			}
		})
	}
}

func TestListGroups(t *testing.T) {
	t.Parallel()
	groups := []*biz.DeviceGroup{staticGroup()}
	tests := []struct {
		name    string
		ctx     context.Context
		devices []uuid.UUID
		owners  map[uuid.UUID]biz.Owner
		want    int // 期望的分组数；-1 表示不读取分组（结果为空）
	}{
		{name: "no_device_filter", ctx: userCtx(principal.ScopeSelf), want: 1},
		{
			name: "visible_device", ctx: userCtx(principal.ScopeOrgAndBelow, deptA), devices: []uuid.UUID{devA},
			owners: owners(deptChild, devA), want: 1,
		},
		{
			name: "invisible_device", ctx: userCtx(principal.ScopeOrg, deptA), devices: []uuid.UUID{devA},
			owners: owners(deptB, devA), want: -1,
		},
		{name: "missing_device", ctx: adminCtx(), devices: []uuid.UUID{devA}, owners: owners(deptA), want: -1},
		{
			name: "one_of_two_invisible", ctx: userCtx(principal.ScopeOrg, deptA), devices: []uuid.UUID{devA, devB},
			owners: map[uuid.UUID]biz.Owner{
				devA: {TenantID: testTenant, OrgID: deptA}, devB: {TenantID: testTenant, CreatedBy: otherUser},
			}, want: -1,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t)
			q := biz.GroupQuery{DeviceIDs: tc.devices}
			if tc.devices != nil {
				e.groups.EXPECT().DeviceOwners(gomock.Any(), testTenant, tc.devices, false).Return(tc.owners, nil)
			}
			if tc.want >= 0 {
				e.groups.EXPECT().ListGroups(gomock.Any(), testTenant, q).Return(groups, nil)
				e.groups.EXPECT().CountGroups(gomock.Any(), testTenant, q).Return(int64(7), nil)
			}
			out, err := e.uc.List(tc.ctx, testTenant, q)
			require.NoError(t, err)
			assert.Equal(t, []string{"snapshot"}, e.txCalls)
			if tc.want < 0 {
				assert.Empty(t, out.Groups, "设备不可见时结果为空，与设备不存在不可区分")
				assert.Zero(t, out.Total)
				return
			}
			assert.Len(t, out.Groups, tc.want)
			assert.Equal(t, int64(7), out.Total)
		})
	}
}

func TestListGroupsFailures(t *testing.T) {
	t.Parallel()
	e := newGroupEnv(t)
	e.scope = fakeScope{err: biz.ErrUnavailable}
	e.build()
	_, err := e.uc.List(adminCtx(), testTenant, biz.GroupQuery{DeviceIDs: []uuid.UUID{devA}})
	assert.Equal(t, errorx.ReasonUnavailable, reasonOf(err), "展开范围失败")
	assert.Empty(t, e.txCalls)

	e = newGroupEnv(t)
	e.groups.EXPECT().ListGroups(gomock.Any(), testTenant, gomock.Any()).Return(nil, errBoom)
	_, err = e.uc.List(adminCtx(), testTenant, biz.GroupQuery{})
	require.ErrorIs(t, err, errBoom)

	e = newGroupEnv(t)
	e.groups.EXPECT().DeviceOwners(gomock.Any(), testTenant, gomock.Any(), false).Return(nil, errBoom)
	_, err = e.uc.List(adminCtx(), testTenant, biz.GroupQuery{DeviceIDs: []uuid.UUID{devA}})
	require.ErrorIs(t, err, errBoom)
}
