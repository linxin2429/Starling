package biz_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
)

// 部门用例单测的调用方与固定时间。
var (
	ducCaller  = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-00000000c0de")
	ducNow     = time.Date(2026, 11, 22, 8, 0, 0, 0, time.UTC)
	errDucBoom = errors.New("boom")
)

type ducClock struct{}

func (ducClock) Now() time.Time { return ducNow }

// ducEnv 是部门用例的测试环境：仓储为 mock，事务、事件、审计为记录型替身。
type ducEnv struct {
	tx      *fakeTx
	repo    *mock.MockDepartmentRepo
	roles   *mock.MockRoleRepo
	users   *mock.MockUserRepo
	vrepo   *mock.MockVersionRepo
	events  *recordingEvents
	auditor *recordingAuditor
	ids     *seqIDs
	uc      *biz.DepartmentUsecase
	tree    orgTree
}

func newDucEnv(t *testing.T) *ducEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &ducEnv{
		tx: &fakeTx{}, repo: mock.NewMockDepartmentRepo(ctrl), roles: mock.NewMockRoleRepo(ctrl),
		users: mock.NewMockUserRepo(ctrl), vrepo: mock.NewMockVersionRepo(ctrl), events: &recordingEvents{},
		auditor: &recordingAuditor{}, ids: &seqIDs{n: 100}, tree: newOrgTree(),
	}
	e.uc = biz.NewDepartmentUsecase(biz.DepartmentDeps{
		Tx: e.tx, Callers: biz.NewCallerResolver(e.tx, e.roles, e.repo), Departments: e.repo, Roles: e.roles,
		Users: e.users, VersionRepo: e.vrepo,
		Versions: biz.NewVersions(e.vrepo, nil, nil, e.events, newCountingMetrics()),
		Events:   e.events, Auditor: e.auditor, Clock: ducClock{}, IDs: e.ids,
	})
	return e
}

// ducCtx 返回携带用户主体的 context（没有角色，权限与部门用例无关；数据范围取 ds / orgs）。
func ducCtx(t *testing.T, ds principal.DataScope, orgs ...uuid.UUID) context.Context {
	t.Helper()
	p := &principal.Principal{Type: principal.TypeUser, ID: ducCaller.String(), TenantID: tenantA.String(), DataScope: ds}
	for _, o := range orgs {
		p.OrgIDs = append(p.OrgIDs, o.String())
	}
	return principal.WithPrincipal(t.Context(), p)
}

func ducPadm(t *testing.T) context.Context {
	t.Helper()
	return principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, ID: ducCaller.String(), TenantID: tenantA.String(), PlatformAdmin: true,
		HomeTenantID: biz.PlatformTenantID.String(),
	})
}

func (e *ducEnv) expectLock() *gomock.Call {
	return e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(&biz.TenantSetting{TenantID: tenantA}, nil)
}

func (e *ducEnv) expectOrgBump() *gomock.Call {
	e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), tenantA, biz.EpochGrant, tenantA).
		DoAndReturn(epochAdvanced)
	return e.vrepo.EXPECT().BumpOrgTreeVersion(gomock.Any(), tenantA).
		Return(&biz.TenantSetting{TenantID: tenantA, PermVersion: 2, OrgTreeVersion: 5}, nil)
}

func (e *ducEnv) expectGet(d *biz.Department, lock biz.LockMode) *gomock.Call {
	return e.repo.EXPECT().GetDepartment(gomock.Any(), tenantA, d.ID, lock).Return(d.Clone(), nil)
}

func ducAssertReason(t *testing.T, err error, reason string) {
	t.Helper()
	require.Error(t, err)
	assert.Equal(t, reason, errorx.ReasonOf(err), err.Error())
}

func TestDepartmentGetAndList(t *testing.T) {
	t.Parallel()
	e := newDucEnv(t)
	tr := e.tree

	e.expectGet(tr.A1, biz.LockNone)
	d, err := e.uc.GetDepartment(ducCtx(t, principal.ScopeOrgAndBelow, tr.A.ID), tr.A1.ID)
	require.NoError(t, err)
	assert.Equal(t, tr.A1.ID, d.ID)
	assert.Equal(t, 1, e.tx.snapshots, "读取在只读快照中执行")

	e.expectGet(tr.B, biz.LockNone)
	_, err = e.uc.GetDepartment(ducCtx(t, principal.ScopeOrgAndBelow, tr.A.ID), tr.B.ID)
	ducAssertReason(t, err, "DEPARTMENT_NOT_FOUND")
	assert.Equal(t, tr.B.ID.String(), errorx.From(err).Metadata()["department_id"])

	e.repo.EXPECT().GetDepartment(gomock.Any(), tenantA, tr.X.ID, biz.LockNone).Return(nil, biz.ErrDepartmentNotFound)
	_, err = e.uc.GetDepartment(ducPadm(t), tr.X.ID)
	require.ErrorIs(t, err, biz.ErrDepartmentNotFound)

	_, err = e.uc.GetDepartment(t.Context(), tr.X.ID)
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))

	q := listing.Query{
		Filter: []listing.FilterCondition{{Field: "kind", Op: listing.OpEq, Value: "department"}},
		Page:   listing.Page{Limit: 3},
	}
	scope := biz.OrgScope{SubtreeRoots: []uuid.UUID{tr.A.ID}}
	e.repo.EXPECT().ListDepartments(gomock.Any(), tenantA, q, scope).Return([]*biz.Department{tr.A, tr.A1}, nil)
	e.repo.EXPECT().CountDepartments(gomock.Any(), tenantA, q.Filter, scope).Return(int64(2), nil)
	page, err := e.uc.ListDepartments(ducCtx(t, principal.ScopeOrgAndBelow, tr.A.ID), q)
	require.NoError(t, err)
	assert.Len(t, page.Departments, 2)
	assert.Equal(t, int64(2), page.TotalSize)

	self := biz.OrgScope{CreatedBy: "user:" + ducCaller.String()}
	e.repo.EXPECT().ListDepartments(gomock.Any(), tenantA, q, self).Return(nil, errDucBoom)
	_, err = e.uc.ListDepartments(ducCtx(t, principal.ScopeSelf), q)
	require.ErrorIs(t, err, errDucBoom)
	e.repo.EXPECT().ListDepartments(gomock.Any(), tenantA, q, biz.OrgScope{All: true}).Return(nil, nil)
	e.repo.EXPECT().CountDepartments(gomock.Any(), tenantA, q.Filter, biz.OrgScope{All: true}).Return(int64(0), errDucBoom)
	_, err = e.uc.ListDepartments(ducPadm(t), q)
	require.ErrorIs(t, err, errDucBoom)
	_, err = e.uc.ListDepartments(t.Context(), q)
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
}

func TestDepartmentCreate(t *testing.T) {
	t.Parallel()
	e := newDucEnv(t)
	tr := e.tree
	ctx := ducCtx(t, principal.ScopeOrgAndBelow, tr.A.ID)
	leader := uuid.New()

	e.expectLock()
	e.expectGet(tr.A, biz.LockKeyShare)
	e.repo.EXPECT().CountTenantDepartments(gomock.Any(), tenantA).Return(10, nil)
	e.users.EXPECT().GetUser(gomock.Any(), tenantA, leader, biz.LockShare).
		Return(&biz.User{ID: leader, DepartmentID: tr.A1.ID}, nil)
	e.repo.EXPECT().ExpandSubtrees(gomock.Any(), tenantA, []uuid.UUID{tr.A.ID}, biz.MaxExpandDepartments).
		Return([]uuid.UUID{tr.A.ID, tr.A1.ID}, nil)
	var inserted *biz.Department
	e.repo.EXPECT().InsertDepartment(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, d *biz.Department) error {
		inserted = d
		return nil
	})
	e.expectOrgBump()
	d, err := e.uc.CreateDepartment(ctx, biz.DepartmentInput{
		ParentID: tr.A.ID, DisplayName: "研发", SortOrder: 3, LeaderUserID: leader,
	})
	require.NoError(t, err)
	assert.Same(t, inserted, d)
	assert.Equal(t, biz.ChildDepartmentPath(tr.A.Path, d.ID), d.Path)
	assert.Equal(t, tr.A.Depth+1, d.Depth)
	assert.Equal(t, biz.DepartmentKindDepartment, d.Kind, "未指定的类型按 department 处理")
	assert.Equal(t, int64(1), d.Revision)
	assert.Equal(t, ducNow, d.CreatedAt)
	assert.Equal(t, "user:"+ducCaller.String(), d.CreatedBy)
	assert.Equal(t, []uuid.UUID{tenantA}, e.tx.tenants, "在调用方租户的事务内执行")
	require.Len(t, e.auditor.entries, 1)
	entry := e.auditor.entries[0]
	assert.Equal(t, "department", entry.Entity)
	assert.Equal(t, "created", entry.Action)
	assert.Equal(t, "iam.iot/Department", entry.ResourceType)
	assert.Equal(t, "departments/"+d.ID.String(), entry.ResourceName)
	assert.Nil(t, entry.Old)
	assert.Same(t, d, entry.New)
	require.Len(t, e.events.events, 1)
	assert.Equal(t, biz.PermReasonDepartmentTreeChanged, e.events.events[0].Payload.(biz.PermissionChanged).Reason)

	// 平台管理员在根位置创建（不指定负责人）。
	e.expectLock()
	e.repo.EXPECT().CountTenantDepartments(gomock.Any(), tenantA).Return(0, nil)
	e.repo.EXPECT().InsertDepartment(gomock.Any(), gomock.Any()).Return(nil)
	e.expectOrgBump()
	root, err := e.uc.CreateDepartment(ducPadm(t), biz.DepartmentInput{DisplayName: "总部"})
	require.NoError(t, err)
	assert.True(t, root.IsRoot())
	assert.Equal(t, 1, root.Depth)
	assert.Equal(t, biz.ChildDepartmentPath("", root.ID), root.Path)
}

func TestDepartmentCreateRejects(t *testing.T) {
	t.Parallel()
	tr := newOrgTree()
	deep := newDept(deptID(50), nil)
	for deep.Depth < biz.MaxDepartmentDepth {
		deep = newDept(deptID(byte(50+deep.Depth)), deep)
	}
	selfParent := newDept(deptID(60), tr.R)
	selfParent.CreatedBy = "user:" + ducCaller.String()
	leader := uuid.New()
	valid := biz.DepartmentInput{ParentID: tr.A.ID, DisplayName: "x"}
	withLeader := valid
	withLeader.LeaderUserID = leader

	tests := []struct {
		name   string
		ds     principal.DataScope
		orgs   []uuid.UUID
		in     biz.DepartmentInput
		setup  func(e *ducEnv)
		reason string
		err    error
	}{
		{name: "空显示名", ds: principal.ScopeAll, in: biz.DepartmentInput{DisplayName: "  "}, reason: "INVALID_ARGUMENT"},
		{
			name: "显示名过长", ds: principal.ScopeAll,
			in: biz.DepartmentInput{DisplayName: strings.Repeat("名", 65)}, reason: "INVALID_ARGUMENT",
		},
		{
			name: "不支持 customer", ds: principal.ScopeAll,
			in: biz.DepartmentInput{DisplayName: "x", Kind: biz.DepartmentKindCustomer}, reason: "INVALID_ARGUMENT",
		},
		{
			name: "排序号为负", ds: principal.ScopeAll, in: biz.DepartmentInput{DisplayName: "x", SortOrder: -1},
			reason: "INVALID_ARGUMENT",
		},
		{
			name: "根部门要求 ALL", ds: principal.ScopeOrgAndBelow, orgs: []uuid.UUID{tr.A.ID},
			in: biz.DepartmentInput{DisplayName: "x"}, reason: "PERMISSION_NOT_GRANTABLE",
		},
		{
			name: "SELF 不能建根部门", ds: principal.ScopeSelf, in: biz.DepartmentInput{DisplayName: "x"},
			reason: "PERMISSION_NOT_GRANTABLE",
		},
		{
			name: "锁租户失败", ds: principal.ScopeAll, in: valid,
			setup: func(e *ducEnv) {
				e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(nil, errDucBoom)
			}, err: errDucBoom,
		},
		{
			name: "上级不可见", ds: principal.ScopeOrgAndBelow, orgs: []uuid.UUID{tr.B.ID}, in: valid,
			setup: func(e *ducEnv) { e.expectLock(); e.expectGet(tr.A, biz.LockKeyShare) }, reason: "DEPARTMENT_NOT_FOUND",
		},
		{
			name: "上级不存在", ds: principal.ScopeAll, in: valid,
			setup: func(e *ducEnv) {
				e.expectLock()
				e.repo.EXPECT().GetDepartment(gomock.Any(), tenantA, tr.A.ID, biz.LockKeyShare).
					Return(nil, biz.ErrDepartmentNotFound)
			}, reason: "DEPARTMENT_NOT_FOUND",
		},
		{
			name: "本部门范围不能建看不见的下级", ds: principal.ScopeOrg, orgs: []uuid.UUID{tr.A.ID}, in: valid,
			setup: func(e *ducEnv) { e.expectLock(); e.expectGet(tr.A, biz.LockKeyShare) }, reason: "PERMISSION_NOT_GRANTABLE",
		},
		{
			name: "SELF 上级须为本人创建", ds: principal.ScopeSelf, in: valid,
			setup: func(e *ducEnv) { e.expectLock(); e.expectGet(tr.A, biz.LockKeyShare) }, reason: "DEPARTMENT_NOT_FOUND",
		},
		{
			name: "层级超限", ds: principal.ScopeAll, in: biz.DepartmentInput{ParentID: deep.ID, DisplayName: "x"},
			setup: func(e *ducEnv) { e.expectLock(); e.expectGet(deep, biz.LockKeyShare) }, reason: "DEPARTMENT_TREE_INVALID",
		},
		{
			name: "统计失败", ds: principal.ScopeAll, in: valid,
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(tr.A, biz.LockKeyShare)
				e.repo.EXPECT().CountTenantDepartments(gomock.Any(), tenantA).Return(0, errDucBoom)
			}, err: errDucBoom,
		},
		{
			name: "部门数超限", ds: principal.ScopeAll, in: valid,
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(tr.A, biz.LockKeyShare)
				e.repo.EXPECT().CountTenantDepartments(gomock.Any(), tenantA).Return(biz.MaxDepartmentsPerTenant, nil)
			}, reason: "DEPARTMENT_TREE_INVALID",
		},
		{
			name: "负责人不存在", ds: principal.ScopeAll, in: withLeader,
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(tr.A, biz.LockKeyShare)
				e.repo.EXPECT().CountTenantDepartments(gomock.Any(), tenantA).Return(1, nil)
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, leader, biz.LockShare).Return(nil, biz.ErrUserNotFound)
			}, reason: "USER_NOT_FOUND",
		},
		{
			name: "负责人不可见", ds: principal.ScopeOrgAndBelow, orgs: []uuid.UUID{tr.A.ID}, in: withLeader,
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(tr.A, biz.LockKeyShare)
				e.repo.EXPECT().CountTenantDepartments(gomock.Any(), tenantA).Return(1, nil)
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, leader, biz.LockShare).
					Return(&biz.User{ID: leader, DepartmentID: tr.B.ID}, nil)
				e.repo.EXPECT().ExpandSubtrees(gomock.Any(), tenantA, []uuid.UUID{tr.A.ID}, biz.MaxExpandDepartments).
					Return([]uuid.UUID{tr.A.ID, tr.A1.ID}, nil)
			}, reason: "USER_NOT_FOUND",
		},
		{
			name: "负责人可见性展开失败", ds: principal.ScopeOrgAndBelow, orgs: []uuid.UUID{tr.A.ID}, in: withLeader,
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(tr.A, biz.LockKeyShare)
				e.repo.EXPECT().CountTenantDepartments(gomock.Any(), tenantA).Return(1, nil)
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, leader, biz.LockShare).
					Return(&biz.User{ID: leader, DepartmentID: tr.B.ID}, nil)
				e.repo.EXPECT().ExpandSubtrees(gomock.Any(), tenantA, []uuid.UUID{tr.A.ID}, biz.MaxExpandDepartments).
					Return(nil, errDucBoom)
			}, err: errDucBoom,
		},
		{
			name: "同级重名", ds: principal.ScopeSelf, in: biz.DepartmentInput{ParentID: selfParent.ID, DisplayName: "x"},
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(selfParent, biz.LockKeyShare)
				e.repo.EXPECT().CountTenantDepartments(gomock.Any(), tenantA).Return(1, nil)
				e.repo.EXPECT().InsertDepartment(gomock.Any(), gomock.Any()).Return(biz.ErrDepartmentNameDuplicated)
			}, reason: "DEPARTMENT_NAME_DUPLICATED",
		},
		{
			name: "递增版本失败", ds: principal.ScopeAll, in: valid,
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(tr.A, biz.LockKeyShare)
				e.repo.EXPECT().CountTenantDepartments(gomock.Any(), tenantA).Return(1, nil)
				e.repo.EXPECT().InsertDepartment(gomock.Any(), gomock.Any()).Return(nil)
				e.vrepo.EXPECT().BumpOrgTreeVersion(gomock.Any(), tenantA).Return(nil, errDucBoom)
			}, err: errDucBoom,
		},
		{
			name: "审计失败", ds: principal.ScopeAll, in: valid,
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(tr.A, biz.LockKeyShare)
				e.repo.EXPECT().CountTenantDepartments(gomock.Any(), tenantA).Return(1, nil)
				e.repo.EXPECT().InsertDepartment(gomock.Any(), gomock.Any()).Return(nil)
				e.expectOrgBump()
				e.auditor.err = errDucBoom
			}, err: errDucBoom,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newDucEnv(t)
			if tt.setup != nil {
				tt.setup(e)
			}
			_, err := e.uc.CreateDepartment(ducCtx(t, tt.ds, tt.orgs...), tt.in)
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
			} else {
				ducAssertReason(t, err, tt.reason)
			}
			assert.Empty(t, e.auditor.entries, "失败时不写审计")
		})
	}
	_, err := newDucEnv(t).uc.CreateDepartment(t.Context(), biz.DepartmentInput{DisplayName: "x"})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
}

func ducPtr[T any](v T) *T { return &v }

func TestDepartmentUpdate(t *testing.T) {
	t.Parallel()
	tr := newOrgTree()
	cur := tr.A1.Clone()
	cur.DisplayName, cur.SortOrder, cur.Revision = "旧名", 1, 4
	cur.LeaderUserID = uuid.New()
	newLeader := uuid.New()
	updated := cur.Clone()
	updated.DisplayName, updated.Revision = "新名", 5

	t.Run("改名只锁部门行", func(t *testing.T) {
		t.Parallel()
		e := newDucEnv(t)
		e.expectGet(cur, biz.LockUpdate)
		e.repo.EXPECT().UpdateDepartment(gomock.Any(), tenantA, cur.ID, biz.DepartmentPatch{DisplayName: ducPtr("新名")}).
			Return(updated, nil)
		got, err := e.uc.UpdateDepartment(ducCtx(t, principal.ScopeAll), cur.ID,
			biz.DepartmentPatch{DisplayName: ducPtr("新名"), SortOrder: ducPtr(int32(1))}, 4)
		require.NoError(t, err)
		assert.Same(t, updated, got)
		require.Len(t, e.auditor.entries, 1)
		assert.Equal(t, "updated", e.auditor.entries[0].Action)
		assert.Equal(t, cur, e.auditor.entries[0].Old)
		assert.Empty(t, e.events.events, "非结构性变更不递增版本")
	})
	t.Run("幂等无操作", func(t *testing.T) {
		t.Parallel()
		e := newDucEnv(t)
		e.expectLock()
		e.expectGet(cur, biz.LockUpdate)
		got, err := e.uc.UpdateDepartment(ducCtx(t, principal.ScopeAll), cur.ID,
			biz.DepartmentPatch{DisplayName: ducPtr("旧名"), LeaderUserID: ducPtr(cur.LeaderUserID)}, 0)
		require.NoError(t, err)
		assert.Equal(t, cur.Revision, got.Revision)
		assert.Empty(t, e.auditor.entries)
	})
	t.Run("设置负责人：租户锁 → 部门 → 用户", func(t *testing.T) {
		t.Parallel()
		e := newDucEnv(t)
		gomock.InOrder(
			e.expectLock(),
			e.expectGet(cur, biz.LockUpdate),
			e.users.EXPECT().GetUser(gomock.Any(), tenantA, newLeader, biz.LockShare).
				Return(&biz.User{ID: newLeader}, nil),
			e.repo.EXPECT().UpdateDepartment(gomock.Any(), tenantA, cur.ID,
				biz.DepartmentPatch{LeaderUserID: &newLeader}).Return(updated, nil),
		)
		_, err := e.uc.UpdateDepartment(ducPadm(t), cur.ID, biz.DepartmentPatch{LeaderUserID: &newLeader}, 0)
		require.NoError(t, err)
		assert.Len(t, e.auditor.entries, 1)
	})
	t.Run("清空负责人不锁租户与用户", func(t *testing.T) {
		t.Parallel()
		e := newDucEnv(t)
		e.expectGet(cur, biz.LockUpdate)
		e.repo.EXPECT().UpdateDepartment(gomock.Any(), tenantA, cur.ID,
			biz.DepartmentPatch{LeaderUserID: ducPtr(uuid.Nil), SortOrder: ducPtr(int32(9))}).Return(updated, nil)
		_, err := e.uc.UpdateDepartment(ducCtx(t, principal.ScopeAll), cur.ID,
			biz.DepartmentPatch{LeaderUserID: ducPtr(uuid.Nil), SortOrder: ducPtr(int32(9))}, 0)
		require.NoError(t, err)
	})

	tests := []struct {
		name   string
		ctx    func(t *testing.T) context.Context
		patch  biz.DepartmentPatch
		rev    int64
		setup  func(e *ducEnv)
		reason string
		err    error
	}{
		{name: "显示名为空", patch: biz.DepartmentPatch{DisplayName: ducPtr("")}, reason: "INVALID_ARGUMENT"},
		{name: "排序号为负", patch: biz.DepartmentPatch{SortOrder: ducPtr(int32(-1))}, reason: "INVALID_ARGUMENT"},
		{
			name: "不可见", ctx: func(t *testing.T) context.Context {
				return ducCtx(t, principal.ScopeOrg, tr.B.ID)
			},
			patch: biz.DepartmentPatch{SortOrder: ducPtr(int32(2))},
			setup: func(e *ducEnv) { e.expectGet(cur, biz.LockUpdate) }, reason: "DEPARTMENT_NOT_FOUND",
		},
		{
			name: "etag 不匹配", patch: biz.DepartmentPatch{SortOrder: ducPtr(int32(2))}, rev: 3,
			setup: func(e *ducEnv) { e.expectGet(cur, biz.LockUpdate) }, reason: errorx.ReasonConflict,
		},
		{
			name: "锁租户失败", patch: biz.DepartmentPatch{LeaderUserID: &newLeader},
			setup: func(e *ducEnv) {
				e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(nil, errDucBoom)
			}, err: errDucBoom,
		},
		{
			name: "负责人已删除", patch: biz.DepartmentPatch{LeaderUserID: &newLeader},
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(cur, biz.LockUpdate)
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, newLeader, biz.LockShare).Return(nil, biz.ErrUserNotFound)
			}, reason: "USER_NOT_FOUND",
		},
		{
			name: "SELF 看不到负责人", ctx: func(t *testing.T) context.Context {
				return ducCtx(t, principal.ScopeSelf)
			},
			patch: biz.DepartmentPatch{LeaderUserID: &newLeader},
			setup: func(e *ducEnv) {
				mine := cur.Clone()
				mine.CreatedBy = "user:" + ducCaller.String()
				e.expectLock()
				e.expectGet(mine, biz.LockUpdate)
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, newLeader, biz.LockShare).
					Return(&biz.User{ID: newLeader, CreatedBy: "user:other"}, nil)
			}, reason: "USER_NOT_FOUND",
		},
		{
			name: "同级重名", patch: biz.DepartmentPatch{DisplayName: ducPtr("重名")},
			setup: func(e *ducEnv) {
				e.expectGet(cur, biz.LockUpdate)
				e.repo.EXPECT().UpdateDepartment(gomock.Any(), tenantA, cur.ID, gomock.Any()).
					Return(nil, biz.ErrDepartmentNameDuplicated)
			}, reason: "DEPARTMENT_NAME_DUPLICATED",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newDucEnv(t)
			if tt.setup != nil {
				tt.setup(e)
			}
			ctx := ducCtx(t, principal.ScopeAll)
			if tt.ctx != nil {
				ctx = tt.ctx(t)
			}
			_, err := e.uc.UpdateDepartment(ctx, cur.ID, tt.patch, tt.rev)
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
			} else {
				ducAssertReason(t, err, tt.reason)
			}
			assert.Empty(t, e.auditor.entries)
		})
	}
	_, err := newDucEnv(t).uc.UpdateDepartment(t.Context(), cur.ID, biz.DepartmentPatch{}, 0)
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
}

func TestDepartmentMove(t *testing.T) {
	t.Parallel()
	tr := newOrgTree()
	src := tr.A.Clone()
	src.Revision, src.DisplayName = 2, "研发部"

	t.Run("移到新上级", func(t *testing.T) {
		t.Parallel()
		e := newDucEnv(t)
		newPath := biz.ChildDepartmentPath(tr.B.Path, src.ID)
		moved := src.Clone()
		moved.ParentID, moved.Path, moved.Depth, moved.Revision = tr.B.ID, newPath, 3, 3
		gomock.InOrder(
			e.expectLock(),
			e.expectGet(src, biz.LockUpdate),
			e.expectGet(tr.B, biz.LockKeyShare),
			e.repo.EXPECT().SubtreeMaxDepth(gomock.Any(), tenantA, src.Path).Return(3, nil),
			e.repo.EXPECT().MoveDepartment(gomock.Any(), tenantA, src.ID, tr.B.ID, src.Path, newPath, 1).Return(moved, nil),
			e.expectOrgBump(),
		)
		got, err := e.uc.MoveDepartment(ducCtx(t, principal.ScopeOrgAndBelow, tr.R.ID), src.ID, tr.B.ID, 2)
		require.NoError(t, err)
		assert.Same(t, moved, got)
		require.Len(t, e.auditor.entries, 1)
		assert.Equal(t, "moved", e.auditor.entries[0].Action)
		require.Len(t, e.events.events, 1)
	})
	t.Run("移为根部门", func(t *testing.T) {
		t.Parallel()
		e := newDucEnv(t)
		newPath := biz.ChildDepartmentPath("", src.ID)
		e.expectLock()
		e.expectGet(src, biz.LockUpdate)
		e.repo.EXPECT().SubtreeMaxDepth(gomock.Any(), tenantA, src.Path).Return(3, nil)
		e.repo.EXPECT().MoveDepartment(gomock.Any(), tenantA, src.ID, uuid.Nil, src.Path, newPath, -1).Return(src, nil)
		e.expectOrgBump()
		_, err := e.uc.MoveDepartment(ducPadm(t), src.ID, uuid.Nil, 0)
		require.NoError(t, err)
	})
	t.Run("上级不变为幂等无操作", func(t *testing.T) {
		t.Parallel()
		e := newDucEnv(t)
		e.expectLock()
		e.expectGet(src, biz.LockUpdate)
		got, err := e.uc.MoveDepartment(ducCtx(t, principal.ScopeAll), src.ID, tr.R.ID, 0)
		require.NoError(t, err)
		assert.Equal(t, src.Revision, got.Revision)
		assert.Empty(t, e.auditor.entries)
		assert.Empty(t, e.events.events)
	})

	tests := []struct {
		name   string
		ds     principal.DataScope
		orgs   []uuid.UUID
		parent uuid.UUID
		rev    int64
		setup  func(e *ducEnv)
		reason string
		md     map[string]string
		err    error
	}{
		{
			name: "锁租户失败", ds: principal.ScopeAll, parent: tr.B.ID,
			setup: func(e *ducEnv) {
				e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(nil, errDucBoom)
			}, err: errDucBoom,
		},
		{
			name: "源部门不可见", ds: principal.ScopeOrgAndBelow, orgs: []uuid.UUID{tr.B.ID}, parent: tr.B.ID,
			setup: func(e *ducEnv) { e.expectLock(); e.expectGet(src, biz.LockUpdate) }, reason: "DEPARTMENT_NOT_FOUND",
		},
		{
			name: "etag 不匹配", ds: principal.ScopeAll, parent: tr.B.ID, rev: 1,
			setup: func(e *ducEnv) { e.expectLock(); e.expectGet(src, biz.LockUpdate) }, reason: errorx.ReasonConflict,
		},
		{
			name: "新上级不可见", ds: principal.ScopeOrgAndBelow, orgs: []uuid.UUID{tr.A.ID}, parent: tr.B.ID,
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(src, biz.LockUpdate)
				e.expectGet(tr.B, biz.LockKeyShare)
			}, reason: "DEPARTMENT_NOT_FOUND",
		},
		{
			name: "移为根部门要求 ALL", ds: principal.ScopeOrgAndBelow, orgs: []uuid.UUID{tr.R.ID}, parent: uuid.Nil,
			setup: func(e *ducEnv) { e.expectLock(); e.expectGet(src, biz.LockUpdate) }, reason: "PERMISSION_NOT_GRANTABLE",
		},
		{
			name: "移到自身之下", ds: principal.ScopeAll, parent: src.ID,
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(src, biz.LockUpdate)
				e.expectGet(src, biz.LockKeyShare)
			}, reason: "DEPARTMENT_TREE_INVALID",
		},
		{
			name: "移到下级之下", ds: principal.ScopeAll, parent: tr.A1.ID,
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(src, biz.LockUpdate)
				e.expectGet(tr.A1, biz.LockKeyShare)
			}, reason: "DEPARTMENT_TREE_INVALID",
		},
		{
			name: "统计子树失败", ds: principal.ScopeAll, parent: tr.B.ID,
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(src, biz.LockUpdate)
				e.expectGet(tr.B, biz.LockKeyShare)
				e.repo.EXPECT().SubtreeMaxDepth(gomock.Any(), tenantA, src.Path).Return(0, errDucBoom)
			}, err: errDucBoom,
		},
		{
			name: "移动后超过层级上限", ds: principal.ScopeAll, parent: tr.B.ID,
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(src, biz.LockUpdate)
				e.expectGet(tr.B, biz.LockKeyShare)
				e.repo.EXPECT().SubtreeMaxDepth(gomock.Any(), tenantA, src.Path).Return(biz.MaxDepartmentDepth, nil)
			}, reason: "DEPARTMENT_TREE_INVALID",
		},
		{
			name: "新上级下重名", ds: principal.ScopeAll, parent: tr.B.ID,
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(src, biz.LockUpdate)
				e.expectGet(tr.B, biz.LockKeyShare)
				e.repo.EXPECT().SubtreeMaxDepth(gomock.Any(), tenantA, src.Path).Return(2, nil)
				e.repo.EXPECT().MoveDepartment(gomock.Any(), tenantA, src.ID, tr.B.ID, gomock.Any(), gomock.Any(), 1).
					Return(nil, biz.ErrDepartmentNameDuplicated)
			}, reason: "DEPARTMENT_NAME_DUPLICATED", md: map[string]string{"display_name": src.DisplayName},
		},
		{
			name: "递增版本失败", ds: principal.ScopeAll, parent: tr.B.ID,
			setup: func(e *ducEnv) {
				e.expectLock()
				e.expectGet(src, biz.LockUpdate)
				e.expectGet(tr.B, biz.LockKeyShare)
				e.repo.EXPECT().SubtreeMaxDepth(gomock.Any(), tenantA, src.Path).Return(2, nil)
				e.repo.EXPECT().MoveDepartment(gomock.Any(), tenantA, src.ID, tr.B.ID, gomock.Any(), gomock.Any(), 1).
					Return(src, nil)
				e.vrepo.EXPECT().BumpOrgTreeVersion(gomock.Any(), tenantA).Return(nil, errDucBoom)
			}, err: errDucBoom,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newDucEnv(t)
			tt.setup(e)
			_, err := e.uc.MoveDepartment(ducCtx(t, tt.ds, tt.orgs...), src.ID, tt.parent, tt.rev)
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
			} else {
				ducAssertReason(t, err, tt.reason)
			}
			if tt.md != nil {
				assert.Equal(t, tt.md, errorx.From(err).Metadata())
			}
			assert.Empty(t, e.auditor.entries)
		})
	}
	_, err := newDucEnv(t).uc.MoveDepartment(t.Context(), src.ID, uuid.Nil, 0)
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
}

func TestDepartmentDelete(t *testing.T) {
	t.Parallel()
	tr := newOrgTree()
	target := tr.A1.Clone()
	target.Revision = 7

	t.Run("无引用", func(t *testing.T) {
		t.Parallel()
		e := newDucEnv(t)
		gomock.InOrder(
			e.expectLock(),
			e.expectGet(target, biz.LockUpdate),
			e.repo.EXPECT().HasChildren(gomock.Any(), tenantA, target.ID).Return(false, nil),
			e.repo.EXPECT().HasMembers(gomock.Any(), tenantA, target.ID).Return(false, nil),
			e.repo.EXPECT().DeleteRoleDepartmentRefs(gomock.Any(), tenantA, target.ID).Return(nil, nil),
			e.repo.EXPECT().DeleteDepartment(gomock.Any(), tenantA, target.ID).Return(nil),
			e.expectOrgBump(),
		)
		require.NoError(t, e.uc.DeleteDepartment(ducCtx(t, principal.ScopeAll), target.ID, 7))
		require.Len(t, e.events.events, 2)
		assert.Equal(t, biz.PermReasonDepartmentTreeChanged, e.events.events[0].Payload.(biz.PermissionChanged).Reason)
		deleted := e.events.events[1]
		assert.Equal(t, biz.DepartmentDeleted{DepartmentID: target.ID, ParentDepartmentID: tr.A.ID}, deleted.Payload)
		assert.Equal(t, int64(7), deleted.AggregateVersion)
		assert.Equal(t, target.ID.String(), deleted.AggregateID)
		require.Len(t, e.auditor.entries, 1)
		entry := e.auditor.entries[0]
		assert.Equal(t, "deleted", entry.Action)
		assert.Nil(t, entry.New)
		assert.Equal(t, target, entry.Old)
		assert.Equal(t, "department", entry.Entity)
		assert.Equal(t, "departments/"+target.ID.String(), entry.ResourceName)
	})
	t.Run("移除角色引用、递增权限版本并逐个审计角色", func(t *testing.T) {
		t.Parallel()
		e := newDucEnv(t)
		codes := []string{"auditor", "ops"}
		// auditor 还引用一个排在被删部门之前的部门（前值须按 ID 升序把被删部门放回原位），ops 只引用被删部门。
		kept := uuid.MustParse("00000000-0000-7000-8000-000000000001")
		auditorRole := &biz.Role{ID: uuid.New(), Code: "auditor", CustomDepartmentIDs: []uuid.UUID{kept}, Revision: 4}
		opsRole := &biz.Role{ID: uuid.New(), Code: "ops", Revision: 2}
		gomock.InOrder(
			e.expectLock(),
			e.expectGet(target, biz.LockUpdate),
			e.repo.EXPECT().HasChildren(gomock.Any(), tenantA, target.ID).Return(false, nil),
			e.repo.EXPECT().HasMembers(gomock.Any(), tenantA, target.ID).Return(false, nil),
			e.repo.EXPECT().DeleteRoleDepartmentRefs(gomock.Any(), tenantA, target.ID).Return(codes, nil),
			e.vrepo.EXPECT().BumpPermVersion(gomock.Any(), tenantA).
				Return(&biz.TenantSetting{TenantID: tenantA, PermVersion: 3}, nil),
			e.roles.EXPECT().GetRolesByCodes(gomock.Any(), tenantA, codes).
				Return([]*biz.Role{auditorRole, opsRole}, nil),
			e.repo.EXPECT().DeleteDepartment(gomock.Any(), tenantA, target.ID).Return(nil),
			e.expectOrgBump(),
		)
		require.NoError(t, e.uc.DeleteDepartment(ducPadm(t), target.ID, 0))
		require.Len(t, e.events.events, 3)
		perm := e.events.events[0].Payload.(biz.PermissionChanged)
		assert.Equal(t, biz.PermReasonRoleDataScopeChanged, perm.Reason)
		assert.Equal(t, codes, perm.RoleCodes)

		require.Len(t, e.auditor.entries, 3, "部门一条 + 每个受影响的角色一条")
		assert.Equal(t, "department", e.auditor.entries[0].Entity)
		assert.Equal(t, target, e.auditor.entries[0].Old)
		want := []struct {
			role          *biz.Role
			before, after []uuid.UUID
		}{
			{auditorRole, []uuid.UUID{kept, target.ID}, []uuid.UUID{kept}},
			{opsRole, []uuid.UUID{target.ID}, nil},
		}
		for i, w := range want {
			entry := e.auditor.entries[i+1]
			assert.Equal(t, "role", entry.Entity)
			assert.Equal(t, "updated", entry.Action)
			assert.Equal(t, "iam.iot/Role", entry.ResourceType)
			assert.Equal(t, "roles/"+w.role.ID.String(), entry.ResourceName)
			assert.Equal(t, tenantA, entry.TenantID)
			assert.Equal(t, &biz.RoleCustomDepartments{
				ID: w.role.ID, Code: w.role.Code, DepartmentIDs: w.before, Revision: w.role.Revision - 1,
			}, entry.Old)
			assert.Equal(t, &biz.RoleCustomDepartments{
				ID: w.role.ID, Code: w.role.Code, DepartmentIDs: w.after, Revision: w.role.Revision,
			}, entry.New)
		}
		assert.Equal(t, []uuid.UUID{kept}, auditorRole.CustomDepartmentIDs, "不修改仓储返回的角色")
	})
	t.Run("角色审计失败", func(t *testing.T) {
		t.Parallel()
		e := newDucEnv(t)
		empty := func() {
			e.expectLock()
			e.expectGet(target, biz.LockUpdate)
			e.repo.EXPECT().HasChildren(gomock.Any(), tenantA, target.ID).Return(false, nil)
			e.repo.EXPECT().HasMembers(gomock.Any(), tenantA, target.ID).Return(false, nil)
		}
		empty()
		e.repo.EXPECT().DeleteRoleDepartmentRefs(gomock.Any(), tenantA, target.ID).Return([]string{"ops"}, nil)
		e.vrepo.EXPECT().BumpPermVersion(gomock.Any(), tenantA).Return(&biz.TenantSetting{TenantID: tenantA}, nil)
		e.roles.EXPECT().GetRolesByCodes(gomock.Any(), tenantA, []string{"ops"}).
			Return([]*biz.Role{{ID: uuid.New(), Code: "ops", Revision: 2}}, nil)
		e.repo.EXPECT().DeleteDepartment(gomock.Any(), tenantA, target.ID).Return(nil)
		e.expectOrgBump()
		failing := &ducFailAfterAuditor{ok: 2}
		e.uc = biz.NewDepartmentUsecase(biz.DepartmentDeps{
			Tx: e.tx, Callers: biz.NewCallerResolver(e.tx, e.roles, e.repo), Departments: e.repo, Roles: e.roles,
			Users: e.users, VersionRepo: e.vrepo, Versions: biz.NewVersions(e.vrepo, nil, nil, e.events, nil),
			Events: e.events, Auditor: failing, Clock: ducClock{}, IDs: e.ids,
		})
		require.ErrorIs(t, e.uc.DeleteDepartment(ducCtx(t, principal.ScopeAll), target.ID, 0), errDucBoom)
		require.Len(t, failing.entries, 2)
		assert.Equal(t, "grant_epoch", failing.entries[0].Entity)
		assert.Equal(t, "department", failing.entries[1].Entity)
	})
	t.Run("部门审计失败", func(t *testing.T) {
		t.Parallel()
		e := newDucEnv(t)
		e.expectLock()
		e.expectGet(target, biz.LockUpdate)
		e.repo.EXPECT().HasChildren(gomock.Any(), tenantA, target.ID).Return(false, nil)
		e.repo.EXPECT().HasMembers(gomock.Any(), tenantA, target.ID).Return(false, nil)
		e.repo.EXPECT().DeleteRoleDepartmentRefs(gomock.Any(), tenantA, target.ID).Return(nil, nil)
		e.repo.EXPECT().DeleteDepartment(gomock.Any(), tenantA, target.ID).Return(nil)
		e.expectOrgBump()
		e.auditor.err = errDucBoom
		require.ErrorIs(t, e.uc.DeleteDepartment(ducCtx(t, principal.ScopeAll), target.ID, 0), errDucBoom)
	})

	base := func(e *ducEnv) { e.expectLock(); e.expectGet(target, biz.LockUpdate) }
	empty := func(e *ducEnv) {
		base(e)
		e.repo.EXPECT().HasChildren(gomock.Any(), tenantA, target.ID).Return(false, nil)
		e.repo.EXPECT().HasMembers(gomock.Any(), tenantA, target.ID).Return(false, nil)
	}
	tests := []struct {
		name     string
		ds       principal.DataScope
		orgs     []uuid.UUID
		rev      int64
		setup    func(e *ducEnv)
		reason   string
		err      error
		contains string
	}{
		{
			name: "锁租户失败", setup: func(e *ducEnv) {
				e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), tenantA).Return(nil, errDucBoom)
			}, err: errDucBoom,
		},
		{name: "不可见", ds: principal.ScopeOrg, orgs: []uuid.UUID{tr.A.ID}, setup: base, reason: "DEPARTMENT_NOT_FOUND"},
		{name: "etag 不匹配", rev: 6, setup: base, reason: errorx.ReasonConflict},
		{
			name: "有下级", setup: func(e *ducEnv) {
				base(e)
				e.repo.EXPECT().HasChildren(gomock.Any(), tenantA, target.ID).Return(true, nil)
			}, reason: "DEPARTMENT_NOT_EMPTY",
		},
		{
			name: "有成员", setup: func(e *ducEnv) {
				base(e)
				e.repo.EXPECT().HasChildren(gomock.Any(), tenantA, target.ID).Return(false, nil)
				e.repo.EXPECT().HasMembers(gomock.Any(), tenantA, target.ID).Return(true, nil)
			}, reason: "DEPARTMENT_NOT_EMPTY",
		},
		{
			name: "判定下级失败", setup: func(e *ducEnv) {
				base(e)
				e.repo.EXPECT().HasChildren(gomock.Any(), tenantA, target.ID).Return(false, errDucBoom)
			}, err: errDucBoom,
		},
		{
			name: "判定成员失败", setup: func(e *ducEnv) {
				base(e)
				e.repo.EXPECT().HasChildren(gomock.Any(), tenantA, target.ID).Return(false, nil)
				e.repo.EXPECT().HasMembers(gomock.Any(), tenantA, target.ID).Return(false, errDucBoom)
			}, err: errDucBoom,
		},
		{
			name: "移除角色引用失败", setup: func(e *ducEnv) {
				empty(e)
				e.repo.EXPECT().DeleteRoleDepartmentRefs(gomock.Any(), tenantA, target.ID).Return(nil, errDucBoom)
			}, err: errDucBoom,
		},
		{
			name: "递增权限版本失败", setup: func(e *ducEnv) {
				empty(e)
				e.repo.EXPECT().DeleteRoleDepartmentRefs(gomock.Any(), tenantA, target.ID).Return([]string{"ops"}, nil)
				e.vrepo.EXPECT().BumpPermVersion(gomock.Any(), tenantA).Return(nil, errDucBoom)
			}, err: errDucBoom,
		},
		{
			name: "读取受影响角色失败", setup: func(e *ducEnv) {
				empty(e)
				e.repo.EXPECT().DeleteRoleDepartmentRefs(gomock.Any(), tenantA, target.ID).Return([]string{"ops"}, nil)
				e.vrepo.EXPECT().BumpPermVersion(gomock.Any(), tenantA).Return(&biz.TenantSetting{TenantID: tenantA}, nil)
				e.roles.EXPECT().GetRolesByCodes(gomock.Any(), tenantA, []string{"ops"}).Return(nil, errDucBoom)
			}, err: errDucBoom,
		},
		{
			name: "受影响角色数量不符", setup: func(e *ducEnv) {
				empty(e)
				e.repo.EXPECT().DeleteRoleDepartmentRefs(gomock.Any(), tenantA, target.ID).Return([]string{"ops"}, nil)
				e.vrepo.EXPECT().BumpPermVersion(gomock.Any(), tenantA).Return(&biz.TenantSetting{TenantID: tenantA}, nil)
				e.roles.EXPECT().GetRolesByCodes(gomock.Any(), tenantA, []string{"ops"}).Return(nil, nil)
			}, contains: "期望 1 个，读到 0 个",
		},
		{
			name: "删除失败", setup: func(e *ducEnv) {
				empty(e)
				e.repo.EXPECT().DeleteRoleDepartmentRefs(gomock.Any(), tenantA, target.ID).Return(nil, nil)
				e.repo.EXPECT().DeleteDepartment(gomock.Any(), tenantA, target.ID).Return(errDucBoom)
			}, err: errDucBoom,
		},
		{
			name: "递增部门树版本失败", setup: func(e *ducEnv) {
				empty(e)
				e.repo.EXPECT().DeleteRoleDepartmentRefs(gomock.Any(), tenantA, target.ID).Return(nil, nil)
				e.repo.EXPECT().DeleteDepartment(gomock.Any(), tenantA, target.ID).Return(nil)
				e.vrepo.EXPECT().BumpOrgTreeVersion(gomock.Any(), tenantA).Return(nil, errDucBoom)
			}, err: errDucBoom,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newDucEnv(t)
			tt.setup(e)
			ds := tt.ds
			if ds == principal.ScopeUnspecified {
				ds = principal.ScopeAll
			}
			err := e.uc.DeleteDepartment(ducCtx(t, ds, tt.orgs...), target.ID, tt.rev)
			switch {
			case tt.err != nil:
				require.ErrorIs(t, err, tt.err)
			case tt.contains != "":
				require.ErrorContains(t, err, tt.contains)
			default:
				ducAssertReason(t, err, tt.reason)
			}
			assert.Empty(t, e.auditor.entries)
		})
	}

	t.Run("发布删除事件失败", func(t *testing.T) {
		t.Parallel()
		e := newDucEnv(t)
		empty(e)
		e.repo.EXPECT().DeleteRoleDepartmentRefs(gomock.Any(), tenantA, target.ID).Return(nil, nil)
		e.repo.EXPECT().DeleteDepartment(gomock.Any(), tenantA, target.ID).Return(nil)
		e.expectOrgBump()
		// permission.changed 先成功写出，department.deleted 写出时失败。
		failing := &failAfterEvents{inner: e.events, ok: 1}
		e.uc = biz.NewDepartmentUsecase(biz.DepartmentDeps{
			Tx: e.tx, Callers: biz.NewCallerResolver(e.tx, nil, e.repo), Departments: e.repo, Users: e.users,
			VersionRepo: e.vrepo, Versions: biz.NewVersions(e.vrepo, nil, nil, failing, nil), Events: failing,
			Auditor: e.auditor, Clock: ducClock{}, IDs: e.ids,
		})
		err := e.uc.DeleteDepartment(ducCtx(t, principal.ScopeAll), target.ID, 0)
		require.ErrorIs(t, err, errDucBoom)
		assert.Empty(t, e.auditor.entries)
	})
	err := newDucEnv(t).uc.DeleteDepartment(t.Context(), target.ID, 0)
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
}

// ducFailAfterAuditor 在成功记录 ok 条审计之后返回 errDucBoom。
type ducFailAfterAuditor struct {
	entries []biz.AuditEntry
	ok      int
}

func (f *ducFailAfterAuditor) Record(_ context.Context, entries ...biz.AuditEntry) error {
	if len(f.entries) >= f.ok {
		return errDucBoom
	}
	f.entries = append(f.entries, entries...)
	return nil
}

// failAfterEvents 在成功写出 ok 条事件之后返回 errDucBoom。
type failAfterEvents struct {
	inner *recordingEvents
	ok    int
}

func (f *failAfterEvents) Publish(ctx context.Context, events ...biz.Event) error {
	if len(f.inner.events) >= f.ok {
		return errDucBoom
	}
	return f.inner.Publish(ctx, events...)
}

func TestDepartmentExpand(t *testing.T) {
	t.Parallel()
	e := newDucEnv(t)
	tr := e.tree
	ids := []uuid.UUID{tr.A.ID}
	gomock.InOrder(
		e.vrepo.EXPECT().GetTenantSetting(gomock.Any(), tenantA).Return(&biz.TenantSetting{OrgTreeVersion: 9}, nil),
		e.repo.EXPECT().ExpandSubtrees(gomock.Any(), tenantA, ids, biz.MaxExpandDepartments).
			Return([]uuid.UUID{tr.A.ID, tr.A1.ID}, nil),
	)
	got, version, err := e.uc.ExpandDepartments(t.Context(), tenantA, ids)
	require.NoError(t, err)
	assert.Equal(t, []uuid.UUID{tr.A.ID, tr.A1.ID}, got)
	assert.Equal(t, int64(9), version)
	assert.Equal(t, 1, e.tx.snapshots, "版本与展开结果在同一只读快照中读取")

	for _, n := range []int{0, biz.MaxExpandInputs + 1} {
		_, _, err := e.uc.ExpandDepartments(t.Context(), tenantA, make([]uuid.UUID, n))
		ducAssertReason(t, err, errorx.ReasonInvalidArgument)
	}
	e.vrepo.EXPECT().GetTenantSetting(gomock.Any(), tenantA).Return(nil, biz.ErrTenantNotFound)
	_, _, err = e.uc.ExpandDepartments(t.Context(), tenantA, ids)
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
	e.vrepo.EXPECT().GetTenantSetting(gomock.Any(), tenantA).Return(&biz.TenantSetting{}, nil)
	e.repo.EXPECT().ExpandSubtrees(gomock.Any(), tenantA, ids, biz.MaxExpandDepartments).
		Return(nil, biz.ErrDepartmentTreeInvalid)
	_, _, err = e.uc.ExpandDepartments(t.Context(), tenantA, ids)
	require.ErrorIs(t, err, biz.ErrDepartmentTreeInvalid)
}
