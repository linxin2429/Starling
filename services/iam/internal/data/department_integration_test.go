//go:build integration

package data_test

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// deptEnv 是部门仓储的测试环境：一个租户 + 仓储。
type deptEnv struct {
	*env
	repo   *data.DepartmentRepo
	tenant uuid.UUID
}

func newDeptEnv(t *testing.T) *deptEnv {
	t.Helper()
	e := newEnv(t)
	return &deptEnv{env: e, repo: data.NewDepartmentRepo(e.data), tenant: e.d.CreateTenant(t, testutil.TenantSpec{})}
}

// inTx 在本租户的事务内执行 fn。
func (de *deptEnv) inTx(t *testing.T, fn func(ctx context.Context) error) error {
	t.Helper()
	return de.tx.InTx(t.Context(), de.tenant, fn)
}

// newDept 构造 parent 之下（parent 为 nil 表示根部门）的部门，尚未写入。
func (de *deptEnv) newDept(parent *biz.Department, name string) *biz.Department {
	id := idgen.New()
	d := &biz.Department{
		ID: id, TenantID: de.tenant, Kind: biz.DepartmentKindDepartment, DisplayName: name,
		Path: biz.ChildDepartmentPath("", id), Depth: 1, Revision: 1, CreatedAt: testNow, UpdatedAt: testNow,
		CreatedBy: "user:creator", UpdatedBy: "user:creator",
	}
	if parent != nil {
		d.ParentID, d.Path, d.Depth = parent.ID, biz.ChildDepartmentPath(parent.Path, id), parent.Depth+1
	}
	return d
}

// insert 在一个事务内写入部门。
func (de *deptEnv) insert(t *testing.T, ds ...*biz.Department) {
	t.Helper()
	require.NoError(t, de.inTx(t, func(ctx context.Context) error {
		for _, d := range ds {
			if err := de.repo.InsertDepartment(ctx, d); err != nil {
				return err
			}
		}
		return nil
	}))
}

// get 不加锁读取部门。
func (de *deptEnv) get(t *testing.T, id uuid.UUID) *biz.Department {
	t.Helper()
	var d *biz.Department
	require.NoError(t, de.inTx(t, func(ctx context.Context) error {
		var err error
		d, err = de.repo.GetDepartment(ctx, de.tenant, id, biz.LockNone)
		return err
	}))
	return d
}

func deptIDs(ds []*biz.Department) []uuid.UUID {
	out := make([]uuid.UUID, len(ds))
	for i, d := range ds {
		out[i] = d.ID
	}
	return out
}

// sortedIDs 返回按 ID 升序的副本。
func sortedIDs(ids ...uuid.UUID) []uuid.UUID {
	out := slices.Clone(ids)
	slices.SortFunc(out, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	return out
}

func TestDepartmentCRUD(t *testing.T) {
	de := newDeptEnv(t)
	a := de.newDept(nil, "研发")
	b := de.newDept(a, "平台组")
	c := de.newDept(nil, "销售")
	de.insert(t, a, b, c)

	got := de.get(t, b.ID)
	assert.Equal(t, b.ID, got.ID)
	assert.Equal(t, a.ID, got.ParentID)
	assert.Equal(t, uuid.Nil, got.LeaderUserID)
	assert.Equal(t, b.Path, got.Path)
	assert.Equal(t, 2, got.Depth)
	assert.Equal(t, int64(1), got.Revision)
	assert.True(t, testNow.Equal(got.CreatedAt))
	assert.Equal(t, "user:creator", got.CreatedBy)
	assert.True(t, de.get(t, a.ID).IsRoot())

	err := de.inTx(t, func(ctx context.Context) error {
		for _, mode := range []biz.LockMode{biz.LockNone, biz.LockKeyShare, biz.LockShare, biz.LockUpdate} {
			ds, err := de.repo.GetDepartments(ctx, de.tenant, []uuid.UUID{c.ID, idgen.New(), a.ID}, mode)
			if err != nil {
				return err
			}
			assert.Equal(t, sortedIDs(a.ID, c.ID), deptIDs(ds), "按 ID 升序，省略不存在的 ID")
			if _, err := de.repo.GetDepartment(ctx, de.tenant, a.ID, mode); err != nil {
				return err
			}
		}
		ds, err := de.repo.GetDepartments(ctx, de.tenant, nil, biz.LockUpdate)
		assert.Empty(t, ds)
		return err
	})
	require.NoError(t, err)

	tests := []struct {
		name string
		op   func(ctx context.Context) error
		want error
	}{
		{"不存在", func(ctx context.Context) error {
			_, err := de.repo.GetDepartment(ctx, de.tenant, idgen.New(), biz.LockUpdate)
			return err
		}, biz.ErrDepartmentNotFound},
		{
			"同级重名", func(ctx context.Context) error { return de.repo.InsertDepartment(ctx, de.newDept(a, "平台组")) },
			biz.ErrDepartmentNameDuplicated,
		},
		{"根部门重名（NULLS NOT DISTINCT）", func(ctx context.Context) error {
			return de.repo.InsertDepartment(ctx, de.newDept(nil, "销售"))
		}, biz.ErrDepartmentNameDuplicated},
		{"更新为同级重名", func(ctx context.Context) error {
			name := "销售"
			_, err := de.repo.UpdateDepartment(ctx, de.tenant, a.ID, biz.DepartmentPatch{DisplayName: &name})
			return err
		}, biz.ErrDepartmentNameDuplicated},
		{"更新不存在", func(ctx context.Context) error {
			_, err := de.repo.UpdateDepartment(ctx, de.tenant, idgen.New(), biz.DepartmentPatch{})
			return err
		}, biz.ErrDepartmentNotFound},
		{
			"删除不存在", func(ctx context.Context) error { return de.repo.DeleteDepartment(ctx, de.tenant, idgen.New()) },
			biz.ErrDepartmentNotFound,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.ErrorIs(t, de.inTx(t, tt.op), tt.want)
		})
	}
	de.insert(t, de.newDept(c, "平台组")) // 不同上级下可以同名

	err = de.inTx(t, func(ctx context.Context) error {
		_, err := de.repo.GetDepartment(ctx, de.tenant, a.ID, biz.LockMode(99))
		return err
	})
	require.ErrorContains(t, err, "未知的行锁模式")
	_, err = de.repo.GetDepartment(t.Context(), de.tenant, a.ID, biz.LockNone)
	require.ErrorContains(t, err, "事务内", "事务外调用直接报错")

	leader := idgen.New()
	name, order := "研发中心", int32(7)
	var updated *biz.Department
	require.NoError(t, de.inTx(t, func(ctx context.Context) error {
		var err error
		updated, err = de.repo.UpdateDepartment(ctx, de.tenant, a.ID,
			biz.DepartmentPatch{DisplayName: &name, SortOrder: &order, LeaderUserID: &leader})
		return err
	}))
	assert.Equal(t, name, updated.DisplayName)
	assert.Equal(t, order, updated.SortOrder)
	assert.Equal(t, leader, updated.LeaderUserID)
	assert.Equal(t, int64(2), updated.Revision)
	assert.Equal(t, "system:iam", updated.UpdatedBy)
	assert.Equal(t, "user:creator", updated.CreatedBy, "RETURNING 回填全部列")
	assert.Equal(t, a.Path, updated.Path)
	none := uuid.Nil
	require.NoError(t, de.inTx(t, func(ctx context.Context) error {
		var err error
		updated, err = de.repo.UpdateDepartment(ctx, de.tenant, a.ID, biz.DepartmentPatch{LeaderUserID: &none})
		return err
	}))
	assert.Equal(t, uuid.Nil, updated.LeaderUserID, "uuid.Nil 清空负责人")
	assert.Equal(t, int64(3), updated.Revision)
	assert.Equal(t, name, de.get(t, a.ID).DisplayName)

	require.NoError(t, de.inTx(t, func(ctx context.Context) error {
		n, err := de.repo.CountTenantDepartments(ctx, de.tenant)
		assert.Equal(t, 4, n)
		if err != nil {
			return err
		}
		has, err := de.repo.HasChildren(ctx, de.tenant, a.ID)
		assert.True(t, has)
		if err != nil {
			return err
		}
		has, err = de.repo.HasChildren(ctx, de.tenant, b.ID)
		assert.False(t, has)
		if err != nil {
			return err
		}
		return de.repo.DeleteDepartment(ctx, de.tenant, b.ID)
	}))
	err = de.inTx(t, func(ctx context.Context) error {
		_, err := de.repo.GetDepartment(ctx, de.tenant, b.ID, biz.LockNone)
		return err
	})
	require.ErrorIs(t, err, biz.ErrDepartmentNotFound)
}

func TestDepartmentMoveAndSubtreeMaxDepth(t *testing.T) {
	de := newDeptEnv(t)
	a := de.newDept(nil, "A")
	b := de.newDept(a, "B")
	c := de.newDept(b, "C")
	d := de.newDept(c, "D")
	d2 := de.newDept(c, "D2")
	e := de.newDept(nil, "E")
	dup := de.newDept(e, "C")
	de.insert(t, a, b, c, d, d2, e, dup)

	maxDepth := func(path string) int {
		var n int
		require.NoError(t, de.inTx(t, func(ctx context.Context) error {
			var err error
			n, err = de.repo.SubtreeMaxDepth(ctx, de.tenant, path)
			return err
		}))
		return n
	}
	assert.Equal(t, 4, maxDepth(a.Path))
	assert.Equal(t, 4, maxDepth(c.Path))
	assert.Equal(t, 2, maxDepth(e.Path))
	assert.Equal(t, d.Depth, maxDepth(d.Path), "叶子部门的子树只含自身")
	assert.Zero(t, maxDepth(biz.ChildDepartmentPath("", idgen.New())))

	move := func(id, parent uuid.UUID, oldPath, newPath string, delta int) (*biz.Department, error) {
		var out *biz.Department
		err := de.inTx(t, func(ctx context.Context) error {
			var err error
			out, err = de.repo.MoveDepartment(ctx, de.tenant, id, parent, oldPath, newPath, delta)
			return err
		})
		return out, err
	}

	// 新上级下已有同名部门。
	_, err := move(c.ID, e.ID, c.Path, biz.ChildDepartmentPath(e.Path, c.ID), e.Depth+1-c.Depth)
	require.ErrorIs(t, err, biz.ErrDepartmentNameDuplicated)
	_, err = move(idgen.New(), e.ID, "/"+idgen.Compact(idgen.New())+"/", "/"+idgen.Compact(idgen.New())+"/", 0)
	require.ErrorIs(t, err, biz.ErrDepartmentNotFound)

	// 把 B（含 C、D、D2）移到 E 下的 dup 之下：层级 +1。
	newB := biz.ChildDepartmentPath(dup.Path, b.ID)
	moved, err := move(b.ID, dup.ID, b.Path, newB, dup.Depth+1-b.Depth)
	require.NoError(t, err)
	assert.Equal(t, dup.ID, moved.ParentID)
	assert.Equal(t, newB, moved.Path)
	assert.Equal(t, 3, moved.Depth)
	assert.Equal(t, int64(2), moved.Revision)
	assert.Equal(t, "system:iam", moved.UpdatedBy)

	for _, x := range []*biz.Department{c, d, d2} {
		got := de.get(t, x.ID)
		assert.Equal(t, newB+strings.TrimPrefix(x.Path, b.Path), got.Path, "子孙 path 前缀被改写")
		assert.Equal(t, x.Depth+1, got.Depth)
		assert.Equal(t, x.ParentID, got.ParentID, "子孙的 parent_id 不变")
		assert.Equal(t, int64(1), got.Revision, "子孙的 revision 不变")
		ids, err := got.PathIDs()
		require.NoError(t, err)
		assert.Equal(t, []uuid.UUID{e.ID, dup.ID, b.ID}, ids[:3])
	}
	assert.Equal(t, 1, maxDepth(a.Path))
	assert.Equal(t, 5, maxDepth(e.Path))

	// 把 C 移为根部门：层级 -3。
	cur := de.get(t, c.ID)
	newC := biz.ChildDepartmentPath("", c.ID)
	moved, err = move(c.ID, uuid.Nil, cur.Path, newC, 1-cur.Depth)
	require.NoError(t, err)
	assert.True(t, moved.IsRoot())
	assert.Equal(t, 1, moved.Depth)
	got := de.get(t, d.ID)
	assert.Equal(t, newC+idgen.Compact(d.ID)+"/", got.Path)
	assert.Equal(t, 2, got.Depth)
	assert.Equal(t, 2, maxDepth(newC))
}

func TestDepartmentExpandSubtrees(t *testing.T) {
	de := newDeptEnv(t)
	a := de.newDept(nil, "A")
	b := de.newDept(a, "B")
	c := de.newDept(b, "C")
	d := de.newDept(a, "D")
	x := de.newDept(nil, "X")
	y := de.newDept(x, "Y")
	de.insert(t, a, b, c, d, x, y)

	tests := []struct {
		name  string
		ids   []uuid.UUID
		limit int
		want  []uuid.UUID
		err   error
	}{
		{"空", nil, 10, nil, nil},
		{"多根重叠去重", []uuid.UUID{b.ID, a.ID, c.ID}, 10, sortedIDs(a.ID, b.ID, c.ID, d.ID), nil},
		{"多棵子树并集", []uuid.UUID{b.ID, y.ID}, 10, sortedIDs(b.ID, c.ID, y.ID), nil},
		{"不存在的 ID 被忽略", []uuid.UUID{idgen.New(), x.ID}, 10, sortedIDs(x.ID, y.ID), nil},
		{"全部不存在", []uuid.UUID{idgen.New()}, 10, nil, nil},
		{"恰好达到上限", []uuid.UUID{a.ID}, 4, sortedIDs(a.ID, b.ID, c.ID, d.ID), nil},
		{"超过上限", []uuid.UUID{a.ID}, 3, nil, biz.ErrDepartmentTreeInvalid},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []uuid.UUID
			err := de.inTx(t, func(ctx context.Context) error {
				var err error
				got, err = de.repo.ExpandSubtrees(ctx, de.tenant, tt.ids, tt.limit)
				return err
			})
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
				return
			}
			require.NoError(t, err)
			if len(tt.want) == 0 {
				assert.Empty(t, got)
				return
			}
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestDepartmentListScope(t *testing.T) {
	de := newDeptEnv(t)
	a := de.newDept(nil, "A")
	b := de.newDept(a, "B")
	c := de.newDept(b, "C")
	d := de.newDept(nil, "D")
	e := de.newDept(a, "E")
	e.CreatedBy, e.SortOrder = "user:self", -1
	de.insert(t, a, b, c, d, e)

	all := biz.OrgScope{All: true}
	tests := []struct {
		name   string
		q      listing.Query
		scope  biz.OrgScope
		want   []uuid.UUID
		errMsg string
	}{
		{
			"All 默认排序（depth, sort_order, display_name）",
			listing.Query{},
			all,
			[]uuid.UUID{a.ID, d.ID, e.ID, b.ID, c.ID},
			"",
		},
		{"本部门及下级", listing.Query{}, biz.OrgScope{SubtreeRoots: []uuid.UUID{b.ID}}, []uuid.UUID{b.ID, c.ID}, ""},
		{"精确部门", listing.Query{}, biz.OrgScope{Departments: []uuid.UUID{d.ID, c.ID}}, []uuid.UUID{d.ID, c.ID}, ""},
		{"仅本人", listing.Query{}, biz.OrgScope{CreatedBy: "user:self"}, []uuid.UUID{e.ID}, ""},
		{"组合为 OR", listing.Query{}, biz.OrgScope{
			SubtreeRoots: []uuid.UUID{b.ID, idgen.New()}, Departments: []uuid.UUID{d.ID}, CreatedBy: "user:self",
		}, []uuid.UUID{d.ID, e.ID, b.ID, c.ID}, ""},
		{"不可见", listing.Query{}, biz.OrgScope{}, nil, ""},
		{"子树根不存在", listing.Query{}, biz.OrgScope{SubtreeRoots: []uuid.UUID{idgen.New()}}, nil, ""},
		{
			"根部门过滤与范围为 AND",
			listing.Query{Filter: []listing.FilterCondition{{Field: "parent", Op: listing.OpEq}}},
			biz.OrgScope{Departments: []uuid.UUID{d.ID}, CreatedBy: "user:self"},
			[]uuid.UUID{d.ID},
			"",
		},
		{"单个范围条件与过滤为 AND", listing.Query{Filter: []listing.FilterCondition{
			{Field: "parent", Op: listing.OpEq, Value: a.ID.String()},
		}}, biz.OrgScope{SubtreeRoots: []uuid.UUID{a.ID}}, []uuid.UUID{e.ID, b.ID}, ""},
		{
			"非根部门",
			listing.Query{Filter: []listing.FilterCondition{{Field: "parent", Op: listing.OpNe}}},
			all,
			[]uuid.UUID{e.ID, b.ID, c.ID},
			"",
		},
		{
			"上级不等于某部门时包含根部门",
			listing.Query{Filter: []listing.FilterCondition{{Field: "parent", Op: listing.OpNe, Value: a.ID.String()}}},
			all,
			[]uuid.UUID{a.ID, d.ID, c.ID},
			"",
		},
		{"名称前缀与类型", listing.Query{Filter: []listing.FilterCondition{
			{Field: "display_name", Op: listing.OpEq, Value: "C", Prefix: true},
			{Field: "kind", Op: listing.OpEq, Value: "department"},
		}}, all, []uuid.UUID{c.ID}, ""},
		{"排序与分页", listing.Query{
			OrderBy: []listing.OrderField{{Field: "display_name", Desc: true}}, Page: listing.Page{Offset: 1, Limit: 2},
		}, all, []uuid.UUID{d.ID, c.ID}, ""},
		{
			"不支持的过滤字段",
			listing.Query{Filter: []listing.FilterCondition{{Field: "path", Op: listing.OpEq, Value: "/"}}},
			all, nil, "不支持按字段 path 过滤",
		},
		{
			"parent 空值不支持比较",
			listing.Query{Filter: []listing.FilterCondition{{Field: "parent", Op: listing.OpLt}}},
			all, nil, "只支持",
		},
		{"parent 空值不支持通配", listing.Query{
			Filter: []listing.FilterCondition{{Field: "parent", Op: listing.OpEq, Prefix: true}},
		}, all, nil, "不支持通配"},
		{
			"parent 部门 ID 不支持比较",
			listing.Query{Filter: []listing.FilterCondition{{Field: "parent", Op: listing.OpGe, Value: a.ID.String()}}},
			all, nil, "只支持",
		},
		{
			"parent 取值非法",
			listing.Query{Filter: []listing.FilterCondition{{Field: "parent", Op: listing.OpEq, Value: "x"}}},
			all, nil, "取值非法",
		},
		{"不支持的排序字段", listing.Query{OrderBy: []listing.OrderField{{Field: "path"}}}, all, nil, "不支持按字段 path 排序"},
		{"不支持按 parent 排序", listing.Query{OrderBy: []listing.OrderField{{Field: "parent"}}}, all, nil, "不支持按字段 parent 排序"},
		// 非法参数不因调用方看不到任何部门而被忽略。
		{
			"不可见时仍校验过滤",
			listing.Query{Filter: []listing.FilterCondition{{Field: "path", Op: listing.OpEq, Value: "/"}}},
			biz.OrgScope{},
			nil, "不支持按字段 path 过滤",
		},
		{
			"不可见时仍校验 parent",
			listing.Query{Filter: []listing.FilterCondition{{Field: "parent", Op: listing.OpLt}}},
			biz.OrgScope{},
			nil, "只支持",
		},
		{
			"不可见时仍校验排序",
			listing.Query{OrderBy: []listing.OrderField{{Field: "path"}}},
			biz.OrgScope{},
			nil, "不支持按字段 path 排序",
		},
		{
			"子树根不存在时仍校验排序",
			listing.Query{OrderBy: []listing.OrderField{{Field: "path"}}},
			biz.OrgScope{SubtreeRoots: []uuid.UUID{idgen.New()}},
			nil, "不支持按字段 path 排序",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				got []*biz.Department
				n   int64
			)
			err := de.inTx(t, func(ctx context.Context) error {
				var err error
				if got, err = de.repo.ListDepartments(ctx, de.tenant, tt.q, tt.scope); err != nil {
					return err
				}
				n, err = de.repo.CountDepartments(ctx, de.tenant, tt.q.Filter, tt.scope)
				return err
			})
			if tt.errMsg != "" {
				var xe *errorx.Error
				require.ErrorAs(t, err, &xe)
				assert.Equal(t, errorx.CodeInvalidArgument, xe.Code())
				assert.Contains(t, fmt.Sprint(xe.Metadata()), tt.errMsg)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, len(tt.want), len(got))
			if len(tt.want) > 0 {
				assert.Equal(t, tt.want, deptIDs(got))
			}
			if tt.q.Page == (listing.Page{}) {
				assert.Equal(t, int64(len(tt.want)), n, "Count 与 List 条件一致")
			} else {
				assert.Equal(t, int64(5), n, "Count 不含分页")
			}
		})
	}
}

func TestDepartmentMembersAndLeader(t *testing.T) {
	de := newDeptEnv(t)
	a := de.newDept(nil, "A")
	b := de.newDept(nil, "B")
	c := de.newDept(nil, "C")
	leader, other := idgen.New(), idgen.New()
	a.LeaderUserID, b.LeaderUserID, c.LeaderUserID = leader, leader, other
	de.insert(t, a, b, c)

	member := idgen.New()
	require.NoError(t, de.inTx(t, func(ctx context.Context) error {
		if err := insertRow(ctx, de.d, "iam_user", member, de.tenant); err != nil {
			return err
		}
		return de.d.App.Conn(ctx).Exec("UPDATE iam_user SET department_id = ? WHERE id = ?", a.ID, member).Error
	}))
	hasMembers := func(id uuid.UUID) bool {
		var has bool
		require.NoError(t, de.inTx(t, func(ctx context.Context) error {
			var err error
			has, err = de.repo.HasMembers(ctx, de.tenant, id)
			return err
		}))
		return has
	}
	assert.True(t, hasMembers(a.ID))
	assert.False(t, hasMembers(b.ID))
	require.NoError(t, de.inTx(t, func(ctx context.Context) error {
		return de.d.App.Conn(ctx).Exec("UPDATE iam_user SET deleted_at = now() WHERE id = ?", member).Error
	}))
	assert.False(t, hasMembers(a.ID), "软删除的用户不算成员")

	clearLeader := func() []*biz.Department {
		var out []*biz.Department
		require.NoError(t, de.inTx(t, func(ctx context.Context) error {
			var err error
			out, err = de.repo.ClearLeader(ctx, de.tenant, leader)
			return err
		}))
		return out
	}
	cleared := clearLeader()
	require.Equal(t, sortedIDs(a.ID, b.ID), deptIDs(cleared), "按 ID 升序")
	for _, d := range cleared {
		assert.Equal(t, uuid.Nil, d.LeaderUserID)
		assert.Equal(t, int64(2), d.Revision)
		assert.Equal(t, "system:iam", d.UpdatedBy)
		assert.Equal(t, uuid.Nil, de.get(t, d.ID).LeaderUserID)
	}
	assert.Equal(t, other, de.get(t, c.ID).LeaderUserID, "其他负责人不受影响")
	assert.Equal(t, int64(1), de.get(t, c.ID).Revision)
	assert.Empty(t, clearLeader(), "再次清空没有部门")
}

func TestDeleteRoleDepartmentRefs(t *testing.T) {
	de := newDeptEnv(t)
	dept, other := de.newDept(nil, "A"), de.newDept(nil, "B")
	de.insert(t, dept, other)
	zeta, alpha, beta := idgen.New(), idgen.New(), idgen.New()
	require.NoError(t, de.inTx(t, func(ctx context.Context) error {
		conn := de.d.App.Conn(ctx)
		for id, code := range map[uuid.UUID]string{zeta: "zeta", alpha: "alpha", beta: "beta"} {
			err := conn.Exec(`INSERT INTO role (id, tenant_id, code, display_name, data_scope, created_by, updated_by)
VALUES (?, ?, ?, 'r', 'custom', 's', 's')`, id, de.tenant, code).Error
			if err != nil {
				return err
			}
		}
		for _, ref := range [][2]uuid.UUID{{zeta, dept.ID}, {alpha, dept.ID}, {alpha, other.ID}, {beta, other.ID}} {
			err := conn.Exec(`INSERT INTO role_department (id, tenant_id, role_id, department_id, created_by, updated_by)
VALUES (?, ?, ?, ?, 's', 's')`, idgen.New(), de.tenant, ref[0], ref[1]).Error
			if err != nil {
				return err
			}
		}
		return nil
	}))
	refs := func(id uuid.UUID) []string {
		var codes []string
		require.NoError(t, de.inTx(t, func(ctx context.Context) error {
			var err error
			codes, err = de.repo.DeleteRoleDepartmentRefs(ctx, de.tenant, id)
			return err
		}))
		return codes
	}
	count := func(id uuid.UUID) int64 {
		var n int64
		require.NoError(t, de.inTx(t, func(ctx context.Context) error {
			return de.d.App.Conn(ctx).Raw("SELECT count(*) FROM role_department WHERE department_id = ?", id).
				Scan(&n).Error
		}))
		return n
	}
	type roleRow struct {
		Code      string
		Revision  int64
		UpdatedAt time.Time
		UpdatedBy string
	}
	roles := func() map[string]roleRow {
		var rows []roleRow
		require.NoError(t, de.inTx(t, func(ctx context.Context) error {
			return de.d.App.Conn(ctx).Raw("SELECT code, revision, updated_at, updated_by FROM role").Scan(&rows).Error
		}))
		out := make(map[string]roleRow, len(rows))
		for _, r := range rows {
			out[r.Code] = r
		}
		return out
	}
	before := roles()
	assert.Equal(t, []string{"alpha", "zeta"}, refs(dept.ID), "编码升序")
	assert.Zero(t, count(dept.ID))
	assert.Equal(t, int64(2), count(other.ID), "其他部门的引用保留")
	after := roles()
	for _, code := range []string{"alpha", "zeta"} {
		assert.Equal(t, before[code].Revision+1, after[code].Revision, "%s 的 etag 随自定义部门变化", code)
		assert.Equal(t, "system:iam", after[code].UpdatedBy, code)
		assert.True(t, testNow.Equal(after[code].UpdatedAt), code)
	}
	assert.Equal(t, before["beta"], after["beta"], "未引用该部门的角色不变")
	assert.Empty(t, refs(dept.ID), "已清理")
	assert.Equal(t, after, roles(), "没有引用时不改动角色")
}

func TestDepartmentRLS(t *testing.T) {
	de := newDeptEnv(t)
	other := de.d.CreateTenant(t, testutil.TenantSpec{})
	a := de.newDept(nil, "A")
	de.insert(t, a)

	// 在另一个租户的事务内，即使传入 a 所属租户 ID 也看不到（RLS 兜底）。
	for _, tenant := range []uuid.UUID{other, de.tenant} {
		err := de.tx.InTx(t.Context(), other, func(ctx context.Context) error {
			_, err := de.repo.GetDepartment(ctx, tenant, a.ID, biz.LockUpdate)
			require.ErrorIs(t, err, biz.ErrDepartmentNotFound)
			ds, err := de.repo.ListDepartments(ctx, tenant, listing.Query{}, biz.OrgScope{All: true})
			require.NoError(t, err)
			assert.Empty(t, ds)
			n, err := de.repo.CountTenantDepartments(ctx, tenant)
			require.NoError(t, err)
			assert.Zero(t, n)
			ids, err := de.repo.ExpandSubtrees(ctx, tenant, []uuid.UUID{a.ID}, 10)
			require.NoError(t, err)
			assert.Empty(t, ids)
			depth, err := de.repo.SubtreeMaxDepth(ctx, tenant, a.Path)
			require.NoError(t, err)
			assert.Zero(t, depth)
			name := "x"
			_, err = de.repo.UpdateDepartment(ctx, tenant, a.ID, biz.DepartmentPatch{DisplayName: &name})
			require.ErrorIs(t, err, biz.ErrDepartmentNotFound)
			require.ErrorIs(t, de.repo.DeleteDepartment(ctx, tenant, a.ID), biz.ErrDepartmentNotFound)
			var raw int64
			require.NoError(t, de.d.App.Conn(ctx).Raw("SELECT count(*) FROM department").Scan(&raw).Error)
			assert.Zero(t, raw, "省略租户条件仍隔离")
			return nil
		})
		require.NoError(t, err)
	}
	assert.Equal(t, "A", de.get(t, a.ID).DisplayName)
}

// TestDepartmentLocks 验证行锁模式之间的互斥：持锁事务在通道上等待释放，另一个事务以 lock_timeout
// 判定是否被阻塞（被阻塞时报 55P03，不用 sleep）；持锁事务提交后同一请求立即成功。
func TestDepartmentLocks(t *testing.T) {
	de := newDeptEnv(t)
	a, b := de.newDept(nil, "A"), de.newDept(nil, "B")
	de.insert(t, a, b)

	// hold 在后台事务中执行 acquire 取得行锁，返回释放函数（提交事务并返回其错误）。t 为当前子测试。
	hold := func(t *testing.T, acquire func(ctx context.Context) error) func() error {
		t.Helper()
		locked, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		go func() {
			done <- de.tx.InTx(t.Context(), de.tenant, func(ctx context.Context) error {
				if err := acquire(ctx); err != nil {
					return err
				}
				close(locked)
				<-release
				return nil
			})
		}()
		select {
		case <-locked:
		case err := <-done:
			t.Fatalf("持锁事务提前结束: %v", err)
		}
		return func() error {
			close(release)
			return <-done
		}
	}
	// try 在新事务中设置 lock_timeout 后执行 op。
	try := func(t *testing.T, op func(ctx context.Context) error) error {
		t.Helper()
		return de.inTx(t, func(ctx context.Context) error {
			if err := de.d.App.Conn(ctx).Exec("SET LOCAL lock_timeout = '200ms'").Error; err != nil {
				return err
			}
			return op(ctx)
		})
	}
	lockOn := func(id uuid.UUID, mode biz.LockMode) func(ctx context.Context) error {
		return func(ctx context.Context) error {
			_, err := de.repo.GetDepartment(ctx, de.tenant, id, mode)
			return err
		}
	}
	lock := func(mode biz.LockMode) func(ctx context.Context) error { return lockOn(a.ID, mode) }
	// lockBoth 以 GetDepartments 批量锁住 a、b。
	lockBoth := func(mode biz.LockMode) func(ctx context.Context) error {
		return func(ctx context.Context) error {
			ds, err := de.repo.GetDepartments(ctx, de.tenant, []uuid.UUID{b.ID, a.ID}, mode)
			if err == nil && len(ds) != 2 {
				err = fmt.Errorf("批量读取得到 %d 个部门", len(ds))
			}
			return err
		}
	}
	deleteDept := func(id uuid.UUID) func(ctx context.Context) error {
		return func(ctx context.Context) error { return de.repo.DeleteDepartment(ctx, de.tenant, id) }
	}
	rename := func(name string) func(ctx context.Context) error {
		return func(ctx context.Context) error {
			_, err := de.repo.UpdateDepartment(ctx, de.tenant, a.ID, biz.DepartmentPatch{DisplayName: &name})
			return err
		}
	}
	reorder := func(order int32) func(ctx context.Context) error {
		return func(ctx context.Context) error {
			_, err := de.repo.UpdateDepartment(ctx, de.tenant, a.ID, biz.DepartmentPatch{SortOrder: &order})
			return err
		}
	}
	const lockNotAvailable = "55P03"

	tests := []struct {
		name    string
		held    func(ctx context.Context) error
		op      func(ctx context.Context) error
		blocked bool
		// noReplay 为 true 时提交后不重放 op（删除用例保留部门供后续用例使用）。
		noReplay bool
	}{
		{"KEY SHARE 阻塞 FOR UPDATE", lock(biz.LockKeyShare), lock(biz.LockUpdate), true, false},
		{"KEY SHARE 阻塞删除", lock(biz.LockKeyShare), deleteDept(a.ID), true, true},
		{"KEY SHARE 不阻塞不涉及唯一键的更新", lock(biz.LockKeyShare), reorder(5), false, false},
		// display_name 属于唯一索引 uk_department_tenant_id_parent_id_display_name，改名是「键更新」（取 FOR UPDATE）。
		{"KEY SHARE 阻塞改名", lock(biz.LockKeyShare), rename("A1"), true, false},
		{"KEY SHARE 之间不互斥", lock(biz.LockKeyShare), lock(biz.LockKeyShare), false, false},
		{"SHARE 阻塞不涉及唯一键的更新", lock(biz.LockShare), reorder(6), true, false},
		{"SHARE 阻塞 FOR UPDATE", lock(biz.LockShare), lock(biz.LockUpdate), true, false},
		{"FOR UPDATE 阻塞 KEY SHARE", lock(biz.LockUpdate), lock(biz.LockKeyShare), true, false},
		{"FOR UPDATE 阻塞 FOR UPDATE", lock(biz.LockUpdate), lock(biz.LockUpdate), true, false},
		// GetDepartments 对每个结果行加锁（CreateUser / BatchCreateUsers、角色自定义部门依赖它阻止并发删除）。
		{"批量 KEY SHARE 阻塞删除", lockBoth(biz.LockKeyShare), deleteDept(b.ID), true, true},
		{"批量 KEY SHARE 阻塞 FOR UPDATE", lockBoth(biz.LockKeyShare), lockOn(b.ID, biz.LockUpdate), true, false},
		{"批量 KEY SHARE 不阻塞 KEY SHARE", lockBoth(biz.LockKeyShare), lockOn(b.ID, biz.LockKeyShare), false, false},
		{"批量 FOR UPDATE 阻塞 KEY SHARE", lockBoth(biz.LockUpdate), lockOn(a.ID, biz.LockKeyShare), true, false},
		{"批量不加锁不阻塞 FOR UPDATE", lockBoth(biz.LockNone), lockOn(b.ID, biz.LockUpdate), false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			release := hold(t, tt.held)
			err := try(t, tt.op)
			require.NoError(t, release())
			if !tt.blocked {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Equal(t, lockNotAvailable, db.SQLState(err), "被持锁事务阻塞直至 lock_timeout")
			// 持锁事务提交后，同一请求不再被阻塞。
			if !tt.noReplay {
				require.NoError(t, try(t, tt.op))
			}
		})
	}
}

// TestDepartmentSubtreeIndexAt5000 在单租户 5000 个部门的规模下确认子树区间查询走 idx_department_tenant_id_path，
// 并把 EXPLAIN 输出写入测试日志。
func TestDepartmentSubtreeIndexAt5000(t *testing.T) {
	de := newDeptEnv(t)
	// 其他租户的部门同在一张表中，确认租户条件与区间条件一起走复合索引。
	noise := newDeptTree(de.d.CreateTenant(t, testutil.TenantSpec{}), 1000)
	tree := newDeptTree(de.tenant, biz.MaxDepartmentsPerTenant)
	for _, tr := range []*deptTree{noise, tree} {
		require.NoError(t, de.tx.InTx(t.Context(), tr.tenant, func(ctx context.Context) error {
			return de.d.App.Conn(ctx).Exec(`INSERT INTO department (id, tenant_id, parent_id, display_name, path, depth,
created_by, updated_by)
SELECT x.id, ?, x.parent_id, x.name, x.path, x.depth, 's', 's'
FROM unnest(?::uuid[], ?::uuid[], ?::text[], ?::text[], ?::int[]) AS x (id, parent_id, name, path, depth)`,
				tr.tenant, db.Array(tr.ids), db.Array(tr.parents), db.Array(tr.names), db.Array(tr.paths),
				db.Array(tr.depths)).Error
		}))
	}
	require.NoError(t, de.d.Migrator.Conn(t.Context()).Exec("ANALYZE department").Error)

	// 第 3 层的部门（约 50 个子孙）为子树根。
	r1, r2 := tree.level3[0], tree.level3[1]
	explain := func(ctx context.Context, query string, args ...any) string {
		var lines []string
		require.NoError(t, de.d.App.Conn(ctx).Raw("EXPLAIN "+query, args...).Scan(&lines).Error)
		return strings.Join(lines, "\n")
	}
	require.NoError(t, de.inTx(t, func(ctx context.Context) error {
		n, err := de.repo.CountTenantDepartments(ctx, de.tenant)
		require.NoError(t, err)
		require.Equal(t, biz.MaxDepartmentsPerTenant, n)

		plan := explain(ctx, data.SubtreeMaxDepthSQL, de.tenant, tree.paths[r1], biz.SubtreeUpperBound(tree.paths[r1]))
		t.Logf("EXPLAIN SubtreeMaxDepth（5000 个部门）:\n%s", plan)
		assert.Contains(t, plan, "idx_department_tenant_id_path")

		query, args := data.ExpandSubtreesQuery(de.tenant, []string{tree.paths[r1], tree.paths[r2]},
			biz.MaxExpandDepartments)
		plan = explain(ctx, query, args...)
		t.Logf("EXPLAIN ExpandSubtrees（5000 个部门，2 个根）:\n%s", plan)
		assert.Contains(t, plan, "idx_department_tenant_id_path")

		depth, err := de.repo.SubtreeMaxDepth(ctx, de.tenant, tree.paths[r1])
		require.NoError(t, err)
		assert.Equal(t, 4, depth)
		ids, err := de.repo.ExpandSubtrees(ctx, de.tenant, []uuid.UUID{tree.ids[r1], tree.ids[r2]},
			biz.MaxExpandDepartments)
		require.NoError(t, err)
		assert.Len(t, ids, 2+tree.children[r1]+tree.children[r2])
		ids, err = de.repo.ExpandSubtrees(ctx, de.tenant, []uuid.UUID{tree.ids[0]}, biz.MaxExpandDepartments)
		require.NoError(t, err)
		assert.Len(t, ids, biz.MaxDepartmentsPerTenant, "整棵树恰好达到上限")
		_, err = de.repo.ExpandSubtrees(ctx, de.tenant, []uuid.UUID{tree.ids[0]}, biz.MaxExpandDepartments-1)
		require.ErrorIs(t, err, biz.ErrDepartmentTreeInvalid)
		return nil
	}))
}

// deptTree 是批量写入的部门树：1 个根、10 个第 2 层、100 个第 3 层，其余为第 4 层（轮流挂在第 3 层下）。
type deptTree struct {
	tenant   uuid.UUID
	ids      []uuid.UUID
	parents  []*uuid.UUID
	names    []string
	paths    []string
	depths   []int32
	level3   []int
	children map[int]int
}

func newDeptTree(tenant uuid.UUID, total int) *deptTree {
	tr := &deptTree{tenant: tenant, children: map[int]int{}}
	add := func(parent int) int {
		id := idgen.New()
		path, depth := biz.ChildDepartmentPath("", id), int32(1)
		var pid *uuid.UUID
		if parent >= 0 {
			p := tr.ids[parent]
			pid, path, depth = &p, biz.ChildDepartmentPath(tr.paths[parent], id), tr.depths[parent]+1
		}
		tr.ids, tr.parents = append(tr.ids, id), append(tr.parents, pid)
		tr.names = append(tr.names, fmt.Sprintf("d%05d", len(tr.names)))
		tr.paths, tr.depths = append(tr.paths, path), append(tr.depths, depth)
		return len(tr.ids) - 1
	}
	root := add(-1)
	level2 := make([]int, 0, 10)
	for range 10 {
		level2 = append(level2, add(root))
	}
	for i := range 100 {
		tr.level3 = append(tr.level3, add(level2[i%10]))
	}
	for i := 0; len(tr.ids) < total; i++ {
		p := tr.level3[i%len(tr.level3)]
		add(p)
		tr.children[p]++
	}
	return tr
}
