package biz_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// orgTree 是测试用的部门树：R → A → A1，R → B，以及另一棵树的根 X。
type orgTree struct {
	R, A, A1, B, X *biz.Department
}

func deptID(n byte) uuid.UUID { return uuid.UUID{0: 0x01, 6: 0x70, 8: 0x80, 15: n} }

func newDept(id uuid.UUID, parent *biz.Department) *biz.Department {
	d := &biz.Department{ID: id, TenantID: tenantA, Kind: biz.DepartmentKindDepartment, Depth: 1}
	parentPath := ""
	if parent != nil {
		d.ParentID, d.Depth, parentPath = parent.ID, parent.Depth+1, parent.Path
	}
	d.Path = biz.ChildDepartmentPath(parentPath, id)
	return d
}

func newOrgTree() orgTree {
	var t orgTree
	t.R = newDept(deptID(1), nil)
	t.A = newDept(deptID(2), t.R)
	t.A1 = newDept(deptID(3), t.A)
	t.B = newDept(deptID(4), t.R)
	t.X = newDept(deptID(9), nil)
	return t
}

func (t orgTree) all() map[uuid.UUID]*biz.Department {
	return map[uuid.UUID]*biz.Department{t.R.ID: t.R, t.A.ID: t.A, t.A1.ID: t.A1, t.B.ID: t.B, t.X.ID: t.X}
}

func TestComposeDataScope(t *testing.T) {
	t.Parallel()
	tree := newOrgTree()
	deleted := deptID(99)
	all := biz.RoleScope{Scope: biz.DataScopeAll}
	below := biz.RoleScope{Scope: biz.DataScopeDepartmentAndBelow}
	exact := biz.RoleScope{Scope: biz.DataScopeDepartment}
	self := biz.RoleScope{Scope: biz.DataScopeSelf}
	custom := func(ids ...uuid.UUID) biz.RoleScope {
		return biz.RoleScope{Scope: biz.DataScopeCustom, Departments: ids}
	}
	many := make([]uuid.UUID, 0, 60)
	deps := tree.all()
	for i := range 60 {
		id := uuid.UUID{0: 0x02, 6: 0x70, 8: 0x80, 15: byte(i)}
		many = append(many, id)
		deps[id] = newDept(id, tree.X)
	}
	cases := []struct {
		name  string
		roles []biz.RoleScope
		home  *biz.Department
		want  biz.ComposedScope
	}{
		{
			"规则1 任一 all 即 ALL",
			[]biz.RoleScope{below, all, custom(tree.B.ID)},
			tree.A,
			biz.ComposedScope{Scope: biz.DataScopeAll},
		},
		{
			"规则3 本部门及下级",
			[]biz.RoleScope{below},
			tree.A,
			biz.ComposedScope{Scope: biz.DataScopeDepartmentAndBelow, Orgs: []uuid.UUID{tree.A.ID}},
		},
		{
			"规则3 子树内的本部门与自定义部门已覆盖",
			[]biz.RoleScope{below, exact, custom(tree.A1.ID)},
			tree.A,
			biz.ComposedScope{Scope: biz.DataScopeDepartmentAndBelow, Orgs: []uuid.UUID{tree.A.ID}},
		},
		{
			"规则3 子树外的自定义部门被丢弃",
			[]biz.RoleScope{below, custom(tree.B.ID)},
			tree.A,
			biz.ComposedScope{Scope: biz.DataScopeDepartmentAndBelow, Orgs: []uuid.UUID{tree.A.ID}, Truncated: true},
		},
		{
			"规则4 只有本部门为 ORG",
			[]biz.RoleScope{exact},
			tree.A,
			biz.ComposedScope{Scope: biz.DataScopeDepartment, Orgs: []uuid.UUID{tree.A.ID}},
		},
		{
			"规则4 本部门 + 自定义为 CUSTOM",
			[]biz.RoleScope{exact, custom(tree.B.ID, tree.A1.ID)},
			tree.A,
			biz.ComposedScope{Scope: biz.DataScopeCustom, Orgs: []uuid.UUID{tree.A.ID, tree.A1.ID, tree.B.ID}},
		},
		{
			"规则4 多个自定义角色取并集并去重",
			[]biz.RoleScope{custom(tree.B.ID), custom(tree.B.ID, tree.R.ID)},
			nil,
			biz.ComposedScope{Scope: biz.DataScopeCustom, Orgs: []uuid.UUID{tree.R.ID, tree.B.ID}},
		},
		{
			"规则4 已删除的自定义部门被忽略",
			[]biz.RoleScope{custom(deleted, tree.B.ID)},
			nil,
			biz.ComposedScope{Scope: biz.DataScopeCustom, Orgs: []uuid.UUID{tree.B.ID}},
		},
		{
			"规则4 超过 50 个按 ID 截取",
			[]biz.RoleScope{custom(many...)},
			nil,
			biz.ComposedScope{Scope: biz.DataScopeCustom, Orgs: many[:biz.MaxScopeOrgs], Truncated: true},
		},
		{"规则5 只有 self", []biz.RoleScope{self}, tree.A, biz.ComposedScope{Scope: biz.DataScopeSelf}},
		{
			"规则5 self 与贡献部门的部门类同时存在以部门类为准",
			[]biz.RoleScope{self, exact},
			tree.A,
			biz.ComposedScope{Scope: biz.DataScopeDepartment, Orgs: []uuid.UUID{tree.A.ID}},
		},
		{
			"规则5、6 self 与没有贡献部门的部门类同时存在时以部门类为准，空集 fail closed",
			[]biz.RoleScope{self, below, exact},
			nil,
			biz.ComposedScope{Scope: biz.DataScopeDepartment},
		},
		{
			"规则5、6 self 与自定义部门都已删除的 custom 同时存在时 fail closed",
			[]biz.RoleScope{self, custom(deleted)},
			tree.A,
			biz.ComposedScope{Scope: biz.DataScopeDepartment},
		},
		{
			"规则6 没有部门时部门类不贡献，空集 fail closed",
			[]biz.RoleScope{below, exact},
			nil,
			biz.ComposedScope{Scope: biz.DataScopeDepartment},
		},
		{
			"规则6 没有部门时只剩自定义部门",
			[]biz.RoleScope{below, custom(tree.B.ID)},
			nil,
			biz.ComposedScope{Scope: biz.DataScopeCustom, Orgs: []uuid.UUID{tree.B.ID}},
		},
		{"没有角色 fail closed", nil, tree.A, biz.ComposedScope{Scope: biz.DataScopeDepartment}},
		{
			"未指定的数据范围不贡献",
			[]biz.RoleScope{{Scope: biz.DataScopeUnspecified}},
			tree.A,
			biz.ComposedScope{Scope: biz.DataScopeDepartment},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			got := biz.ComposeDataScope(biz.DataScopeInput{Roles: c.roles, Home: c.home, Departments: deps})
			assert.Equal(t, c.want, got)
		})
	}
}

// truncationCounter 记录收窄次数。
type truncationCounter struct{ n int }

func (c *truncationCounter) DataScopeTruncated() { c.n++ }

func TestDataScopeComposerRecordsTruncation(t *testing.T) {
	t.Parallel()
	tree := newOrgTree()
	m := &truncationCounter{}
	composer := biz.NewDataScopeComposer(m)
	in := biz.DataScopeInput{
		Roles: []biz.RoleScope{{Scope: biz.DataScopeDepartmentAndBelow}, {
			Scope: biz.DataScopeCustom, Departments: []uuid.UUID{tree.B.ID},
		}},
		Home: tree.A, Departments: tree.all(),
	}
	got := composer.Compose(context.Background(), "user:x", in)
	assert.True(t, got.Truncated)
	assert.Equal(t, 1, m.n)
	in.Roles = in.Roles[:1]
	assert.False(t, composer.Compose(context.Background(), "user:x", in).Truncated)
	assert.Equal(t, 1, m.n, "未收窄不计数")
	assert.True(t, biz.NewDataScopeComposer(nil).Compose(context.Background(), "user:x",
		biz.DataScopeInput{Roles: []biz.RoleScope{{Scope: biz.DataScopeDepartmentAndBelow}, {
			Scope: biz.DataScopeCustom, Departments: []uuid.UUID{tree.B.ID},
		}}, Home: tree.A, Departments: tree.all()}).Truncated, "没有指标端口时照常合成")
}

func TestCustomDepartmentIDs(t *testing.T) {
	t.Parallel()
	tree := newOrgTree()
	got := biz.CustomDepartmentIDs([]biz.RoleScope{
		{Scope: biz.DataScopeCustom, Departments: []uuid.UUID{tree.B.ID, tree.A.ID}},
		{Scope: biz.DataScopeDepartment, Departments: []uuid.UUID{tree.X.ID}},
		{Scope: biz.DataScopeCustom, Departments: []uuid.UUID{tree.A.ID}},
	})
	assert.Equal(t, []uuid.UUID{tree.A.ID, tree.B.ID}, got)
	assert.Nil(t, biz.CustomDepartmentIDs(nil))
}

func TestDepartmentPath(t *testing.T) {
	t.Parallel()
	tree := newOrgTree()
	assert.Equal(t, "/"+biz.DepartmentPathSegment(tree.R.ID)+"/", tree.R.Path)
	assert.Len(t, biz.DepartmentPathSegment(tree.R.ID), 32)
	assert.True(t, tree.R.IsRoot())
	assert.False(t, tree.A.IsRoot())
	assert.True(t, tree.R.Contains(tree.A1))
	assert.True(t, tree.A.Contains(tree.A))
	assert.False(t, tree.A.Contains(tree.B))
	assert.False(t, tree.A.Contains(nil))

	ids, err := tree.A1.PathIDs()
	require.NoError(t, err)
	assert.Equal(t, []uuid.UUID{tree.R.ID, tree.A.ID, tree.A1.ID}, ids)
	anc, err := tree.A1.AncestorIDs()
	require.NoError(t, err)
	assert.Equal(t, []uuid.UUID{tree.R.ID, tree.A.ID}, anc)
	anc, err = tree.R.AncestorIDs()
	require.NoError(t, err)
	assert.Empty(t, anc)

	upper := biz.SubtreeUpperBound(tree.A.Path)
	assert.Less(t, tree.A.Path, upper)
	assert.Less(t, tree.A1.Path, upper, "子孙落在区间内")
	assert.False(t, tree.B.Path >= tree.A.Path && tree.B.Path < upper, "兄弟不在区间内")
	assert.Empty(t, biz.SubtreeUpperBound(""))

	for _, bad := range []string{
		"", "/", "abc/", "/zz/", "/" + biz.DepartmentPathSegment(tree.R.ID), "/ABCDEF/",
		"/0123456789ABCDEF0123456789ABCDEF/",
	} {
		_, err := biz.ParseDepartmentPath(bad)
		assert.Error(t, err, bad)
	}
	_, err = (&biz.Department{Path: "bad"}).AncestorIDs()
	require.Error(t, err)
	c := tree.A.Clone()
	c.DisplayName = "x"
	assert.Empty(t, tree.A.DisplayName, "Clone 返回独立副本")
}

func TestOrgScopeMatchesNothing(t *testing.T) {
	t.Parallel()
	assert.True(t, biz.OrgScope{}.MatchesNothing())
	for _, s := range []biz.OrgScope{
		{All: true}, {SubtreeRoots: []uuid.UUID{deptID(1)}}, {Departments: []uuid.UUID{deptID(1)}}, {CreatedBy: "user:x"},
	} {
		assert.False(t, s.MatchesNothing())
	}
}
