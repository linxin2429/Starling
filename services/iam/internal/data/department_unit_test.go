package data

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm/clause"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// departmentOps 返回部门仓储的全部方法调用（键为错误说明）。
func departmentOps(repo *DepartmentRepo, tenant, id uuid.UUID) map[string]func(ctx context.Context) error {
	name := "n"
	ids := []uuid.UUID{id}
	return map[string]func(ctx context.Context) error{
		"读取部门": func(ctx context.Context) error {
			_, err := repo.GetDepartment(ctx, tenant, id, biz.LockUpdate)
			return err
		},
		"批量读取部门": func(ctx context.Context) error {
			_, err := repo.GetDepartments(ctx, tenant, ids, biz.LockKeyShare)
			return err
		},
		"列出部门": func(ctx context.Context) error {
			_, err := repo.ListDepartments(ctx, tenant, listing.Query{}, biz.OrgScope{All: true})
			return err
		},
		"统计部门": func(ctx context.Context) error {
			_, err := repo.CountDepartments(ctx, tenant, nil, biz.OrgScope{CreatedBy: "user:x"})
			return err
		},
		"读取数据范围根部门": func(ctx context.Context) error {
			_, err := repo.ListDepartments(ctx, tenant, listing.Query{}, biz.OrgScope{SubtreeRoots: ids})
			return err
		},
		"统计租户部门数": func(ctx context.Context) error {
			_, err := repo.CountTenantDepartments(ctx, tenant)
			return err
		},
		"统计部门子树": func(ctx context.Context) error {
			_, err := repo.SubtreeMaxDepth(ctx, tenant, "/"+idgen.Compact(id)+"/")
			return err
		},
		"读取展开的根部门": func(ctx context.Context) error {
			_, err := repo.ExpandSubtrees(ctx, tenant, ids, 10)
			return err
		},
		"创建部门": func(ctx context.Context) error {
			return repo.InsertDepartment(ctx, &biz.Department{ID: id, TenantID: tenant})
		},
		"更新部门": func(ctx context.Context) error {
			_, err := repo.UpdateDepartment(ctx, tenant, id, biz.DepartmentPatch{DisplayName: &name})
			return err
		},
		"移动部门": func(ctx context.Context) error {
			_, err := repo.MoveDepartment(ctx, tenant, id, uuid.Nil, "/a/", "/b/", 0)
			return err
		},
		"删除部门": func(ctx context.Context) error { return repo.DeleteDepartment(ctx, tenant, id) },
		"清理角色的自定义部门": func(ctx context.Context) error {
			_, err := repo.DeleteRoleDepartmentRefs(ctx, tenant, id)
			return err
		},
		"判断下级部门": func(ctx context.Context) error { _, err := repo.HasChildren(ctx, tenant, id); return err },
		"判断部门成员": func(ctx context.Context) error { _, err := repo.HasMembers(ctx, tenant, id); return err },
		"清空部门负责人": func(ctx context.Context) error {
			_, err := repo.ClearLeader(ctx, tenant, id)
			return err
		},
	}
}

func TestDepartmentRepoWrapsDriverErrors(t *testing.T) {
	t.Parallel()
	d, pool, boom := failingData(t)
	tenant := idgen.New()
	for op, fn := range departmentOps(NewDepartmentRepo(d), tenant, idgen.New()) {
		err := pool.InTx(db.WithTenant(t.Context(), tenant.String()), fn)
		require.ErrorIs(t, err, boom, op)
		assert.Contains(t, err.Error(), op)
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), op)
	}
}

// 全部方法必须在事务内调用（行锁只在事务内有效）。
func TestDepartmentRepoRequiresTx(t *testing.T) {
	t.Parallel()
	d, _, _ := failingData(t)
	tenant := idgen.New()
	for op, fn := range departmentOps(NewDepartmentRepo(d), tenant, idgen.New()) {
		require.ErrorIs(t, fn(db.WithTenant(t.Context(), tenant.String())), errNotInTx, op)
	}
}

func TestDepartmentHelpers(t *testing.T) {
	t.Parallel()
	for mode, want := range map[biz.LockMode]string{
		biz.LockKeyShare: "KEY SHARE", biz.LockShare: "SHARE", biz.LockUpdate: "UPDATE",
	} {
		got, err := lockingFor(mode)
		require.NoError(t, err)
		assert.Equal(t, clause.Locking{Strength: want}, got)
	}
	got, err := lockingFor(biz.LockNone)
	require.NoError(t, err)
	assert.Nil(t, got)
	_, err = lockingFor(biz.LockMode(9))
	require.ErrorContains(t, err, "未知的行锁模式")

	assert.Equal(t, int16(3), departmentDepth(3))
	assert.Equal(t, int16(math.MaxInt16), departmentDepth(math.MaxInt32))
	assert.Equal(t, int16(math.MinInt16), departmentDepth(math.MinInt32))

	cond, vars := subtreeCondition([]string{"/a/", "/b/"})
	assert.Equal(t, "((path >= ? AND path < ?) OR (path >= ? AND path < ?))", cond)
	assert.Equal(t, []any{"/a/", "/a0", "/b/", "/b0"}, vars)
}

func TestParentCondition(t *testing.T) {
	t.Parallel()
	id := idgen.New()
	tests := []struct {
		name     string
		c        listing.FilterCondition
		wantSQL  string
		wantArgs []any
		errMsg   string
	}{
		{"根部门", listing.FilterCondition{Op: listing.OpEq}, "parent_id IS NULL", nil, ""},
		{"非根部门", listing.FilterCondition{Op: listing.OpNe}, "parent_id IS NOT NULL", nil, ""},
		{"等于部门", listing.FilterCondition{Op: listing.OpEq, Value: id.String()}, "parent_id = ?", []any{id}, ""},
		{
			"不等于部门（含根部门）",
			listing.FilterCondition{Op: listing.OpNe, Value: id.String()},
			"parent_id IS DISTINCT FROM ?",
			[]any{id},
			"",
		},
		{"通配", listing.FilterCondition{Op: listing.OpEq, Value: "a", Prefix: true}, "", nil, "不支持通配"},
		{"空值比较", listing.FilterCondition{Op: listing.OpLt}, "", nil, "只支持"},
		{"部门 ID 比较", listing.FilterCondition{Op: listing.OpGt, Value: id.String()}, "", nil, "只支持"},
		{"取值非法", listing.FilterCondition{Op: listing.OpEq, Value: "x"}, "", nil, "取值非法"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tt.c.Field = "parent"
			sql, args, err := parentCondition(tt.c)
			if tt.errMsg != "" {
				assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
				var xe *errorx.Error
				require.ErrorAs(t, err, &xe)
				assert.Contains(t, fmt.Sprint(xe.Metadata()), tt.errMsg)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantSQL, sql)
			assert.Equal(t, tt.wantArgs, args)
		})
	}
}
