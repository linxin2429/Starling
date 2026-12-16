package data

import (
	"context"
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 用户仓储的 SQL 由 user_integration_test.go 在真实库上验证；这里覆盖驱动错误的翻译与异常分支。

// userOps 返回用户仓储的全部方法（键为错误说明）。
func userOps(repo *UserRepo, tenant, id uuid.UUID) map[string]func(ctx context.Context) error {
	all := biz.OrgScope{All: true}
	return map[string]func(ctx context.Context) error{
		"读取用户": func(ctx context.Context) error { _, err := repo.GetUser(ctx, tenant, id, biz.LockUpdate); return err },
		"按登录名读取用户": func(ctx context.Context) error {
			_, err := repo.GetUserByUsername(ctx, tenant, "a", biz.LockNone)
			return err
		},
		"批量读取用户": func(ctx context.Context) error { _, err := repo.GetUsers(ctx, tenant, []uuid.UUID{id}); return err },
		"列出用户": func(ctx context.Context) error {
			_, err := repo.ListUsers(ctx, tenant, listing.Query{}, biz.OrgScope{SubtreeRoots: []uuid.UUID{id}})
			return err
		},
		"统计用户": func(ctx context.Context) error { _, err := repo.CountUsers(ctx, tenant, nil, all); return err },
		"创建用户": func(ctx context.Context) error {
			return repo.InsertUsers(ctx, []*biz.User{{ID: id, TenantID: tenant, Username: "a"}})
		},
		"更新用户": func(ctx context.Context) error {
			_, err := repo.UpdateUser(ctx, tenant, id, biz.UserPatch{PII: &biz.SealedPII{}})
			return err
		},
		"修改用户状态": func(ctx context.Context) error {
			_, err := repo.SetUserState(ctx, tenant, id, biz.UserDisabled)
			return err
		},
		"修改用户口令": func(ctx context.Context) error {
			_, err := repo.SetPassword(ctx, tenant, id, biz.PasswordChange{Hash: "h"})
			return err
		},
		"清除用户锁定": func(ctx context.Context) error { _, err := repo.ClearLockout(ctx, tenant, id); return err },
		"删除用户":   func(ctx context.Context) error { _, err := repo.SoftDeleteUser(ctx, tenant, id); return err },
		"统计模板角色的有效用户": func(ctx context.Context) error {
			_, err := repo.CountActiveUsersWithTemplate(ctx, tenant, "tenant_admin")
			return err
		},
	}
}

// 驱动错误在事务内被包装为带操作说明的 INTERNAL 错误；事务外调用直接返回 errNotInTx（不退回连接池执行）。
func TestUserRepoWrapsDriverErrors(t *testing.T) {
	t.Parallel()
	d, pool, boom := failingData(t)
	tenant, id := idgen.New(), idgen.New()
	for op, fn := range userOps(NewUserRepo(d), tenant, id) {
		var inner error
		err := pool.InTx(db.WithTenant(t.Context(), tenant.String()), func(ctx context.Context) error {
			inner = fn(ctx)
			return inner
		})
		require.Error(t, err, op)
		require.ErrorIs(t, inner, boom, op)
		assert.Contains(t, inner.Error(), op)
		assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(inner), op)

		require.ErrorIs(t, fn(db.WithTenant(t.Context(), tenant.String())), errNotInTx, op)
	}
	// 空输入同样要求事务（契约不因输入而变）。
	repo := NewUserRepo(d)
	_, err := repo.GetUsers(t.Context(), tenant, nil)
	require.ErrorIs(t, err, errNotInTx)
	require.ErrorIs(t, repo.InsertUsers(t.Context(), nil), errNotInTx)
}

// inUserTx 在假驱动的事务内执行 fn。
func inUserTx(t *testing.T, pool *db.DB, fn func(ctx context.Context) error) error {
	t.Helper()
	return pool.InTx(db.WithTenant(t.Context(), idgen.NewString()), fn)
}

// 空约束不发出查询，直接返回空结果。
func TestUserRepoScopeMatchesNothing(t *testing.T) {
	t.Parallel()
	d, pool, _ := failingData(t)
	repo := NewUserRepo(d)
	require.NoError(t, inUserTx(t, pool, func(ctx context.Context) error {
		list, err := repo.ListUsers(ctx, idgen.New(), listing.Query{}, biz.OrgScope{})
		require.NoError(t, err)
		assert.Empty(t, list)
		n, err := repo.CountUsers(ctx, idgen.New(), nil, biz.OrgScope{})
		require.NoError(t, err)
		assert.Zero(t, n)
		return nil
	}))
}

// 非法的过滤与排序字段先于空约束的短路校验：结果不取决于调用方的数据范围，且不发出查询。
func TestUserRepoInvalidQueryIndependentOfScope(t *testing.T) {
	t.Parallel()
	d, pool, _ := failingData(t)
	repo := NewUserRepo(d)
	badFilter := []listing.FilterCondition{{Field: "no_such", Op: listing.OpEq, Value: "x"}}
	cases := []struct {
		name string
		q    listing.Query
	}{
		{"过滤字段", listing.Query{Filter: badFilter}},
		{"过滤取值", listing.Query{Filter: []listing.FilterCondition{{Field: "state", Op: listing.OpEq, Value: "active"}}}},
		{"排序字段", listing.Query{OrderBy: []listing.OrderField{{Field: "bogus"}}}},
	}
	run := func(fn func(ctx context.Context) error) error {
		var inner error
		_ = inUserTx(t, pool, func(ctx context.Context) error {
			inner = fn(ctx)
			return inner
		})
		return inner
	}
	for _, c := range cases {
		for _, scope := range []biz.OrgScope{{}, {All: true}} {
			err := run(func(ctx context.Context) error {
				_, err := repo.ListUsers(ctx, idgen.New(), c.q, scope)
				return err
			})
			assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "%s %+v: %v", c.name, scope, err)
		}
	}
	for _, scope := range []biz.OrgScope{{}, {All: true}} {
		err := run(func(ctx context.Context) error {
			_, err := repo.CountUsers(ctx, idgen.New(), badFilter, scope)
			return err
		})
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "%+v: %v", scope, err)
	}
}

// fakeUserRepo 返回基于假驱动的用户仓储与其连接池。
func fakeUserRepo(t *testing.T) (*UserRepo, *dbtest.Driver, *db.DB) {
	t.Helper()
	fake := dbtest.New()
	fake.On(`set_config`)
	pool, err := db.FromSQLDB(fake.Open(), db.Config{})
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return NewUserRepo(New(pool, clock.NewFake(testStart), idgen.V7{})), fake, pool
}

// insertCalls 返回写入 iam_user 的语句。
func insertCalls(fake *dbtest.Driver) []dbtest.Call {
	var out []dbtest.Call
	for _, c := range fake.Calls() {
		if strings.HasPrefix(c.SQL, `INSERT INTO "iam_user"`) {
			out = append(out, c)
		}
	}
	return out
}

// 写入行数不足但每个用户都已写入（不应发生）时报错，而不是当作成功。
func TestInsertUsersRowCountMismatch(t *testing.T) {
	t.Parallel()
	repo, fake, pool := fakeUserRepo(t)
	a, b := idgen.New(), idgen.New()
	fake.On(`^INSERT INTO "iam_user"`).Affect(1)
	fake.On(`^SELECT "id" FROM "iam_user"`).Return([]string{"id"}, []driver.Value{a.String()}, []driver.Value{b.String()})
	tenant := idgen.New()
	err := inUserTx(t, pool, func(ctx context.Context) error {
		return repo.InsertUsers(ctx, []*biz.User{
			{ID: a, TenantID: tenant, Username: "a"}, {ID: b, TenantID: tenant, Username: "b"},
		})
	})
	require.ErrorContains(t, err, "期望写入 2 行，实际 1 行")
	calls := insertCalls(fake)
	require.Len(t, calls, 1)
	assert.Contains(t, calls[0].SQL, `"failed_login_count","failed_login_count_v2"`)
	assert.Len(t, calls[0].Args, 2*len(userInsertColumns))
	secondRow := fmt.Sprintf(`\),\(\$%d,`, len(userInsertColumns)+1)
	assert.Regexp(t, secondRow+`.*ON CONFLICT \("tenant_id","username"\)\s+WHERE deleted_at IS NULL DO NOTHING$`,
		calls[0].SQL, "一条多值 INSERT，冲突目标为登录名部分唯一索引")
	assert.NotContains(t, calls[0].SQL, "RETURNING")
}

// 行按登录名排序写入（并发批量创建含相同登录名时在唯一索引上的等待顺序一致，避免死锁）；调用方的切片顺序不变。
func TestInsertUsersSortedByUsername(t *testing.T) {
	t.Parallel()
	repo, fake, pool := fakeUserRepo(t)
	fake.On(`^INSERT INTO "iam_user"`).Affect(3)
	tenant := idgen.New()
	users := []*biz.User{
		{ID: idgen.New(), TenantID: tenant, Username: "carol"},
		{ID: idgen.New(), TenantID: tenant, Username: "alice"},
		{ID: idgen.New(), TenantID: tenant, Username: "bob"},
	}
	require.NoError(t, inUserTx(t, pool, func(ctx context.Context) error { return repo.InsertUsers(ctx, users) }))
	calls := insertCalls(fake)
	require.Len(t, calls, 1)
	var names []any
	for _, arg := range calls[0].Args {
		if arg == "alice" || arg == "bob" || arg == "carol" {
			names = append(names, arg)
		}
	}
	assert.Equal(t, []any{"alice", "bob", "carol"}, names, "按登录名升序写入")
	assert.Equal(t, "carol", users[0].Username, "不改动调用方的切片")
}

func TestUserFromRowInvalidIP(t *testing.T) {
	t.Parallel()
	bad := "not-an-ip"
	_, err := userFromRow(&userModel{LastLoginIP: &bad})
	require.ErrorContains(t, err, "最近登录 IP 非法")
	_, err = usersFromRows([]userModel{{LastLoginIP: &bad}})
	require.Error(t, err)
}
