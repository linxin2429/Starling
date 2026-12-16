//go:build integration

package data_test

import (
	"context"
	"io"
	"math"
	"net/netip"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/data/migrations"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

const (
	orderPair   = "SELECT sort_order, sort_order_v2 FROM department WHERE tenant_id = ? AND id = ?"
	failurePair = "SELECT failed_login_count, failed_login_count_v2 FROM iam_user WHERE tenant_id = ? AND id = ?"
)

// checkPair 用受 RLS 限制的应用连接在独立事务中同时核对原列与扩展列，区分 NULL 与零。
func checkPair(t *testing.T, u *userEnv, query string, id uuid.UUID, old int32, expanded *int64) {
	t.Helper()
	var a int32
	var b *int64
	require.NoError(t, u.run(t.Context(), func(ctx context.Context) error {
		return u.d.App.Conn(ctx).Raw(query, u.tenant, id).Row().Scan(&a, &b)
	}))
	assert.Equal(t, old, a, query)
	assert.Equal(t, expanded, b, query)
}

func TestIAMCountsUpgrade(t *testing.T) {
	u := newUserEnv(t)
	d := u.d.Database
	gm, err := migrations.GoMigrations(u.d.Roles)
	require.NoError(t, err)
	m, err := db.OpenMigrator(testutil.Config(d.MigratorDSN, d.Password, nil), migrations.FS,
		db.WithGoMigrations(gm...), db.WithOutput(io.Discard))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, m.Close()) })

	// 隔离库先退到 N-1 的最后一个版本，使用旧的列清单写入，再运行完整前滚迁移。
	require.NoError(t, m.Run(t.Context(), []string{db.MigrateDownTo, "20261111019000"}))
	insertLegacy := func() (uuid.UUID, uuid.UUID) {
		t.Helper()
		dept, user := idgen.New(), idgen.New()
		require.NoError(t, u.run(t.Context(), func(ctx context.Context) error {
			if err := insertRow(ctx, u.d, "department", dept, u.tenant); err != nil {
				return err
			}
			return insertRow(ctx, u.d, "iam_user", user, u.tenant)
		}))
		return dept, user
	}
	dept, user := insertLegacy()
	u.exec(t, "UPDATE department SET sort_order = 8 WHERE tenant_id = ? AND id = ?", u.tenant, dept)
	u.exec(t, "UPDATE iam_user SET failed_login_count = 1, failed_window_start = ? WHERE tenant_id = ? AND id = ?",
		testNow, u.tenant, user)
	for range 2 {
		require.NoError(t, m.Run(t.Context(), []string{db.MigrateUp}))
	}
	var count int
	require.NoError(t, u.d.App.Conn(t.Context()).Raw(`SELECT count(*) FROM information_schema.columns
WHERE table_schema = 'public' AND data_type = 'bigint' AND is_nullable = 'YES' AND column_default IS NULL
AND (table_name, column_name) IN (('department','sort_order_v2'), ('iam_user','failed_login_count_v2'))`).
		Row().Scan(&count))
	require.Equal(t, 2, count)
	checkPair(t, u, orderPair, dept, 8, nil)
	checkPair(t, u, failurePair, user, 1, nil)
	nextDept, nextUser := insertLegacy()
	checkPair(t, u, orderPair, nextDept, 0, nil)
	checkPair(t, u, failurePair, nextUser, 0, nil)

	// 新实例写入后，仍在线的旧实例可以只改原列。读、判断与下次递增都以原列为准。
	depts, auth := data.NewDepartmentRepo(u.data), data.NewAuthRepo(u.data)
	sortOrder := int32(9)
	write := func(ctx context.Context) error {
		if _, err := depts.UpdateDepartment(ctx, u.tenant, dept, biz.DepartmentPatch{SortOrder: &sortOrder}); err != nil {
			return err
		}
		_, err := auth.RecordLoginFailure(ctx, u.tenant, user, testNow,
			biz.LockoutPolicy{MaxFailures: 3, FailureWindow: time.Minute, LockDuration: time.Hour})
		return err
	}
	require.NoError(t, u.run(t.Context(), write))
	checkPair(t, u, orderPair, dept, 9, new(int64(9)))
	checkPair(t, u, failurePair, user, 2, new(int64(2)))
	u.exec(t, "UPDATE department SET sort_order = 12 WHERE tenant_id = ? AND id = ?", u.tenant, dept)
	u.exec(t, "UPDATE iam_user SET failed_login_count = 0 WHERE tenant_id = ? AND id = ?", u.tenant, user)
	got, err := u.get(t, user)
	require.NoError(t, err)
	assert.Zero(t, got.FailedLoginCount)
	sortOrder = 0
	require.ErrorIs(t, u.run(t.Context(), func(ctx context.Context) error {
		row, err := depts.GetDepartment(ctx, u.tenant, dept, biz.LockNone)
		if err != nil {
			return err
		}
		assert.Equal(t, int32(12), row.SortOrder)
		if err := write(ctx); err != nil {
			return err
		}
		return assert.AnError
	}), assert.AnError)
	checkPair(t, u, orderPair, dept, 12, new(int64(9)))
	checkPair(t, u, failurePair, user, 0, new(int64(2)))
	require.NoError(t, u.run(t.Context(), write))
	checkPair(t, u, orderPair, dept, 0, new(int64(0)))
	checkPair(t, u, failurePair, user, 1, new(int64(1)))
}

func TestIAMLoginCountConstraint(t *testing.T) {
	u := newUserEnv(t)
	var validated bool
	require.NoError(t, u.d.App.Conn(t.Context()).Raw(`SELECT convalidated FROM pg_constraint
WHERE conrelid = 'iam_user'::regclass AND conname = 'ck_iam_user_failed_login_count_v2'`).Row().Scan(&validated))
	assert.False(t, validated, "扩展阶段不扫描存量行")
	user := u.newUser("alice", uuid.Nil, "system:iam")
	u.insert(t, user)
	err := u.run(t.Context(), func(ctx context.Context) error {
		return u.d.App.Conn(ctx).Exec("UPDATE iam_user SET failed_login_count_v2 = -1 WHERE tenant_id = ? AND id = ?",
			u.tenant, user.ID).Error
	})
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	assert.Equal(t, db.SQLStateCheckViolation, pgErr.Code)
	assert.Equal(t, "ck_iam_user_failed_login_count_v2", pgErr.ConstraintName)
	checkPair(t, u, failurePair, user.ID, 0, new(int64(0)))
}

func TestIAMCountsNewWrites(t *testing.T) {
	u := newUserEnv(t)
	depts := &deptEnv{env: u.env, repo: data.NewDepartmentRepo(u.data), tenant: u.tenant}
	dept := depts.newDept(nil, "一级部门")
	dept.SortOrder = 100000
	depts.insert(t, dept)
	checkPair(t, u, orderPair, dept.ID, 100000, new(int64(100000)))
	alice, bob := u.newUser("alice", dept.ID, "system:iam"), u.newUser("bob", dept.ID, "system:iam")
	u.insert(t, alice, bob)
	for _, user := range []*biz.User{alice, bob} {
		checkPair(t, u, failurePair, user.ID, 0, new(int64(0)))
	}
	auth := data.NewAuthRepo(u.data)
	require.NoError(t, u.run(t.Context(), func(ctx context.Context) error {
		for _, user := range []*biz.User{alice, bob} {
			if _, err := auth.RecordLoginFailure(ctx, u.tenant, user.ID, testNow,
				biz.LockoutPolicy{MaxFailures: 3, FailureWindow: time.Minute}); err != nil {
				return err
			}
		}
		return nil
	}))
	checkPair(t, u, failurePair, alice.ID, 1, new(int64(1)))
	checkPair(t, u, failurePair, bob.ID, 1, new(int64(1)))
	require.NoError(t, u.run(t.Context(), func(ctx context.Context) error {
		if err := auth.RecordLoginSuccess(ctx, u.tenant, alice.ID, testNow, netip.Addr{}, ""); err != nil {
			return err
		}
		_, err := u.repo.ClearLockout(ctx, u.tenant, bob.ID)
		return err
	}))
	checkPair(t, u, failurePair, alice.ID, 0, new(int64(0)))
	checkPair(t, u, failurePair, bob.ID, 0, new(int64(0)))

	// 用另一租户的 RLS 上下文和目标租户的真实标识，直接校验两张表的新列均不可越权修改。
	other := u.d.CreateTenant(t, testutil.TenantSpec{})
	require.NoError(t, u.tx.InTx(t.Context(), other, func(ctx context.Context) error {
		for query, id := range map[string]uuid.UUID{
			"UPDATE department SET sort_order_v2 = 9 WHERE tenant_id = ? AND id = ?":       dept.ID,
			"UPDATE iam_user SET failed_login_count_v2 = 9 WHERE tenant_id = ? AND id = ?": alice.ID,
		} {
			res := u.d.App.Conn(ctx).Exec(query, u.tenant, id)
			if res.Error != nil {
				return res.Error
			}
			assert.Zero(t, res.RowsAffected)
		}
		return nil
	}))
}

// 目录版本继续使用 integer。即便绕过目录构造器，仓储也不得把越界输入钳到另一个版本。
func TestIAMCatalogVersionStorage(t *testing.T) {
	e := newEnv(t)
	tenant := e.d.CreateTenant(t, testutil.TenantSpec{})
	repo := data.NewBuiltinRoleRepo(e.data)
	save := func(version int) error {
		return e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
			return repo.SetCatalogVersion(ctx, tenant, version)
		})
	}
	maxVersion := math.MaxInt32
	if strconv.IntSize == 64 {
		require.Error(t, save(maxVersion+1))
	}
	require.NoError(t, save(maxVersion))
	require.NoError(t, e.tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		settings, err := data.NewVersionRepo(e.data).GetTenantSetting(ctx, tenant)
		if err != nil {
			return err
		}
		assert.Equal(t, maxVersion, settings.CatalogVersion)
		return nil
	}))
}
