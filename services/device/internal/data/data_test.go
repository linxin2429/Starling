package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 数据层的 SQL 由集成测试在真实库上验证；这里用假驱动覆盖事务选项、事件与审计编码、错误翻译等分支。

var (
	testStart  = time.Date(2026, 12, 12, 8, 0, 0, 0, time.UTC)
	testTenant = uuid.MustParse("0193a1b2-7a4b-7c3d-8e5f-0123456789ab")
)

// seqIDs 是按顺序返回固定 ID 的生成器。
type seqIDs struct{ n int }

func (s *seqIDs) New() uuid.UUID {
	s.n++
	return uuid.MustParse(fmt.Sprintf("0193a1b2-0000-7000-8000-%012d", s.n))
}

// newFakeData 返回基于假驱动的数据层（设置租户上下文的语句照常成功）。
func newFakeData(t *testing.T) (*Data, *dbtest.Driver) {
	t.Helper()
	fake := dbtest.New()
	fake.On(`set_config`)
	pool, err := db.FromSQLDB(fake.Open(), db.Config{})
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return New(pool, clock.NewFake(testStart), &seqIDs{}), fake
}

func TestTransactor(t *testing.T) {
	t.Parallel()
	d, fake := newFakeData(t)
	tx := NewTransactor(d)
	assert.Same(t, d.DB(), tx.db)
	ctx := context.Background()

	var inTx bool
	require.NoError(t, tx.InTx(ctx, testTenant, func(ctx context.Context) error {
		_, err := d.tx(ctx)
		inTx = err == nil
		tenant, ok := db.TenantFrom(ctx)
		assert.True(t, ok)
		assert.Equal(t, testTenant.String(), tenant)
		return d.conn(ctx).Exec("SELECT 1").Error
	}))
	assert.True(t, inTx)
	require.NoError(t, tx.InReadOnly(ctx, testTenant, func(context.Context) error { return nil }))
	require.NoError(t, tx.InSnapshot(ctx, testTenant, func(context.Context) error { return nil }))
	txs := fake.Txs()
	require.Len(t, txs, 3)
	assert.False(t, txs[0].ReadOnly)
	assert.True(t, txs[0].Committed)
	assert.True(t, txs[1].ReadOnly, "只读事务")
	assert.Equal(t, sql.LevelDefault, txs[1].Isolation, "只读事务沿用 READ COMMITTED")
	assert.True(t, txs[2].ReadOnly, "快照事务只读")
	assert.Equal(t, sql.LevelRepeatableRead, txs[2].Isolation)

	boom := errors.New("boom")
	err := tx.InTx(ctx, testTenant, func(context.Context) error { return boom })
	require.ErrorIs(t, err, boom)
	assert.True(t, fake.Txs()[3].RolledBack)

	_, err = d.tx(ctx)
	require.ErrorIs(t, err, errNotInTx, "事务外调用")
	assert.Equal(t, testStart, d.now())
}

// TestQueryTransactorStatementTimeout 断言查询池的事务入口在三种事务内都先以 SET LOCAL 语义设置语句超时，
// 普通事务入口不设置；设置失败时不执行 fn 并回滚。
func TestQueryTransactorStatementTimeout(t *testing.T) {
	t.Parallel()
	d, fake := newFakeData(t)
	ctx := context.Background()
	q := NewQueryTransactor(d, 3*time.Second)
	run := func(context.Context) error { return nil }
	require.NoError(t, q.InTx(ctx, testTenant, run))
	require.NoError(t, q.InReadOnly(ctx, testTenant, run))
	require.NoError(t, q.InSnapshot(ctx, testTenant, run))
	isTimeout := func(sql string) bool { return strings.Contains(sql, "set_config('statement_timeout'") }
	var tx []int
	for _, c := range fake.Calls() {
		if isTimeout(c.SQL) {
			assert.Equal(t, []any{"3000ms"}, c.Args)
			tx = append(tx, c.Tx)
		}
	}
	assert.Equal(t, []int{1, 2, 3}, tx, "每个事务内各设置一次")

	fake.Reset()
	require.NoError(t, NewTransactor(d).InTx(ctx, testTenant, run))
	for _, s := range fake.SQL() {
		assert.False(t, isTimeout(s), "普通事务入口沿用连接池的语句超时")
	}

	// 设置失败：不执行 fn，事务回滚
	failing := dbtest.New()
	failing.On(`set_config\('statement_timeout'`).Fail(errors.New("boom"))
	failing.On(`set_config`)
	pool, err := db.FromSQLDB(failing.Open(), db.Config{})
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	called := false
	err = NewQueryTransactor(New(pool, clock.NewFake(testStart), &seqIDs{}), 3*time.Second).
		InReadOnly(ctx, testTenant, func(context.Context) error { called = true; return nil })
	require.ErrorContains(t, err, "设置查询池语句超时")
	assert.False(t, called)
	require.Len(t, failing.Txs(), 1)
	assert.True(t, failing.Txs()[0].RolledBack)
}

func TestWrapAndNotFound(t *testing.T) {
	t.Parallel()
	require.NoError(t, wrap("读取", nil))
	err := wrap("读取设备", errors.New("boom"))
	require.ErrorContains(t, err, "读取设备")
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), "驱动错误映射为 errorx")
	err = wrap("读取设备", biz.ErrDeviceNotFound)
	require.ErrorIs(t, err, biz.ErrDeviceNotFound, "领域错误原样保留")
	assert.True(t, isNotFound(gorm.ErrRecordNotFound))
	assert.False(t, isNotFound(errors.New("x")))
}

// 网关归属在锁定期间反复变化时只重试有限次，随后让调用方重试，不吞掉原因。
func TestTransactorMembershipRetry(t *testing.T) {
	t.Parallel()
	d, _ := newFakeData(t)
	var calls int
	err := NewTransactor(d).InTx(t.Context(), testTenant, func(context.Context) error {
		calls++
		return errMembershipChanged
	})
	require.ErrorIs(t, err, biz.ErrConflict)
	require.ErrorIs(t, err, errMembershipChanged)
	assert.Equal(t, 3, calls)
}
