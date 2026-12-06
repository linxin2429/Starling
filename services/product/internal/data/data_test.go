package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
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
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// 数据层的 SQL 由集成测试在真实库上验证；这里用假驱动覆盖事务选项、事件与审计编码、错误翻译等分支。

var (
	testStart  = time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC)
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
	require.NoError(t, tx.InSnapshot(ctx, testTenant, func(context.Context) error { return nil }))
	txs := fake.Txs()
	require.Len(t, txs, 2)
	assert.False(t, txs[0].ReadOnly)
	assert.True(t, txs[0].Committed)
	assert.True(t, txs[1].ReadOnly, "快照事务只读")
	assert.Equal(t, sql.LevelRepeatableRead, txs[1].Isolation)

	boom := errors.New("boom")
	err := tx.InTx(ctx, testTenant, func(context.Context) error { return boom })
	require.ErrorIs(t, err, boom)
	assert.True(t, fake.Txs()[2].RolledBack)

	_, err = d.tx(ctx)
	require.ErrorIs(t, err, errNotInTx, "事务外调用")
	assert.Equal(t, testStart, d.now())
}

func TestWrapAndNotFound(t *testing.T) {
	t.Parallel()
	require.NoError(t, wrap("读取", nil))
	err := wrap("读取产品", errors.New("boom"))
	require.ErrorContains(t, err, "读取产品")
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err), "驱动错误映射为 errorx")
	err = wrap("读取产品", biz.ErrProductNotFound)
	require.ErrorIs(t, err, biz.ErrProductNotFound, "领域错误原样保留")
	assert.True(t, isNotFound(gorm.ErrRecordNotFound))
	assert.False(t, isNotFound(errors.New("x")))
}
