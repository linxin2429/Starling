package dbtest_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/db/dbtest"
)

func TestRulesAndCalls(t *testing.T) {
	t.Parallel()
	fake := dbtest.New()
	fake.On(`^SELECT name`).Return([]string{"name"}, []driver.Value{"a"}, []driver.Value{"b"})
	fake.On(`^UPDATE`).Affect(3).Times(1)
	fake.On(`^UPDATE`).Fail(errors.New("boom"))
	fake.On(`^SELECT broken`).Return([]string{"a", "b"}, []driver.Value{"only one"})
	fake.On(`^SELECT tail`).Return([]string{"x"}).RowsErr(errors.New("tail"))
	db := fake.Open()
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()

	rows, err := db.QueryContext(ctx, "SELECT name FROM t WHERE id = $1", 7)
	require.NoError(t, err)
	defer rows.Close()
	var names []string
	for rows.Next() {
		var n string
		require.NoError(t, rows.Scan(&n))
		names = append(names, n)
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, []string{"a", "b"}, names)

	res, err := db.ExecContext(ctx, "UPDATE t SET x = 1")
	require.NoError(t, err)
	n, err := res.RowsAffected()
	require.NoError(t, err)
	assert.Equal(t, int64(3), n)
	_, err = db.ExecContext(ctx, "UPDATE t SET x = 2")
	require.EqualError(t, err, "boom", "Times(1) 用完后由下一条规则处理")

	res, err = db.ExecContext(ctx, "DELETE FROM t")
	require.NoError(t, err)
	n, _ = res.RowsAffected()
	assert.Zero(t, n, "未匹配的 Exec 影响 0 行")
	var x int
	require.ErrorIs(t, db.QueryRowContext(ctx, "SELECT x FROM nothing").Scan(&x), sql.ErrNoRows)
	var a, b string
	require.ErrorContains(t, db.QueryRowContext(ctx, "SELECT broken").Scan(&a, &b), "列数")
	tail, err := db.QueryContext(ctx, "SELECT tail")
	require.NoError(t, err)
	defer tail.Close()
	assert.False(t, tail.Next())
	require.EqualError(t, tail.Err(), "tail")

	assert.Equal(t, dbtest.Call{SQL: "SELECT name FROM t WHERE id = $1", Args: []any{7}}, fake.Calls()[0])
	assert.Len(t, fake.SQL(), 7)
	fake.Reset()
	assert.Empty(t, fake.Calls())
}

func TestTransactions(t *testing.T) {
	t.Parallel()
	fake := dbtest.New()
	db := fake.Open()
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()

	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: true})
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "INSERT 1")
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	_, err = db.ExecContext(ctx, "INSERT 2")
	require.NoError(t, err)

	fake.FailRollback(errors.New("rb"))
	tx, err = db.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.EqualError(t, tx.Rollback(), "rb")

	fake.FailCommit(errors.New("commit"))
	tx, err = db.BeginTx(ctx, nil)
	require.NoError(t, err)
	require.EqualError(t, tx.Commit(), "commit")

	fake.FailBegin(errors.New("begin"))
	_, err = db.BeginTx(ctx, nil)
	require.EqualError(t, err, "begin")

	assert.Equal(t, []dbtest.Tx{
		{Isolation: sql.LevelSerializable, ReadOnly: true, Committed: true},
		{RolledBack: true},
		{Committed: true},
	}, fake.Txs())
	calls := fake.Calls()
	assert.Equal(t, 1, calls[0].Tx)
	assert.Equal(t, 0, calls[1].Tx, "提交后不再属于事务")
}

func TestPingAndUnsupported(t *testing.T) {
	t.Parallel()
	fake := dbtest.New()
	db := fake.Open()
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	require.NoError(t, db.PingContext(ctx))
	fake.FailPing(errors.New("down"))
	require.EqualError(t, db.PingContext(ctx), "down")
	fake.FailPing(nil)
	conn, err := db.Driver().Open("")
	require.NoError(t, err)
	_, err = conn.Prepare("SELECT 1")
	require.Error(t, err, "不支持预备语句")
	pc, ok := conn.(driver.ConnPrepareContext)
	require.True(t, ok)
	_, err = pc.PrepareContext(ctx, "SELECT 1")
	require.Error(t, err)
	_, err = conn.Begin() //nolint:staticcheck // 验证已废弃接口返回错误
	require.Error(t, err)
	require.NoError(t, conn.Close())
}
